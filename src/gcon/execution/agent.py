"""
GCON Agent - Executes AI workloads and monitors GPU execution.

The agent:
1. Runs workloads as host subprocesses (subprocess.Popen) -- NOT in
   isolated containers. There is no sandboxing: a job's command runs
   with the same privileges and filesystem access as the agent
   process itself. This docstring previously (incorrectly) claimed
   container isolation; it did not exist then either. This is a real
   multi-tenant risk on any node that ever runs more than one org's
   jobs, not a cosmetic doc issue -- see ROADMAP.md Section 3. Actual
   container/sandbox isolation (Docker/gVisor or similar) is tracked
   there as open, unstarted work.
2. Monitors GPU utilization and resources
3. Records execution metrics
4. Collects evidence for verification
"""
import threading
import time
import os
import sys
import signal
import subprocess
import psutil
import logging
import shlex
import json
from typing import Callable, Dict, Any, Optional
from dataclasses import dataclass, asdict
from datetime import datetime, UTC
from gcon.monitoring.monitor import ResourceMonitor
from gcon.execution import code_bundle, docker_executor
from gcon.execution.command_check import missing_program
from gcon.execution.output_limits import BoundedCapture, drain_stream

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class ExecutionMetrics:
    """Metrics collected during job execution."""
    job_id: str
    gpu_name: str
    gpu_memory_total: int
    gpu_memory_used: int
    cpu_percent: float
    memory_percent: float
    runtime_seconds: float
    timestamp: str
    # Previously collected by detect_gpu() (as "load"/"temperature")
    # but silently discarded here -- neither ever reached a receipt.
    # GPUtil reports load as a 0.0-1.0 fraction; stored here as a
    # percentage for consistency with cpu_percent/memory_percent.
    # Defaulted (rather than required, like the fields above) so
    # existing callers that construct ExecutionMetrics without these
    # two don't break.
    gpu_utilization_percent: float = 0.0
    gpu_temperature_c: float = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


class GCONAgent:
    """Main GCON Agent for executing verified workloads."""
    
    def __init__(self, node_id: str):
        """
        Initialize GCON Agent.
        
        Args:
        job_id: Unique identifier for the job
        """
        self.node_id= node_id   
        self.status ="idle"       
        self.start_time = None
        
        self.end_time = None
        self.metrics = []
        self.process = None
        # Set at the top of execute_job(), read (not cleared) by
        # cancel() -- see cancel()'s docstring for why docker mode
        # needs the job_id to issue `docker kill` by container name,
        # not just kill the local process. Mirrors self.process's own
        # pattern: cancel() only ever acts on it while
        # self.process.poll() is still None (i.e. still actually
        # running), so a stale value here past that point is never
        # acted on either.
        self._current_job_id = None
        
        self.monitor = ResourceMonitor(self)
        self.heartbeat_running = False
        self.heartbeat_thread = None
        # How often to sample GPU/CPU during a running job (not just
        # once at completion) -- see _watch_gpu_metrics. Default
        # chosen to be frequent enough to catch a real spike-and-
        # settle pattern without meaningfully perturbing psutil's own
        # readings via constant polling.
        self._gpu_sample_interval = float(os.environ.get("GCON_GPU_SAMPLE_INTERVAL_SECONDS", "2.0"))
        # Cap on samples RETAINED in a job's result/receipt -- peak
        # values are still computed over every sample actually taken,
        # never just the retained tail, so a long job's peak isn't
        # lost even once older raw samples are thinned. Bounded so a
        # multi-hour job doesn't bloat every signed receipt with
        # thousands of near-duplicate readings.
        self._max_gpu_samples_retained = int(os.environ.get("GCON_MAX_GPU_SAMPLES_IN_RECEIPT", "60"))
        # Sandboxed job execution (see docker_executor.py's module
        # docstring for the full rationale) -- opt-in, off by default
        # so existing local dev/test setups and any worker without a
        # Docker daemon keep running jobs as raw host subprocesses
        # exactly as before. Set on a real deployed worker that has
        # Docker available to actually sandbox each job.
        self.execution_backend = os.environ.get("GCON_EXECUTION_BACKEND", "subprocess")
        if self.execution_backend not in ("subprocess", "docker"):
            logger.warning(
                f"Unknown GCON_EXECUTION_BACKEND={self.execution_backend!r}, "
                f"falling back to 'subprocess'."
            )
            self.execution_backend = "subprocess"
        self.docker_image = os.environ.get("GCON_JOB_DOCKER_IMAGE", "python:3.12-slim")
        # Which image the most recent docker job started in: {"job_id", "image", "image_id"}. A worker runs one job at a
        # time; the daemon reads it (matching on job_id) to put the image into the job's signed statement.
        self.last_image = None
        # e.g. "2g". Unset: 90% of this machine's RAM, so a runaway job cannot take the worker down ("none" turns the cap off).
        self.docker_memory_limit = docker_executor.resolve_memory_limit(os.environ.get("GCON_JOB_DOCKER_MEMORY_LIMIT"))
        self.docker_cpu_limit = os.environ.get("GCON_JOB_DOCKER_CPU_LIMIT")  # e.g. "1.5"
        # No network by default ("none"). Docker's own default bridge gives a
        # job outbound internet and, on a cloud host, the instance-metadata
        # endpoint (169.254.169.254) with its credentials -- not something a
        # sandbox should hand to arbitrary job code. A job that genuinely
        # needs the network (e.g. the "python fetch.py" workflow example)
        # needs the operator to opt in: GCON_JOB_DOCKER_NETWORK=bridge (or a
        # named network). "host" is refused. See run_worker.py for the
        # startup warning that accompanies an opt-in.
        self.docker_network = docker_executor.validate_network(
            os.environ.get("GCON_JOB_DOCKER_NETWORK", "none")
        )
        # Unset by default -- GPU passthrough requires the
        # nvidia-container-toolkit on the host, which this doesn't
        # assume is present. Set to e.g. "all" once confirmed working
        # on your actual GPU worker.
        self.docker_gpus = os.environ.get("GCON_JOB_DOCKER_GPUS")
        # Max processes per job container (a fork-bomb bound); "-1" = unlimited.
        self.docker_pids_limit = os.environ.get("GCON_JOB_DOCKER_PIDS_LIMIT", "512")
        # Optional non-root "uid[:gid]" for job containers; unset = image default.
        self.docker_user = os.environ.get("GCON_JOB_DOCKER_USER") or None

        # Optional privilege separation for the raw-subprocess backend:
        # run each job as this OS user instead of as the worker. Without it
        # a job runs as the worker itself and can read the worker's own
        # private keys (mTLS + attestation) straight off disk -- enough to
        # impersonate the node. As a different user, those 0600 files are
        # unreadable to it. Opt-in because it needs the worker started as
        # root (to switch user) and a pre-created unprivileged user.
        # This is NOT a sandbox -- the job still sees the rest of the host
        # and its network -- it only protects the worker's own identity.
        self.job_user = None
        self._job_popen_identity = {}
        self._job_env_identity = {}
        self._job_io_gid = None
        run_as = os.environ.get("GCON_JOB_RUN_AS_USER") or None
        if run_as:
            if self.execution_backend == "docker":
                logger.warning(
                    "GCON_JOB_RUN_AS_USER=%s is ignored: it applies to the subprocess "
                    "backend only, and this worker runs jobs in docker.", run_as,
                )
            else:
                self._configure_job_user(run_as)

        # detect_gpu() shells out to nvidia-smi via GPUtil -- cheap on
        # POSIX (fork), genuinely expensive as a subprocess spawn on
        # Windows. Under load (many jobs submitted at once, each
        # spawning its own _watch_gpu_metrics thread that calls
        # detect_gpu() immediately), that's many near-simultaneous
        # subprocess spawns for hardware that hasn't meaningfully
        # changed between them. Cached with a short TTL so concurrent
        # callers within the window share one real read instead of
        # each paying the subprocess cost -- verified: fixed a real
        # test failure under 150 concurrent jobs on Windows
        # (test_submit_many_jobs_all_reach_terminal_state).
        self._gpu_cache = None
        self._gpu_cache_time = 0.0
        self._gpu_cache_lock = threading.Lock()
        self._gpu_cache_ttl = float(os.environ.get("GCON_GPU_CACHE_TTL_SECONDS", "1.0"))
        logger.info(f"GCON Agent initialized for node {node_id}")
    
    def detect_gpu(self) -> Dict[str, Any]:
        """
        Detect available GPU hardware.

        Cached for _gpu_cache_ttl seconds (see __init__) -- see that
        comment for why. A cache hit returns the exact dict a fresh
        call would have (same shape, same keys), just not
        re-measured; a real (uncached) read still happens at least
        once per TTL window, so a genuinely changing reading is never
        stale for longer than that window.
        """
        now = time.time()
        with self._gpu_cache_lock:
            if self._gpu_cache is not None and (now - self._gpu_cache_time) < self._gpu_cache_ttl:
                return self._gpu_cache
        gpu_info = self._detect_gpu_uncached()
        with self._gpu_cache_lock:
            self._gpu_cache = gpu_info
            self._gpu_cache_time = now
        return gpu_info

    def _detect_gpu_uncached(self) -> Dict[str, Any]:
        """
        Actual (uncached) GPU detection -- see detect_gpu() for the
        cached wrapper every real caller should use instead.

        Returns:
            Dict containing GPU information
        """
        try:
            import GPUtil
            gpus = GPUtil.getGPUs()
            if gpus:
                gpu = gpus[0]
                gpu_info = {
                    "gpu_id": gpu.id,
                    "gpu_name": gpu.name,
                    "memory_total": gpu.memoryTotal,
                    "memory_available": gpu.memoryAvailable,
                    "memory_used": gpu.memoryUsed,
                    "load": gpu.load,
                    "temperature": gpu.temperature
                }
                logger.info(f"GPU detected: {gpu.name} ({gpu.memoryTotal}MB)")
                return gpu_info
            logger.info("No GPU detected. Using fallback GPU detection.")
            return self._fallback_gpu_detection()
            
        except ImportError:
            logger.warning("GPUtil not installed. Using fallback GPU detection.")
            return self._fallback_gpu_detection()
        except Exception as e:
            logger.warning(f"GPU detection failed: {e}. Using fallback.")
            return self._fallback_gpu_detection()
    
    def _fallback_gpu_detection(self) -> Dict[str, Any]:
        """Fallback GPU detection when GPUtil is not available."""
        return {
            "gpu_id": 0,
            "gpu_name": "Unknown GPU",
            "memory_total": 0,
            "memory_available": 0,
            "memory_used": 0,
            "load": 0,
            "temperature": 0
        }
    
    def collect_metrics(self, job_id) -> ExecutionMetrics:
        """
        Collect current system metrics AT THIS INSTANT.

        This is one point-in-time snapshot, not a claim about the
        job's execution as a whole -- see _watch_gpu_metrics for the
        periodic sampling that calls this repeatedly during a job's
        run instead of once at completion.
        """
        gpu_info = self.detect_gpu()
        load = gpu_info.get("load", 0) or 0
        metrics = ExecutionMetrics(
            job_id=job_id,
            gpu_name=gpu_info.get("gpu_name", "Unknown"),
            gpu_memory_total=gpu_info.get("memory_total", 0),
            gpu_memory_used=gpu_info.get("memory_used", 0),
            gpu_utilization_percent=round(load * 100, 2),
            gpu_temperature_c=gpu_info.get("temperature", 0) or 0,
            cpu_percent=psutil.cpu_percent(interval=None),
            memory_percent=psutil.virtual_memory().percent,
            runtime_seconds=time.time() - self.start_time if self.start_time else 0,
            timestamp=datetime.now(UTC).isoformat()
        )
        
        self.metrics.append(metrics)
        return metrics
    
    def cancel(self):
        """
        Terminate the currently running job's process, if any.
        Returns True if a live process was actually killed.

        Two real bugs fixed here, found by the stress suite
        (test_cancel_job_kills_process_and_frees_node):

        1. self.process.kill() only killed the shell wrapper when the
           job used shell syntax (verified: shell exits, the actual
           command it ran keeps going as an orphan) -- now kills the
           whole process group instead, via the session started in
           execute_job().
        2. cancel() could be called in the brief window after a job
           is marked "running" but before its background thread has
           actually reached subprocess.Popen() yet, and would then
           silently report nothing was killed even though a process
           was about to start. A short bounded wait closes that gap.

        A third case, specific to GCON_EXECUTION_BACKEND=docker: killing
        the process group above only kills the local `docker run` CLI
        wrapper (SIGKILL can't be forwarded to the container the way a
        graceful SIGTERM can -- same reasoning as the TimeoutExpired
        branch in execute_job()), so this also issues a real
        `docker kill` by container name whenever docker mode is active,
        using self._current_job_id (set at the top of execute_job) to
        build that name. Without this, cancelling a docker-mode job
        would report success while the actual container kept running
        on the host, unkilled.
        """
        deadline = time.time() + 2.0
        while self.process is None and time.time() < deadline:
            time.sleep(0.02)

        if self.process is not None and self.process.poll() is None:
            if self.execution_backend == "docker" and self._current_job_id is not None:
                docker_executor.kill_container(self._current_job_id)
            pid = self.process.pid
            try:
                if os.name == "posix":
                    os.killpg(os.getpgid(pid), signal.SIGKILL)
                else:
                    self.process.kill()
            except (ProcessLookupError, PermissionError):
                # Already exited between the poll() check and the
                # kill, or the group is gone -- either way there's
                # nothing left to kill, not a real failure.
                return False
            return True
        return False


    def _configure_job_user(self, name):
        """
        Resolve GCON_JOB_RUN_AS_USER into the identity jobs will run under.
        Fails at startup -- never at job time, and never by quietly running
        jobs as the worker -- if the setup can't actually deliver the
        separation it promises.
        """
        if os.name != "posix":
            raise RuntimeError(
                "GCON_JOB_RUN_AS_USER is only supported on Linux/macOS. On Windows, "
                "use GCON_EXECUTION_BACKEND=docker, or treat this worker as trusted-only."
            )
        if os.geteuid() != 0:
            raise RuntimeError(
                "GCON_JOB_RUN_AS_USER needs the worker to start as root so it can run "
                "jobs as a different user; it is running as uid "
                f"{os.geteuid()}. Start the worker as root, or unset the variable."
            )
        import pwd
        try:
            entry = pwd.getpwnam(name)
        except KeyError:
            raise RuntimeError(
                f"GCON_JOB_RUN_AS_USER={name!r}: there is no such user on this host. "
                "Create an unprivileged account for jobs first."
            ) from None
        if entry.pw_uid == 0:
            raise RuntimeError(
                f"GCON_JOB_RUN_AS_USER={name!r} is root; jobs must run as an unprivileged user."
            )
        self.job_user = name
        self._job_popen_identity = {
            "user": entry.pw_uid,
            "group": entry.pw_gid,
            # The user's own configured groups (e.g. `video` for GPU access),
            # not the worker's -- so what a job may touch is set by the
            # admin via the account, not inherited from root.
            "extra_groups": os.getgrouplist(name, entry.pw_gid),
        }
        self._job_env_identity = {"HOME": entry.pw_dir, "USER": name, "LOGNAME": name}
        self._job_io_gid = entry.pw_gid

    def _grant_job_user_report_access(self):
        """
        Let the job user write its usage/stage report files. They live in the
        worker's private job-IO directory (0700, owned by the worker), which
        the job user otherwise can't enter. Group-shared with that user's
        primary group only -- nobody else on the host gets access.
        """
        directory = docker_executor.job_io_dir()
        os.chown(directory, -1, self._job_io_gid)
        os.chmod(directory, 0o770)

    @property
    def sandboxed(self):
        """True if jobs on this worker run inside a container (the docker
        backend) rather than as raw host subprocesses. The scheduler reads
        this to honor the coordinator's GCON_SANDBOX_POLICY."""
        return self.execution_backend == "docker"

    @staticmethod
    def _job_environment():
        """
        The environment a job process gets: this worker's own, minus every
        GCON_* variable. Those are the worker's configuration -- notably
        the base64 cert/key material (GCON_AGENT_KEY_B64 and friends) that
        worker_bootstrap.sh / the Docker entrypoint inject -- and a job
        has no business reading them: with the subprocess backend a job
        otherwise inherited them and could impersonate the node. The two
        report-path variables the job actually needs are added back by
        execute_job. (This closes the environment leak only; with the
        subprocess backend a job still runs as the worker's OS user, so
        the key FILES on disk stay readable to it -- that isolation is
        what the docker backend / sandbox policy is for.)
        """
        return {k: v for k, v in os.environ.items() if not k.startswith("GCON_")}

    def execute_job(
        self,
        job_id,
        job_script: str,
        timeout: Optional[int] = None,
        usage_report_path: Optional[str] = None,
        stage_report_path: Optional[str] = None,
        code_bundle_path: Optional[str] = None,
        on_outputs: Optional[Callable[[str], None]] = None,
    ) -> Dict[str, Any]:
        """
        Run one job (see _execute_job for the full contract).

        `code_bundle_path` is the job's code bundle (a zip already fetched and hash-checked by the caller). It is
        unpacked into this run's own directory and becomes the container's working directory (/work). Once the
        job has finished, and before the run directory is deleted, `on_outputs(outputs_dir)` is called with the
        directory the job wrote its output files into (/gcon_io/outputs inside the container). Only the docker
        backend can do this: a job with a bundle is a customer job, and those only run in a container.

        On the docker backend every run gets its OWN fresh private directory,
        mounted into the container as /gcon_io and deleted afterwards, and the
        usage/stage report files live inside it. Callers still pass their
        report paths under the shared job-IO directory; for a docker run they
        are swapped for files in the private directory, and _execute_job reads
        them back itself, so nothing outside this method changes. Without it
        the container mounted a directory shared by every job on the worker,
        so files one job left behind were visible to the next one.
        """
        run_dir = None
        code_dir = outputs_dir = None
        if code_bundle_path and self.execution_backend != "docker":
            raise RuntimeError("A job with a code bundle can only run on a worker that uses the docker backend.")
        if self.execution_backend == "docker":
            run_dir = docker_executor.new_run_dir()
            if usage_report_path:
                usage_report_path = os.path.join(run_dir, "usage.json")
            if stage_report_path:
                stage_report_path = os.path.join(run_dir, "stages.jsonl")
        try:
            install_wheels = False
            if code_bundle_path:
                code_dir = os.path.join(run_dir, "work")
                outputs_dir = os.path.join(run_dir, docker_executor.OUTPUTS_DIR_NAME)
                os.makedirs(code_dir)
                os.makedirs(outputs_dir)
                os.chmod(outputs_dir, 0o777)  # a job running as another user must still be able to write here
                code_bundle.safe_extract(code_bundle_path, code_dir)
                install_wheels = os.path.isfile(os.path.join(code_dir, ".gcon", "requirements.txt")) and \
                    os.path.isdir(os.path.join(code_dir, ".gcon", "wheels"))
            result = self._execute_job(
                job_id, job_script, timeout, usage_report_path, stage_report_path, run_dir=run_dir,
                code_dir=code_dir, install_wheels=install_wheels,
            )
            if outputs_dir and on_outputs is not None:
                on_outputs(outputs_dir)
            return result
        finally:
            docker_executor.remove_run_dir(run_dir)

    def _execute_job(
        self,
        job_id,
        job_script: str,
        timeout: Optional[int] = None,
        usage_report_path: Optional[str] = None,
        stage_report_path: Optional[str] = None,
        run_dir: Optional[str] = None,
        code_dir: Optional[str] = None,
        install_wheels: bool = False,
    ) -> Dict[str, Any]:
        """
        Execute a job script and monitor execution.
        
        Args:
            job_script: Path to Python script or command to execute
            timeout: Maximum execution time in seconds
            usage_report_path: If given, this path is exported to the
                job's subprocess as GCON_USAGE_REPORT_PATH. GCON never
                inspects what a job's command actually does (it may be
                an arbitrary shell command, not necessarily an LLM
                call), so consumption metering -- LLM token counts in
                particular -- can only be captured by convention: if
                the job script chooses to write a small JSON object
                (e.g. {"llm_tokens": {"input": 1200, "output": 340,
                "model": "..."}}) to the path in that env var before
                it exits, it's picked up here and returned as
                result["usage"]. A job that doesn't cooperate with the
                convention (most won't -- it's opt-in) simply leaves
                result["usage"] as None; this is never fabricated or
                estimated.
            stage_report_path: Same opt-in convention as
                usage_report_path, for "staged" jobs (see
                GCONCoordinator.submit_job's `kind`/`stages`). Exported
                to the subprocess as GCON_STAGE_REPORT_PATH. Unlike the
                usage report -- read once, after the process exits --
                this path is polled by a background thread WHILE the
                subprocess is still running: once per stage, the job's
                own code is expected to append one JSON line (e.g.
                {"stage": 3, "metrics": {"loss": 0.31}}) to this file.
                Each newly-seen line is timestamped with THIS agent's
                own wall clock at the moment it's observed -- not
                whatever the job itself claims -- so a stage's proof
                reflects when GCON actually saw it happen, not
                something the job process could pad or backdate.
                Returned as result["stages"]: always a list, empty if
                the job never cooperates with the convention (most
                won't -- it's opt-in, same rule as usage_report_path).
            
        Returns:
            Dict containing execution results and metrics
        """
        logger.info(f"Starting job execution: {job_script}")
        self.start_time = time.time()
        self.status = "busy"
        self._current_job_id = job_id

        job_env = self._job_environment()
        if usage_report_path:
            job_env["GCON_USAGE_REPORT_PATH"] = usage_report_path
            # Belt-and-braces: if a stale file from a previous job
            # happens to already exist at this path, don't let its
            # content leak into this job's usage report.
            try:
                if os.path.exists(usage_report_path):
                    os.remove(usage_report_path)
            except OSError:
                pass

        stage_observations: list = []
        stage_thread = None
        stage_stop = None
        if stage_report_path:
            job_env["GCON_STAGE_REPORT_PATH"] = stage_report_path
            try:
                if os.path.exists(stage_report_path):
                    os.remove(stage_report_path)
            except OSError:
                pass
            stage_stop = threading.Event()
            stage_thread = threading.Thread(
                target=self._watch_stage_reports,
                args=(stage_report_path, stage_observations, stage_stop),
                daemon=True,
            )
            stage_thread.start()

        gpu_samples: list = []
        gpu_stop = threading.Event()
        gpu_thread = threading.Thread(
            target=self._watch_gpu_metrics,
            args=(job_id, gpu_samples, gpu_stop),
            daemon=True,
        )
        gpu_thread.start()

        try:
            # Determine execution path: docker-sandboxed, a host .py
            # file, or a raw shell command -- in that priority order.
            if self.execution_backend == "docker":
                if os.path.isfile(job_script) and job_script.endswith('.py'):
                    # The container can't see a path on THIS host's
                    # filesystem -- rather than silently falling back
                    # to unsandboxed host execution (a silent security
                    # regression for whoever set GCON_EXECUTION_BACKEND
                    # =docker expecting isolation), fail loudly so the
                    # caller notices and switches calling conventions.
                    raise RuntimeError(
                        "GCON_EXECUTION_BACKEND=docker does not support "
                        "running a host .py file path directly (the "
                        "container can't see this host's filesystem) -- "
                        "pass the job as a shell command string instead "
                        "(e.g. 'python -c \"...\"'), or run this specific "
                        "job with the subprocess backend."
                    )
                # A container left under this job's name by an earlier attempt would make `docker run --name` fail.
                docker_executor.remove_stale_container(job_id)
                self.last_image = {"job_id": job_id, **docker_executor.image_identity(self.docker_image)}
                command = docker_executor.build_docker_run_command(
                    job_id=job_id,
                    job_script=job_script,
                    image=self.docker_image,
                    # Only this run's own private directory is mounted -- not
                    # the shared job-IO directory, and not the whole system
                    # temp dir (see execute_job).
                    host_temp_dir=run_dir or docker_executor.job_io_dir(),
                    usage_report_path=usage_report_path,
                    stage_report_path=stage_report_path,
                    memory_limit=self.docker_memory_limit,
                    cpu_limit=self.docker_cpu_limit,
                    network=self.docker_network,
                    gpus=self.docker_gpus,
                    pids_limit=self.docker_pids_limit,
                    user=self.docker_user,
                    code_dir=code_dir,
                    install_wheels=install_wheels,
                )
                use_shell = False
            elif os.path.isfile(job_script) and job_script.endswith('.py'):
                command = [sys.executable, job_script]
                use_shell = False
            else:
                # JobSubmitRequest.command is documented as "Shell
                # command the job will run" -- shlex.split() here
                # would silently strip that meaning: subprocess would
                # exec the first token as a literal program name with
                # the rest as its argv, so shell operators like ||,
                # &&, |, or ; are never interpreted, just passed
                # through as inert extra arguments. Run the raw
                # string through a real shell instead, so a job can
                # actually use the shell syntax the API promises.
                # Fail at once if the program simply is not here, instead of
                # starting a shell only to be told the same (see
                # command_check.missing_program for when this applies).
                missing = missing_program(job_script, path=job_env.get("PATH"))
                if missing:
                    raise FileNotFoundError(
                        f"command not found: '{missing}' is not on this worker's PATH "
                        "(or is not executable)"
                    )
                command = job_script
                use_shell = True
            logger.info(f"Executing command: {command if use_shell else ' '.join(command)}")
            if self._job_popen_identity:
                self._grant_job_user_report_access()
                job_env.update(self._job_env_identity)
            
            # Execute the job
            self.process = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                shell=use_shell,
                env=job_env,
                # With shell=True, self.process IS /bin/sh, not the
                # real command -- killing just that PID leaves
                # whatever the shell spawned running as an orphan
                # (verified: shell exits, grandchild keeps running).
                # start_new_session puts the whole tree in its own
                # process group so cancel() can kill all of it at
                # once via os.killpg, not just the shell wrapper.
                start_new_session=(os.name == "posix"),
                # Empty unless GCON_JOB_RUN_AS_USER is configured (subprocess
                # backend only): then the job runs as that user, not as us.
                **self._job_popen_identity,
            )
            
            # Monitor execution. communicate() would hold EVERYTHING the job
            # printed in this process's memory before any cap ran; the streams
            # are drained into bounded captures instead, so a job that prints
            # without end cannot exhaust the worker (see output_limits).
            stdout_capture, stderr_capture = BoundedCapture(), BoundedCapture()
            readers = [
                threading.Thread(target=drain_stream, args=(self.process.stdout, stdout_capture), daemon=True),
                threading.Thread(target=drain_stream, args=(self.process.stderr, stderr_capture), daemon=True),
            ]
            for reader in readers:
                reader.start()
            self.process.wait(timeout=timeout)
            # communicate() also waited for the pipes to close (a background
            # child can outlive the shell and keep them open); keep that, and
            # keep its timeout behaviour.
            deadline = (self.start_time + timeout) if timeout else None
            for reader in readers:
                reader.join(timeout=None if deadline is None else max(0.0, deadline - time.time()))
                if reader.is_alive():
                    raise subprocess.TimeoutExpired(command, timeout)
            stdout, stderr = stdout_capture.text(), stderr_capture.text()
            self.end_time = time.time()
            self._stop_stage_watcher(stage_thread, stage_stop, stage_report_path)

            runtime = self.end_time - self.start_time
            final_metrics = self.collect_metrics(job_id)
            metrics_dict = self._merge_gpu_samples(final_metrics.to_dict(), gpu_samples, gpu_stop, gpu_thread)
            result = {
                "job_id": job_id,
                "status": "success" if self.process.returncode == 0 else "failed",
                "return_code": self.process.returncode,
                "runtime_seconds": runtime,
                "stdout": stdout,
                "stderr": stderr,
                "metrics": metrics_dict,
                "usage": self._read_usage_report(usage_report_path),
                # Always a list -- possibly partial (see the timeout/
                # error branches below) or empty (job never opted in
                # or didn't report before failing), never fabricated.
                "stages": stage_observations,
                "timestamp": datetime.now(UTC).isoformat()
            }
            
            logger.info(f"Job completed in {runtime:.2f}s with return code {self.process.returncode}")
            self.status = "idle"
            
            return result
            
        except subprocess.TimeoutExpired:
            logger.error(f"Job timeout after {timeout}s")
            if self.execution_backend == "docker":
                # self.process.kill() below still runs (harmless -- it
                # just kills the local `docker run` CLI wrapper), but
                # that alone does NOT reliably stop the container: a
                # hard SIGKILL of the CLI process can't be forwarded to
                # the container the way a graceful SIGTERM can, so the
                # container would otherwise be orphaned, still running
                # on the host. Explicit `docker kill` by name is the
                # real stop here (see docker_executor.kill_container's
                # docstring).
                docker_executor.kill_container(job_id)
            self.process.kill()
            self.end_time = time.time()
            self._stop_stage_watcher(stage_thread, stage_stop, stage_report_path)
            self.status = "idle"
            return {
                "job_id": job_id,
                "status": "timeout",
                "runtime_seconds": self.end_time - self.start_time,
                "error": f"Execution timeout after {timeout}s",
                "usage": self._read_usage_report(usage_report_path),
                # Real, genuinely-observed metrics up to the moment of
                # the kill -- a timed-out job still produces GPU proof
                # evidence of however far it got, not nothing just
                # because it never reached a clean exit.
                "metrics": self._merge_gpu_samples(None, gpu_samples, gpu_stop, gpu_thread),
                # Whatever stages were genuinely observed before the
                # timeout killed the process -- real partial proof of
                # how far a long-running (e.g. training) job actually
                # got, not thrown away just because it didn't finish.
                "stages": stage_observations,
                "timestamp": datetime.now(UTC).isoformat()
            }
        except Exception as e:
            logger.error(f"Job execution failed: {e}")
            self.end_time = time.time()
            self._stop_stage_watcher(stage_thread, stage_stop, stage_report_path)
            self.status = "idle"
            return {
                "job_id": job_id,
                "status": "error",
                "stages": stage_observations,
                "metrics": self._merge_gpu_samples(None, gpu_samples, gpu_stop, gpu_thread),
                "runtime_seconds": self.end_time - self.start_time,
                "error": str(e),
                "usage": self._read_usage_report(usage_report_path),
                "timestamp": datetime.now(UTC).isoformat()
            }

    @staticmethod
    def _read_usage_report(usage_report_path: Optional[str]) -> Optional[Dict[str, Any]]:
        """
        Read back and remove the (optional) usage report a job script
        may have written to GCON_USAGE_REPORT_PATH. Returns None --
        never a fabricated/zeroed default -- if no path was given, no
        file was written, or the file isn't valid JSON, so a missing
        report is always distinguishable from a genuine "zero usage"
        report the job wrote on purpose.
        """
        if not usage_report_path or not os.path.exists(usage_report_path):
            return None
        try:
            with open(usage_report_path, "r") as f:
                content = f.read()
            return json.loads(content) if content.strip() else None
        except (OSError, ValueError) as e:
            logger.warning(f"Could not read usage report at {usage_report_path}: {e}")
            return None
        finally:
            try:
                os.remove(usage_report_path)
            except OSError:
                pass

    def _watch_gpu_metrics(self, job_id: str, samples: list, stop_event: "threading.Event") -> None:
        """
        Background thread body: while the subprocess is still
        running, periodically call collect_metrics() and append each
        snapshot -- this is what turns GPU proof from a single
        post-completion reading into a real time series, so a job
        that spikes and settles is no longer invisible to its own
        receipt (see ROADMAP.md Section 2). Same "poll, then check
        stop" structure as _watch_stage_reports, for the same reason:
        one more sample after stop_event.set() rather than possibly
        missing the state right before the process exits.

        Not a @staticmethod (unlike _watch_stage_reports) because
        collect_metrics() is itself an instance method -- it also
        appends to self.metrics, so this shares that same running
        list rather than duplicating collection logic.
        """
        while True:
            try:
                samples.append(self.collect_metrics(job_id).to_dict())
            except Exception as e:
                # A transient GPUtil/psutil read failure mid-job
                # should never take the whole job down -- skip this
                # sample, keep watching.
                logger.warning(f"GPU metrics sample failed for job {job_id}: {e}")
            if stop_event.is_set():
                break
            stop_event.wait(self._gpu_sample_interval)

    def _merge_gpu_samples(
        self, final_metrics: Optional[Dict[str, Any]], samples: list,
        stop_event: "threading.Event", thread: "threading.Thread",
    ) -> Dict[str, Any]:
        """
        Stop the GPU-sampling thread, then fold the full sample
        series into a single metrics dict: the last real sample (or
        `final_metrics`, when the caller already collected one -- see
        execute_job's success path, which takes its own final
        snapshot right after the process exits) provides the
        point-in-time fields callers already expect (gpu_name,
        current memory/utilization/cpu/memory), plus:

          - gpu_memory_peak / gpu_utilization_percent_peak: the max
            observed across every sample actually taken, computed
            here before any trimming -- so a spike that happened
            between two retained samples is never lost even once the
            raw series below is bounded.
          - gpu_samples: the raw series, thinned to at most
            _max_gpu_samples_retained (evenly-spaced downsampling, not
            just "keep the first/last N") so a long job's receipt
            stays a bounded size without losing its overall shape.

        This dict is what becomes execution_result["metrics"] --
        which both run_job.py and verifier.py's create_receipt read
        directly into generate_execution_proof's signed payload (see
        their docstrings) -- so everything added here is automatically
        part of what's cryptographically attested, no separate wiring
        needed.

        Returns an empty-shaped dict (peaks/samples present but
        zeroed) rather than raising if no sample was ever taken (e.g.
        a job that failed before the first sample interval elapsed).
        """
        stop_event.set()
        thread.join(timeout=5)

        base = final_metrics if final_metrics is not None else (samples[-1] if samples else {
            "job_id": None, "gpu_name": "Unknown", "gpu_memory_total": 0,
            "gpu_memory_used": 0, "gpu_utilization_percent": 0.0,
            "gpu_temperature_c": 0, "cpu_percent": 0.0, "memory_percent": 0.0,
            "runtime_seconds": 0, "timestamp": datetime.now(UTC).isoformat(),
        })

        mem_values = [s.get("gpu_memory_used", 0) for s in samples] or [base.get("gpu_memory_used", 0)]
        util_values = [s.get("gpu_utilization_percent", 0) for s in samples] or [base.get("gpu_utilization_percent", 0)]

        merged = dict(base)
        merged["gpu_memory_peak"] = max(mem_values)
        merged["gpu_utilization_percent_peak"] = max(util_values)
        merged["gpu_sample_count"] = len(samples)

        retained = samples
        if len(samples) > self._max_gpu_samples_retained > 0:
            step = len(samples) / self._max_gpu_samples_retained
            retained = [samples[int(i * step)] for i in range(self._max_gpu_samples_retained)]
        merged["gpu_samples"] = retained

        return merged

    @staticmethod
    def _watch_stage_reports(path: str, observed: list, stop_event: "threading.Event") -> None:
        """
        Background thread body for a "staged" job: while the
        subprocess is still running, poll `path` (GCON_STAGE_REPORT_PATH)
        for newly-appended JSON lines and record each one, stamped
        with THIS agent's own wall clock at the moment it's observed --
        not anything the job process itself claims -- so a stage's
        proof reflects when GCON actually saw it happen. Malformed
        lines are skipped rather than aborting the whole job. Opt-in
        and best-effort, same rule as _read_usage_report: a job that
        never writes to this path just produces an empty `observed`
        list, never a fabricated one.

        Structured as "poll, then check stop" rather than "check stop,
        then poll" so that calling stop_event.set() is always followed
        by one more poll before the thread exits -- otherwise a stage
        written in the ~0.5s window right before the process exits
        could be missed entirely.
        """
        lines_seen = 0
        while True:
            try:
                if os.path.exists(path):
                    with open(path, "r") as f:
                        lines = f.readlines()
                    for line in lines[lines_seen:]:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            entry = json.loads(line)
                        except ValueError:
                            continue
                        observed.append({
                            "stage": entry.get("stage"),
                            "metrics": entry.get("metrics", {}),
                            "observed_at": datetime.now(UTC).isoformat(),
                        })
                    lines_seen = len(lines)
            except OSError:
                pass
            if stop_event.is_set():
                break
            stop_event.wait(0.5)

    @staticmethod
    def _stop_stage_watcher(
        thread: Optional["threading.Thread"],
        stop_event: Optional["threading.Event"],
        stage_report_path: Optional[str],
    ) -> None:
        """Stop and join the stage-watcher thread (no-op if this
        job wasn't "staged"), then remove the report file -- same
        belt-and-braces cleanup as _read_usage_report, so a stale
        file from this job never leaks into a future one on this
        node."""
        if thread is not None and stop_event is not None:
            stop_event.set()
            thread.join(timeout=5)
        if stage_report_path:
            try:
                os.remove(stage_report_path)
            except OSError:
                pass

    def get_metrics_summary(self) -> Dict[str, Any]:
        """Get summary of collected metrics."""
        if not self.metrics:
            return {"error": "No metrics collected"}
        
        return {
            "node_id": self.node_id,
            "total_samples": len(self.metrics),
            "first_sample": self.metrics[0].to_dict(),
            "last_sample": self.metrics[-1].to_dict(),
            "avg_cpu_percent": sum(m.cpu_percent for m in self.metrics) / len(self.metrics),
            "avg_memory_percent": sum(m.memory_percent for m in self.metrics) / len(self.metrics)
        }
    
    def is_available(self,):
        """
        Return True if this node is available to execute jobs.
        """
        return self.status == "idle"   
    
    def heartbeat(self):
        """
        Generate a heartbeat for this node.
        """

        return {
            "node_id": self.node_id,
            "status": self.status,
            "timestamp": datetime.now(UTC)
    }
     
        
    def start_heartbeat(self, coordinator, interval=2):
        """
        Start sending heartbeats periodically.
        """
        if self.heartbeat_running:
            return
        self.heartbeat_running = True

         
        def heartbeat_loop():
           
            while self.heartbeat_running:
                 
                coordinator.receive_heartbeat(self.heartbeat())

                time.sleep(interval)

        self.heartbeat_thread = threading.Thread(
            target=heartbeat_loop,
            daemon=True
    )

        self.heartbeat_thread.start() 
        
    def stop_heartbeat(self):
        """
        Stop sending heartbeats.
        """

        self.heartbeat_running = False

        if self.heartbeat_thread is not None:
            self.heartbeat_thread.join(timeout=1)
            
    def report_resources(self):
        """
        Return the current node resource usage.
        """
        return self.monitor.collect()