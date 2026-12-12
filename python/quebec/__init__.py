from .quebec import *  # NOQA
from . import quebec
from .quebec import Quebec, ActiveJob, JobInterrupted, InvalidStepError
from .quebec import BatchAlreadyFinished
from .quebec import Continuable as _RustContinuable
from .quebec import StepContext, StepContextManager
import json
import logging
import os
import sys
import time
import queue
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import List, Type, Any, Optional, Union, Generator, Callable
from .logger import JobContext, job_context_var
from .context import current_batch_id, current_batch_transaction

__doc__ = quebec.__doc__
if hasattr(quebec, "__all__"):
    __all__ = quebec.__all__


def __getattr__(name):
    # sqlalchemy is an optional dependency; import the submodule lazily so that
    # `import quebec` works without it installed.
    if name == "sqlalchemy":
        import importlib

        return importlib.import_module(f"{__name__}.sqlalchemy")
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


logger = logging.getLogger(__name__)


class Continuable:
    """Mixin class for jobs with resumable steps.

    Jobs that inherit from this mixin can define resumable steps using the
    `step()` context manager. If a job is interrupted (e.g., during shutdown),
    it will resume from the last checkpoint when re-executed.

    Example:
        class ProcessImportJob(BaseClass, Continuable):
            def perform(self, import_id):
                import_obj = Import.find(import_id)

                with self.step("initialize"):
                    import_obj.initialize()

                with self.step("process", start=0) as step:
                    for record in import_obj.records[step.cursor:]:
                        record.process()
                        step.advance(from_=record.id)  # Auto-checkpoints!

                with self.step("finalize"):
                    import_obj.finalize()

    Step API (matches Rails ActiveJob::Continuation::Step):
        - step.cursor: Get current cursor value (None or start value on first run)
        - step.resumed: Whether this step was resumed from a previous execution
        - step.advanced: Whether the cursor has been advanced during this execution
        - step.set(value): Set cursor and auto-checkpoint (like Rails Step#set!)
        - step.advance(from_=value): Advance cursor (value + 1) and auto-checkpoint (like Rails Step#advance!)
        - step.checkpoint(): Manually check if job should be interrupted

    Step parameters (matches Rails):
        - start: Initial cursor value (e.g., step("foo", start=0))
        - isolated: Run step in its own execution (e.g., step("slow", isolated=True))

    Class attributes (like Rails):
        - max_resumptions: Maximum times a job can be resumed (default None = unlimited)
        - resume_errors_after_advancing: Whether an error raised after this execution
          completed a step or moved a cursor resumes the job from its checkpoint,
          5 seconds later, instead of going to retry_on / discard_on (default True)

    IMPORTANT: `set()` and `advance()` automatically call `checkpoint()` after
    updating the cursor - matching Rails' Solid Queue behavior. This means you
    don't need to call `checkpoint()` manually after every advance.

    The continuation state is automatically serialized to the job arguments and
    restored when the job is resumed. The `resumptions` property indicates how
    many times the job has been resumed.
    """

    # This will be set by the Rust runtime when the job is executed
    _continuation: Optional[_RustContinuable] = None

    # Class-level configuration (like Rails' class attributes)
    max_resumptions: Optional[int] = None  # None means unlimited
    resume_errors_after_advancing: bool = True

    def step(
        self,
        name: str,
        callback: Optional[Callable] = None,
        *,
        start: Any = None,
        isolated: bool = False,
    ) -> Union[StepContextManager, None]:
        """Create a resumable step.

        Can be used in two ways:

        1. Context manager style (for complex steps with cursor):
            ```python
            with self.step("process", start=0) as step:
                for i in range(step.cursor, 100):
                    do_work(i)
                    step.advance(from_=i)
            ```

        2. Callback style (for simple steps, more like Rails):
            ```python
            self.step("validate", self.do_validate)
            self.step("prepare", lambda: prepare_data())
            ```

        Args:
            name: Unique name for this step within the job
            callback: Optional callable to execute. If provided, the callback
                     is executed only if the step hasn't been completed yet.
                     Can accept an optional step argument for cursor access.
            start: Initial cursor value (like Rails' `start:` parameter).
                   Used when cursor is None (first run or no saved cursor).
            isolated: If True, ensures this step runs in its own execution.
                     Useful for long-running steps that can't checkpoint within
                     the job grace period (like Rails' `isolated: true`).

        Returns:
            If callback is None: A context manager that provides a StepContext
            If callback is provided: None (callback is executed immediately)

        Raises:
            InvalidStepError: If step validation fails (nested, repeated, wrong order)
        """
        if self._continuation is None:
            # Create a default continuation context if not set by runtime
            # This allows testing without the full runtime
            self._continuation = _RustContinuable()
        return self._continuation.step(name, callback, start=start, isolated=isolated)

    @property
    def resumptions(self) -> int:
        """Number of times this job has been resumed from a checkpoint."""
        if self._continuation is None:
            return 0
        return self._continuation.resumptions


class JobDescriptor:
    """Lightweight descriptor holding all data needed to enqueue a job.

    Created via BaseClass.build() or JobBuilder.build(). Does not touch the
    database – all Python-side preparation is done eagerly so that the Rust
    bulk-insert path can release the GIL as early as possible.
    """

    __slots__ = ("job_class", "args", "kwargs", "options")

    def __init__(self, job_class: Type, args: tuple, kwargs: dict, options: dict):
        self.job_class = job_class
        self.args = args
        self.kwargs = kwargs
        self.options = options  # queue, priority, wait, wait_until


class JobBuilder:
    """Builder for configuring job options before enqueueing.

    This allows chaining configuration like:
        MyJob.set(wait=3600).perform_later(arg1, arg2)
        MyJob.set(queue='high', priority=10).perform_later(arg1)

    The Quebec instance is inferred from the class binding set by
    ``@qc.register_job`` / ``qc.register_job_class`` / ``qc.discover_jobs``.
    If the same job class is registered to more than one Quebec instance,
    the most recent registration wins; pass the target instance explicitly
    as the first positional argument to ``perform_later`` to disambiguate.
    """

    def __init__(self, job_class: Type, **options):
        self.job_class = job_class
        self.options = options

    def _calculate_scheduled_at(self) -> Optional[datetime]:
        """Calculate scheduled_at from wait or wait_until options."""
        wait = self.options.get("wait")
        wait_until = self.options.get("wait_until")

        if wait_until is not None:
            if isinstance(wait_until, datetime):
                # Ensure timezone-aware for correct timestamp conversion
                if wait_until.tzinfo is None:
                    # Assume naive datetime is UTC
                    wait_until = wait_until.replace(tzinfo=timezone.utc)
                return wait_until
            raise ValueError("wait_until must be a datetime object")

        if wait is not None:
            # Use timezone-aware UTC datetime
            now = datetime.now(timezone.utc)
            if isinstance(wait, (int, float)):
                return now + timedelta(seconds=wait)
            elif isinstance(wait, timedelta):
                return now + wait
            raise ValueError("wait must be a number (seconds) or timedelta")

        return None

    def build(self, *args, **kwargs) -> "JobDescriptor":
        """Create a JobDescriptor with configured options (for bulk enqueue)."""
        return JobDescriptor(self.job_class, args, kwargs, _capture_batch(self.options))

    def perform_later(self, *args, **kwargs) -> "ActiveJob":
        """Enqueue the job with configured options.

        The Quebec instance may be passed explicitly as the first
        positional argument (legacy form) or omitted entirely when the
        job class has been registered with a Quebec instance. A leading
        argument is only consumed as the Quebec instance when it is
        actually a ``Quebec`` object; any other value (including
        ``None``) is treated as job payload data.
        """
        qc = None
        if args and isinstance(args[0], Quebec):
            qc = args[0]
            args = args[1:]

        scheduled_at = self._calculate_scheduled_at()

        # Pass internal options via kwargs (will be filtered out before serialization)
        if scheduled_at is not None:
            kwargs["_scheduled_at"] = scheduled_at.timestamp()

        if "queue" in self.options:
            kwargs["_queue"] = self.options["queue"]

        if "priority" in self.options:
            kwargs["_priority"] = self.options["priority"]

        if qc is None:
            qc = getattr(self.job_class, "quebec", None)
            if qc is None:
                name = self.job_class.__qualname__
                raise TypeError(
                    f"{name} is not registered with a Quebec instance. Use "
                    f"@qc.register_job, qc.register_job_class({name}), or "
                    f"qc.discover_jobs(...) — or pass the Quebec instance as "
                    f"the first argument to perform_later."
                )
        return self.job_class.perform_later(qc, *args, **kwargs)


def _capture_batch(options: dict) -> dict:
    """Seed a descriptor's options with the batch open right now, so a job
    built inside ``with qc.batch()`` still joins it when enqueued later."""
    options = dict(options)
    batch_id = current_batch_id.get()
    if batch_id is not None and "batch_id" not in options:
        options["batch_id"] = batch_id
    return options


class Batch:
    """A group of jobs tracked together (Solid Queue batches).

    Create one with :meth:`Quebec.batch`; every job enqueued inside the
    ``with`` block joins it. Leaving the block starts the batch, and when its
    last job reaches a terminal state the ``on_success`` / ``on_failure`` and
    ``on_finish`` callback jobs are enqueued. Add more jobs later, from
    anywhere (including one of its own jobs), with ``with batch.enqueue():``.

    Counters follow Solid Queue: ``total_jobs`` counts logical jobs (a retry
    is not a new job), discarded jobs count as completed, and a manual retry
    of a failed job re-tracks it while its batch is still unfinished (without
    rejoining an already-finished batch).

    Nested contexts for the same Quebec instance share a database transaction.
    Jobs become visible and batches start after the outermost successful exit;
    an exception escaping the outermost block body rolls back its enqueues.
    There are no savepoints: a caught inner error keeps its enqueues, but its
    batch remains pending until a later successful enqueue context or sweep.
    Post-commit errors are reported after all pending completion checks run;
    they do not undo committed enqueues.
    SQLite holds its single connection while the context is open; do not wait
    for other threads using the same instance (thread pools do not inherit
    these ContextVars). A new batch is
    persisted on first entry (or earlier if its record is explicitly inspected).
    """

    def __init__(
        self,
        qc,
        record=None,
        pending_jobs: int = 0,
        live_failed_jobs: int = 0,
        *,
        creation=None,
    ):
        self._qc = qc
        self._record_data = record
        self._creation = creation
        self._pending_jobs = pending_jobs
        self._live_failed_jobs = live_failed_jobs
        self._tokens: list = []

    @property
    def _record(self):
        if self._record_data is None:
            self._record_data = self._qc._batch_create(*self._creation)
        return self._record_data

    @_record.setter
    def _record(self, value):
        self._record_data = value

    def __repr__(self) -> str:
        return (
            f"<Batch id={self.id} status={self.status!r} total_jobs={self.total_jobs}>"
        )

    # Row attributes
    @property
    def id(self) -> int:
        return self._record.id

    @property
    def active_job_batch_id(self) -> Optional[str]:
        return self._record.active_job_batch_id

    @property
    def description(self) -> Optional[str]:
        return self._record.description

    @property
    def metadata(self) -> dict:
        raw = self._record.metadata
        return json.loads(raw) if raw else {}

    @property
    def total_jobs(self) -> int:
        return self._record.total_jobs

    @property
    def enqueued_at(self) -> Optional[datetime]:
        return self._record.enqueued_at

    @property
    def finished_at(self) -> Optional[datetime]:
        return self._record.finished_at

    @property
    def failed_at(self) -> Optional[datetime]:
        return self._record.failed_at

    @property
    def created_at(self) -> datetime:
        return self._record.created_at

    @property
    def updated_at(self) -> datetime:
        return self._record.updated_at

    # Status
    @property
    def finished(self) -> bool:
        return self.finished_at is not None

    @property
    def failed(self) -> bool:
        return self.failed_at is not None

    @property
    def succeeded(self) -> bool:
        return self.finished and not self.failed

    @property
    def enqueued(self) -> bool:
        return self.enqueued_at is not None

    @property
    def status(self) -> str:
        """``"pending"``, ``"enqueued"``, ``"completed"`` or ``"failed"``."""
        if self.finished:
            return "failed" if self.failed else "completed"
        return "enqueued" if self.enqueued else "pending"

    # Progress. Live while unfinished, stored columns once finished.
    @property
    def pending_jobs(self) -> int:
        """Outstanding attempts (a retry and its previous attempt may briefly
        both count, so this clamps the derived counters)."""
        return 0 if self.finished else self._pending_jobs

    @property
    def failed_jobs(self) -> int:
        return self._record.failed_jobs if self.finished else self._live_failed_jobs

    @property
    def completed_jobs(self) -> int:
        if self.finished:
            return self._record.completed_jobs
        return max(self.total_jobs - self.pending_jobs - self.failed_jobs, 0)

    @property
    def progress_percentage(self) -> float:
        if self.total_jobs == 0:
            return 0.0
        done = max(self.total_jobs - self.pending_jobs, 0)
        return round(done * 100.0 / self.total_jobs, 2)

    def reload(self) -> "Batch":
        """Re-read the row and live counters from the database."""
        found = self._qc._batch_find(self.id)
        if found is None:
            raise LookupError(f"Batch {self.id} no longer exists")
        self._record, self._pending_jobs, self._live_failed_jobs = found
        return self

    # Adding jobs
    def enqueue(self) -> "Batch":
        """Context manager that makes enqueued jobs join this batch::

            with batch.enqueue():
                MoreWork.perform_later(qc, item)

        Raises :class:`BatchAlreadyFinished` if the batch has already
        finished (an enqueue racing with completion raises the same error
        from ``perform_later`` itself).
        """
        self.reload()
        if self.finished:
            raise BatchAlreadyFinished(
                f"Can't add jobs to batch {self.id}: it has already finished"
            )
        return self

    def __enter__(self) -> "Batch":
        transaction, owner = self._qc._batch_begin()
        token = current_batch_transaction.set(transaction)
        try:
            if self._record_data is not None and self._creation is not None:
                found = self._qc._batch_find_by_uuid(
                    self._record_data.active_job_batch_id
                )
                if found is None:
                    # A prior transaction rolled this newly-created batch back.
                    self._record_data = None
            if self._record.finished_at is not None:
                raise BatchAlreadyFinished(f"Can't enqueue finished batch {self.id}")
            batch_token = current_batch_id.set(self.id)
        except BaseException:
            current_batch_transaction.reset(token)
            if owner:
                self._qc._batch_end(transaction, False)
            raise
        self._tokens.append((batch_token, token, transaction, owner))
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        batch_token, token, transaction, owner = self._tokens.pop()
        commit = False
        try:
            if exc_type is None:
                self._qc._batch_start(self.id)
                commit = True
        finally:
            try:
                current_batch_id.reset(batch_token)
                current_batch_transaction.reset(token)
            finally:
                if owner:
                    self._qc._batch_end(transaction, commit)
        if exc_type is None:
            self.reload()


def _quebec_batch(
    self,
    *,
    description: Optional[str] = None,
    on_finish=None,
    on_success=None,
    on_failure=None,
    metadata: Optional[dict] = None,
    **extra_metadata,
) -> Batch:
    """Create a batch. Use as a context manager::

        with qc.batch(description="import", on_finish=ReportJob) as batch:
            for row in rows:
                ImportRowJob.perform_later(qc, row)

    Callbacks are a job class or a descriptor from ``build()`` (so
    ``ReportJob.set(queue="reports").build(arg)`` works); they are serialized
    when the batch is persisted and enqueued when it finishes. ``on_success`` fires only if no
    job failed, ``on_failure`` if any did, ``on_finish`` either way. Any extra
    keyword arguments are merged into ``metadata``.
    """
    merged = {**(metadata or {}), **extra_metadata}
    self._batch_validate()
    creation = (
        description,
        on_finish,
        on_success,
        on_failure,
        json.dumps(merged) if merged else None,
    )
    return Batch(self, creation=creation)


def _quebec_find_batch(self, batch_id: int) -> Optional[Batch]:
    """Load a batch by id, or None."""
    found = self._batch_find(batch_id)
    return Batch(self, *found) if found is not None else None


def _quebec_find_batch_by_active_job_batch_id(
    self, active_job_batch_id: str
) -> Optional[Batch]:
    """Load a batch by its provider-agnostic UUID, or None."""
    found = self._batch_find_by_uuid(active_job_batch_id)
    return Batch(self, *found) if found is not None else None


class NoNewOverrideMeta(type):
    def __new__(cls, name, bases, dct):
        if "__new__" in dct:
            raise TypeError(f"Overriding __new__ is not allowed in class {name}")
        if "__init__" in dct:
            raise TypeError(f"Overriding __init__ is not allowed in class {name}")
        return super().__new__(cls, name, bases, dct)


class BaseClass(ActiveJob, metaclass=NoNewOverrideMeta):
    """Recommended base for application jobs.

    Per-class attributes recognized by the worker registration step:

    * ``concurrency_limit`` / ``concurrency_duration`` / ``concurrency_key``
      — cluster-wide concurrency control backed by ``solid_queue_semaphores``.
    * ``rate_limit_max`` / ``rate_limit_duration`` / ``rate_limit_on_throttle``
      — experimental sliding-window rate limit (see ``rate_limit_key``).
    * ``exclusive`` (bool, default ``False``) — worker-local stop-the-world flag.
      When ``True``, claiming this class on a worker process flips an
      in-process flag that (a) makes the dispatcher stop claiming new
      work, (b) causes ``pick_job`` to wait until every other claim on
      that worker has drained, and (c) clears the flag once the exclusive
      job finishes. Scope is the **current worker process** — it does NOT
      coordinate across separate worker processes. Pair with
      ``concurrency_limit = 1`` + ``concurrency_key`` if you also need
      cluster-wide single-instance execution. The drain wait is
      unbounded — slow siblings hold the exclusive job until they finish.
    """

    def rate_limit_key(self, *args, **kwargs) -> str:
        """Bucket key for the experimental sliding-window rate limit.

        Default returns the class name (one bucket per class). Override on
        the subclass to partition by dimension (region, tenant, etc.):

            def rate_limit_key(self, *args, region="us", **kwargs):
                return f"stripe:{region}"

        Called at claim time on a fresh ActiveJob instance, with the
        original perform args/kwargs. Unlike ``concurrency_key`` the
        result is NOT snapshotted into the jobs row — changing this method
        reroutes in-flight jobs immediately.
        """
        return type(self).__name__

    @classmethod
    def build(cls, *args, **kwargs) -> "JobDescriptor":
        """Create a JobDescriptor for bulk enqueue via perform_all_later.

        Example:
            jobs = [MyJob.build(i) for i in range(10000)]
            qc.perform_all_later(jobs)
        """
        return JobDescriptor(cls, args, kwargs, _capture_batch({}))

    @property
    def batch_id(self) -> Optional[int]:
        """Id of the batch this job belongs to, or None."""
        return getattr(self, "_batch_id", None)

    @property
    def batch(self) -> Optional["Batch"]:
        """The batch this job runs for: its own batch for a member job, the
        finished batch for a callback job. None outside batches."""
        batch_id = getattr(self, "_callback_batch_id", None) or self.batch_id
        if batch_id is None:
            return None
        cached = getattr(self, "_batch_cache", None)
        if cached is not None and cached.id == batch_id:
            return cached
        qc = getattr(type(self), "quebec", None)
        if qc is None:
            raise TypeError(
                f"{type(self).__qualname__} is not registered with a Quebec instance"
            )
        loaded = qc.find_batch(batch_id)
        self._batch_cache = loaded
        return loaded

    @classmethod
    def set(
        cls,
        wait: Union[int, float, timedelta] = None,
        wait_until: datetime = None,
        queue: str = None,
        priority: int = None,
    ) -> JobBuilder:
        """Configure job options before enqueueing.

        Args:
            wait: Delay in seconds (int/float) or timedelta before running
            wait_until: Specific datetime when the job should run
            queue: Queue name to enqueue the job to
            priority: Job priority (lower number = higher priority)

        Returns:
            JobBuilder instance for chaining with perform_later

        Example:
            MyJob.set(wait=3600).perform_later(arg1)  # Run in 1 hour
            MyJob.set(wait_until=tomorrow).perform_later(arg1)
            MyJob.set(queue='critical', priority=1).perform_later(arg1)
        """
        options = {}
        if wait is not None:
            options["wait"] = wait
        if wait_until is not None:
            options["wait_until"] = wait_until
        if queue is not None:
            options["queue"] = queue
        if priority is not None:
            options["priority"] = priority
        return JobBuilder(cls, **options)


_STOP_EXCEPTIONS = tuple(
    e for e in (getattr(queue, "ShutDown", None), KeyboardInterrupt) if e is not None
)


class ThreadedRunner:
    def __init__(self, queue: queue.Queue, event: threading.Event):
        self.queue = queue
        self.event = event
        self.execution: Optional[Any] = None

    def run(self):
        """Main loop for processing jobs"""
        while not self.event.is_set():
            try:
                self.execution = self.queue.get(timeout=0.1)
            except queue.Empty:
                continue  # No job available, just continue waiting
            except _STOP_EXCEPTIONS:
                break

            # From here on, get() succeeded: task_done() is owed exactly once.
            try:
                if self.execution is None:
                    continue  # finally below still runs task_done()

                self.execution.tid = str(threading.get_ident())

                # Inject jid and queue into context before execution, clean up after
                ctx_token = job_context_var.set(
                    JobContext(
                        jid=self.execution.jid,
                        queue=self.execution.queue,
                        target=self.execution.module_path,
                    )
                )
                try:
                    self.execution.perform()
                    logger.debug(self.execution.metric)
                finally:
                    job_context_var.reset(ctx_token)
            except _STOP_EXCEPTIONS:
                break
            except Exception as e:
                logger.error(
                    f"Unexpected exception in ThreadedRunner: {e}", exc_info=True
                )
            finally:
                try:
                    if self.execution is not None:
                        self.cleanup()
                finally:
                    self.queue.task_done()
                    self.execution = None

        logger.debug("threaded_runner exit")

    def cleanup(self):
        """Cleanup after job execution"""
        try:
            if self.execution and hasattr(self.execution, "cleanup"):
                self.execution.cleanup()
        except Exception as e:
            logger.error(f"Error in cleanup: {e}", exc_info=True)


# Runtime state for Quebec instances (PyO3 classes don't support dynamic attributes)
_quebec_state: dict = {}


def _systemd_status_line(qc, components):
    """Build the single-process systemd STATUS line from in-process state.

    Worker thread/idle figures come from the configured thread count and the
    worker-owned claim ledger (``qc.in_flight_count()`` = busy threads) —
    process-local, never a DB query. Recomputed on each notify so idle tracks
    current load. Puma-style: report total threads and how many are idle.
    """
    from .quebec import __version__

    segs = []
    if "worker" in components:
        total = qc.worker_threads
        idle = max(0, total - qc.in_flight_count())
        segs.append(f"worker {total} threads, {idle} idle")
    if "dispatcher" in components:
        segs.append("dispatcher")
    if "scheduler" in components:
        segs.append("scheduler")
    body = ", ".join(segs) if segs else "running"
    state = "quiet" if qc.is_quiet else "running"
    return f"Quebec {__version__}: {body}; {state}"


def _quebec_start(
    self,
    *,
    create_tables: bool = False,
    control_plane: Optional[str] = None,
    spawn: Optional[List[str]] = None,
):
    """Non-blocking start. Returns immediately after all components are started.

    Worker thread count is normally configured via queue.yml
    (workers.threads). The worker_threads constructor parameter can be used
    as an explicit override. There is a single source of truth on the Rust
    side; Python reads it via self.worker_threads.

    Args:
        create_tables: Whether to create database tables (default False).
                       Set to True only if the current user has DDL permissions.
        control_plane: Control plane listen address, e.g. '127.0.0.1:5006'.
        spawn: List of components to spawn. Options: 'worker', 'dispatcher', 'scheduler'.
               None means spawn all components.

    Example:
        qc.start()
        # ... do other work ...
        qc.wait()  # Block until shutdown
    """
    if create_tables:
        self.create_tables()

    self.setup_signal_handler()

    if control_plane:
        self.start_control_plane(control_plane)

    # Thread count comes from Rust (typically queue.yml, optionally constructor override)
    threads = self.worker_threads

    # Spawn components based on spawn parameter
    if spawn is None:
        self.spawn_all()
    else:
        for component in spawn:
            if component == "worker":
                self.spawn_job_claim_poller()
            elif component == "dispatcher":
                self.spawn_dispatcher()
            elif component == "scheduler":
                self.spawn_scheduler()
            else:
                raise ValueError(f"Unknown component: {component}")

    # Set up threading infrastructure
    shutdown_event = threading.Event()
    job_queue = queue.Queue()

    if threads > 0:
        self.bind_queue(job_queue)

    def run_worker():
        runner = ThreadedRunner(job_queue, shutdown_event)
        runner.run()

    # Start worker threads as daemon so program can exit after start()
    worker_threads = []
    for i in range(threads):
        t = threading.Thread(target=run_worker, name=f"quebec-worker-{i}", daemon=True)
        t.start()
        worker_threads.append(t)

    # Remember which components this process spawned; the systemd STATUS line
    # is rebuilt from in-process state (worker busy/total) on each notify.
    components = spawn if spawn is not None else ["worker", "dispatcher", "scheduler"]

    # Store state by instance id
    _quebec_state[id(self)] = {
        "shutdown_event": shutdown_event,
        "job_queue": job_queue,
        "worker_threads": worker_threads,
        "sd_components": components,
    }

    # Components started: tell systemd we're ready. No-op unless launched
    # under a Type=notify unit. In supervisor mode the forked child drops
    # NOTIFY_SOCKET before entering qc.run(), so children stay silent here.
    self.systemd_ready(_systemd_status_line(self, components))

    return self  # Enable chaining: qc.start().wait()


def _quebec_wait(self):
    """Block until shutdown signal is received.

    Call this after start() to wait for graceful shutdown.

    Example:
        qc.start()
        # ... do other work ...
        qc.wait()
    """
    state = _quebec_state.get(id(self))
    if state is None:
        raise RuntimeError("Quebec not started. Call start() first.")

    try:
        while not state["shutdown_event"].is_set():
            # Refresh status (live worker busy/total) + pet the systemd watchdog
            # (no-op without NOTIFY_SOCKET). Driven by this loop, so a hung loop
            # stops petting.
            self.systemd_notify(_systemd_status_line(self, state["sd_components"]))
            # Detect supervisor death in fork-based mode: if Rust flagged us
            # orphaned, unblock this wait loop so run() returns and the child
            # can exit. `is_orphaned()` stays False unless `watch_parent_pid`
            # was called, so the non-supervisor case is unaffected.
            if self.is_orphaned():
                logger.warning(
                    "Supervisor went away (ppid changed), shutting down child"
                )
                state["shutdown_event"].set()
                self.graceful_shutdown()
                break
            # quiet_then_exit: once a quiet signal has drained all in-flight and
            # claimed jobs, exit on our own (no timeout) instead of waiting for a
            # later SIGTERM. Mirrors Sidekiq Enterprise's USR2 rolling restart.
            if self.should_drain_exit():
                logger.info("quiet_then_exit: worker drained, shutting down")
                state["shutdown_event"].set()
                self.graceful_shutdown()
                break
            # Quebec stopped itself, e.g. its process row was pruned (it then
            # stops to be replaced, as in Solid Queue): finish shutting down
            # and exit, as on SIGTERM, instead of idling with no loops running.
            if self.is_shutting_down:
                logger.warning("Quebec is shutting down, leaving the wait loop")
                state["shutdown_event"].set()
                self.graceful_shutdown()
                break
            time.sleep(0.5)
    except KeyboardInterrupt:
        logger.debug("KeyboardInterrupt, shutting down...")
        self.graceful_shutdown()
    finally:
        self.systemd_stop()
        # Wait for worker threads to finish
        for t in state["worker_threads"]:
            t.join(timeout=5.0)
        _quebec_state.pop(id(self), None)


def _quebec_run(
    self,
    *,
    create_tables: bool = False,
    control_plane: Optional[str] = None,
    spawn: Optional[List[str]] = None,
):
    """Blocking run. Starts all components and waits until shutdown.

    This is equivalent to calling start() followed by wait().
    Worker thread count is normally configured via queue.yml
    (workers.threads). The worker_threads constructor parameter can be used
    as an explicit override.

    Fork-based supervisor mode is enabled by setting ``QUEBEC_SUPERVISOR=1``
    in the environment. The plan is then derived from ``queue.yml`` —
    ``workers[].processes`` and ``dispatchers[].processes`` decide how many
    children to fork, and each child picks its config from the yml entry
    matching its slot index. This matches Solid Queue's model.

    For low-level use (tests, embedded services without a yml), construct
    ``quebec.supervisor.Supervisor`` directly instead.

    Args:
        create_tables: Whether to create database tables (default False).
                       Set to True only if the current user has DDL permissions.
        control_plane: Control plane listen address, e.g. '127.0.0.1:5006'.
        spawn: List of components to spawn. Options: 'worker', 'dispatcher', 'scheduler'.
               None means spawn all components. Ignored in supervisor mode.

    Example:
        qc.run()  # Single-process mode (default)
        qc.run(create_tables=True)
        qc.run(spawn=['worker'])

        # Fork-based supervisor:
        #   queue.yml: workers.processes / dispatchers.processes
        #   shell:    QUEBEC_SUPERVISOR=1 python -m quebec your.jobs
    """
    plan = None
    # Fork-based supervision is opt-in via QUEBEC_SUPERVISOR=1, so that an
    # existing deployment with `processes: >1` in queue.yml does not silently
    # switch from the single-process threaded runtime to fork mode on upgrade.
    if os.environ.get("QUEBEC_SUPERVISOR") == "1":
        try:
            plan = self.supervisor_plan_from_config()
        except Exception:
            plan = None

    if plan:
        from .supervisor import Supervisor

        if create_tables:
            self.create_tables()
        sup = Supervisor(
            self,
            plan,
            control_plane=control_plane,
            shutdown_timeout=self.shutdown_timeout,
        )
        sup.start()
        return

    self.start(
        create_tables=create_tables,
        control_plane=control_plane,
        spawn=spawn,
    )
    self.wait()


class ControlPlaneASGI:
    """ASGI bridge for asyncio and Trio hosts.

    Blocking Rust calls use the active runtime's worker threads and inherit
    the request's context variables. Receiving and sending stay on the event
    loop. ``backend`` can be "auto" (default), "asyncio", or "trio"; it selects
    the host runtime, it does not start a new event loop.

    Cancellation stops waiting for the response without interrupting a
    database action already running in a thread. Optional runtimes are
    imported lazily.
    """

    def __init__(self, quebec_instance, *, backend="auto"):
        if backend not in ("auto", "asyncio", "trio"):
            raise ValueError("backend must be 'auto', 'asyncio', or 'trio'")
        self.qc = quebec_instance
        self._backend = backend

    async def _run_request(self, request):
        backend = self._backend
        if backend == "auto":
            # A running Trio host has already imported Trio. Check its active
            # task, not just module presence (including Trio guest mode).
            trio = sys.modules.get("trio")
            if trio is not None:
                try:
                    trio.lowlevel.current_task()
                except RuntimeError:
                    pass
                else:
                    backend = "trio"

        if backend == "trio":
            import trio

            return await trio.to_thread.run_sync(
                self.qc.handle_control_plane_request, request, abandon_on_cancel=True
            )

        import asyncio

        return await asyncio.to_thread(self.qc.handle_control_plane_request, request)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return

        # Read request body
        body = b""
        while True:
            message = await receive()
            body += message.get("body", b"")
            if not message.get("more_body", False):
                break

        # Strip mount prefix (root_path) from path for the Axum router
        path = scope["path"]
        root_path = scope.get("root_path", "")
        if root_path and path.startswith(root_path):
            path = path[len(root_path) :] or "/"

        # SSE (/events) is not supported through the ASGI bridge because
        # handle_request collects the full body, which blocks forever on
        # infinite streams.  Reject with 204 so the frontend JS falls back
        # to polling /stats automatically.
        if path == "/events":
            await send(
                {
                    "type": "http.response.start",
                    "status": 204,
                    "headers": [],
                }
            )
            await send({"type": "http.response.body", "body": b""})
            return

        # Releasing the GIL inside Rust does not release this event-loop thread.
        # Offload the synchronous bridge using the active runtime's thread pool.
        # base_path is passed to Rust so templates generate correct prefixed URLs
        req = quebec.AsgiRequest(
            scope["method"],
            path,
            (scope.get("query_string") or b"").decode("latin-1"),
            list(scope.get("headers", [])),
            body,
            root_path,
        )
        status, headers, response_body = await self._run_request(req)

        # Rewrite Location headers for redirects (303 etc.)
        # The Rust handlers already emit prefixed Locations (from base_path or
        # the Referer); this is a belt-and-braces pass for any that don't.
        # Idempotent: skip if the Location already starts with the mount prefix.
        if root_path:
            prefix = root_path.encode()
            rewritten = []
            for name, value in headers:
                if (
                    name.lower() == b"location"
                    and value.startswith(b"/")
                    and value != prefix
                    and not value.startswith(prefix + b"/")
                ):
                    value = prefix + value
                rewritten.append((name, value))
            headers = rewritten

        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": headers,
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": response_body,
            }
        )


def _quebec_asgi_app(self, *, backend="auto"):
    """Return an ASGI application for the control plane.

    Mount this on a FastAPI/Starlette app to serve the control plane dashboard.
    Auto-detects asyncio or Trio; set ``backend="asyncio"`` or ``backend="trio"``
    to select the host runtime explicitly. Synchronous Rust requests run in
    its worker threads; /events retains the polling fallback. No AnyIO
    dependency is required, and Trio is loaded only for Trio requests.

    Example:
        app = FastAPI()
        qc = Quebec("postgres://localhost/mydb")
        app.mount("/quebec", qc.asgi_app())
    """
    return ControlPlaneASGI(self, backend=backend)


def _quebec_discover_jobs(
    self,
    *packages: str,
    recursive: bool = True,
    on_error: str = "raise",
) -> List[Type]:
    """Import the given packages and register every ``BaseClass`` subclass found.

    This is a thin wrapper around ``importlib`` + ``pkgutil`` that replaces the
    hand-rolled job-discovery loops most projects end up writing (scan a
    ``jobs`` package, ``issubclass(..., BaseClass)``, call ``register_job``).

    A class is only registered once, even if it is re-exported from multiple
    modules. Classes whose ``__module__`` does not fall under one of the given
    packages are ignored, so ``from some.lib import JobMixin`` will not leak
    unrelated classes into the worker registry.

    The worker registry is currently keyed by each class's ``__qualname__``, so
    two jobs sharing a qualified name (e.g. ``foo.jobs.CleanupJob`` and
    ``bar.jobs.CleanupJob``) would silently clobber each other. ``discover_jobs``
    raises ``ValueError`` on such collisions rather than letting them through.

    Args:
        *packages: Dotted package paths to scan (e.g. ``"app.services.jobs"``).
        recursive: When ``True`` (default), walk nested subpackages as well.
        on_error: How to handle import failures in submodules. ``"raise"``
            (default) re-raises the first ``ImportError``; ``"warn"`` emits a
            ``RuntimeWarning`` and continues with the remaining modules. The
            top-level package is always imported strictly — if the root fails
            to import, there is nothing to discover.

    Returns:
        The list of ``BaseClass`` subclasses that were registered, in discovery
        order.

    Raises:
        ValueError: If no packages are given, if ``on_error`` is not one of the
            supported values, or if two discovered classes collide on
            ``__qualname__``.
        ImportError: Propagated from submodule imports when ``on_error="raise"``.

    Example:
        qc = quebec.Quebec(dsn)
        qc.discover_jobs("app.services.jobs")
        qc.run()
    """
    import importlib
    import pkgutil
    import warnings

    if not packages:
        raise ValueError("discover_jobs() requires at least one package name")
    if on_error not in ("raise", "warn"):
        raise ValueError(
            f"discover_jobs() on_error must be 'raise' or 'warn', got {on_error!r}"
        )

    registered: List[Type] = []
    seen: set = set()
    by_qualname: dict = {}

    def _scan_module(module) -> None:
        for obj in module.__dict__.values():
            if not isinstance(obj, type):
                continue
            if not issubclass(obj, BaseClass) or obj is BaseClass:
                continue
            if obj in seen:
                continue
            if not any(
                obj.__module__ == pkg or obj.__module__.startswith(pkg + ".")
                for pkg in packages
            ):
                continue
            existing = by_qualname.get(obj.__qualname__)
            if existing is not None and existing is not obj:
                raise ValueError(
                    f"discover_jobs() found two classes sharing qualname "
                    f"{obj.__qualname__!r}: {existing.__module__}.{existing.__qualname__} "
                    f"and {obj.__module__}.{obj.__qualname__}. Quebec's worker "
                    "registry is keyed by qualname, so the later registration "
                    "would silently replace the earlier one. Rename one of the "
                    "classes or skip this package."
                )
            seen.add(obj)
            by_qualname[obj.__qualname__] = obj
            self.register_job(obj)
            registered.append(obj)

    def _safe_import(module_name: str):
        try:
            return importlib.import_module(module_name)
        except ImportError as exc:
            if on_error == "raise":
                raise
            warnings.warn(
                f"discover_jobs: skipping {module_name!r} (import failed: {exc})",
                RuntimeWarning,
                stacklevel=2,
            )
            return None

    for pkg_name in packages:
        # Top-level package must import cleanly — we cannot walk a missing package.
        package = importlib.import_module(pkg_name)
        _scan_module(package)

        pkg_path = getattr(package, "__path__", None)
        if pkg_path is None:
            # Plain module, not a package — nothing else to walk.
            continue

        walker = pkgutil.walk_packages if recursive else pkgutil.iter_modules
        for info in walker(pkg_path, prefix=f"{pkg_name}."):
            module_name = info.name
            if any(part.startswith("_") for part in module_name.split(".")):
                continue
            submodule = _safe_import(module_name)
            if submodule is None:
                continue
            _scan_module(submodule)

    return registered


# Attach methods to Quebec class
Quebec.batch = _quebec_batch
Quebec.find_batch = _quebec_find_batch
Quebec.find_batch_by_active_job_batch_id = _quebec_find_batch_by_active_job_batch_id
Quebec.start = _quebec_start
Quebec.wait = _quebec_wait
Quebec.run = _quebec_run
Quebec.asgi_app = _quebec_asgi_app
Quebec.discover_jobs = _quebec_discover_jobs
