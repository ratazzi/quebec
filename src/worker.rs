use crate::context::*;
use crate::entities::*;
use crate::error::{QuebecError, Result};
use crate::log_highlight::hl;
use crate::process::{ProcessInfo, ProcessTrait};
use crate::query_builder;
use crate::semaphore::release_semaphore;
use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use tracing::{debug, error, info, trace, warn};

use pyo3::exceptions::PyBaseException;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

use sea_orm::TransactionTrait;
use sea_orm::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;
use tokio::sync::mpsc::Sender;
use tokio::sync::Mutex;

use tracing::Instrument;

use pyo3::exceptions::PyTypeError;
use pyo3::types::{PyBool, PyDict, PyList, PyTuple, PyType};

use crate::notify::NotifyManager;

// USDT probes are a no-op on 32-bit x86: the probe crate's inline assembly
// needs more registers than the target has (see Cargo.toml).
#[cfg(not(target_arch = "x86"))]
macro_rules! usdt {
    ($($t:tt)*) => {
        probe::probe!($($t)*)
    };
}
#[cfg(target_arch = "x86")]
macro_rules! usdt {
    ($provider:ident, $name:ident $(, $arg:expr)* $(,)?) => {{
        $(let _ = &$arg;)*
    }};
}

fn reported_worker_rss_bytes(
    last_rss_bytes: &AtomicU64,
    current_rss_bytes: Option<u64>,
) -> Option<u64> {
    if let Some(rss_bytes) = current_rss_bytes {
        last_rss_bytes.store(rss_bytes, Ordering::Relaxed);
        Some(rss_bytes)
    } else {
        let rss_bytes = last_rss_bytes.load(Ordering::Relaxed);
        (rss_bytes > 0).then_some(rss_bytes)
    }
}

struct JsonValueRef<'a>(&'a serde_json::Value);

impl<'a, 'py> pyo3::IntoPyObject<'py> for JsonValueRef<'a> {
    type Target = PyAny;
    type Output = Bound<'py, PyAny>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        Ok(json_to_py(py, self.0)?.into_bound(py))
    }
}

fn json_to_py(py: Python<'_>, value: &serde_json::Value) -> PyResult<Py<PyAny>> {
    match value {
        serde_json::Value::String(s) => Ok(s.into_pyobject(py)?.into()),
        serde_json::Value::Number(n) => {
            if let Some(val) = n.as_i64() {
                Ok(val.into_pyobject(py)?.into())
            } else if let Some(val) = n.as_u64() {
                Ok(val.into_pyobject(py)?.into())
            } else if let Some(val) = n.as_f64() {
                Ok(val.into_pyobject(py)?.into())
            } else {
                Ok(py.None())
            }
        }
        serde_json::Value::Bool(b) => Ok(PyBool::new(py, *b).as_ref().into_pyobject(py)?.into()),
        serde_json::Value::Array(arr) => {
            let py_list = PyList::new(py, arr.iter().map(JsonValueRef))?;
            Ok(py_list.into_pyobject(py)?.into())
        }
        serde_json::Value::Object(obj) => {
            let py_dict = PyDict::new(py);
            for (key, value) in obj {
                py_dict.set_item(key, json_to_py(py, value)?)?;
            }
            Ok(py_dict.into_pyobject(py)?.into())
        }
        serde_json::Value::Null => Ok(py.None()),
    }
}

#[derive(Debug, Clone, Default)]
pub struct HookFlags {
    pub before_enqueue: bool,
    pub around_enqueue: bool,
    pub after_enqueue: bool,
    pub before_perform: bool,
    pub around_perform: bool,
    pub after_perform: bool,
    pub after_discard: bool,
    /// `after_discard(self, error)` rather than the older `after_discard(self)`.
    pub after_discard_takes_error: bool,
}

/// Outcome of `Worker::try_consume_rate_for_candidate`.
#[derive(Debug, Clone, Copy)]
enum RateGateResult {
    /// The candidate may proceed to claim.
    Granted,
    /// The candidate has been removed from `ready_executions` and routed
    /// (rescheduled or marked finished). The caller must skip to the next
    /// candidate.
    Routed,
}

/// Outcome of running a candidate past the claim-time gates.
///
/// Used by the `experimental_global_priority` poll, which needs to tell "this
/// queue is done for now" apart from "this row went away": the first shrinks
/// the queue list it polls with, the second only means re-poll.
enum CandidateGate {
    /// Clear to claim.
    Accept,
    /// The queue's concurrency slot is full, so nothing else in this queue can
    /// be claimed on this poll either.
    QueueExhausted,
    /// The rate limiter routed the candidate out of `ready_executions`. The
    /// queue itself is still open.
    Dropped,
}

#[pyclass(name = "Runnable", subclass)]
#[derive(Debug)]
pub struct Runnable {
    pub class_name: String,
    pub module_path: String,
    pub handler: Py<PyAny>,
    pub queue_as: String,
    pub priority: i64,
    pub(crate) retry_info: Option<RetryInfo>,
    pub concurrency_limit: Option<i32>,
    pub concurrency_duration: Option<i32>, // in seconds
    pub concurrency_on_conflict: ConcurrencyConflict,
    /// Continuation info for interrupted jobs (step name, cursor, original args)
    pub(crate) continuation_info: Option<ContinuationInfo>,
    pub hooks: HookFlags,
    /// Experimental sliding-window rate limit. `rate_limit_max.is_some()` is
    /// the discriminator — when None, the claim path's `rate_limit_enabled`
    /// gate short-circuits without ever calling into this struct.
    pub rate_limit_max: Option<i32>,
    pub rate_limit_duration_seconds: Option<i32>,
    pub rate_limit_on_throttle: crate::context::RateLimitConflict,
    /// Worker-local stop-the-world flag. When true, claiming this class flips
    /// `AppContext.exclusive_active`: the dispatcher stops claiming new work, the
    /// exclusive picker waits for other in-flight jobs on this worker to drain,
    /// then runs alone. Scope is the current worker process — combine with
    /// `concurrency_limit = 1` + a `concurrency_key` for cluster-wide
    /// single-instance. Default false.
    pub exclusive: bool,
}

/// How long a continuable job that failed after advancing waits before it
/// resumes: Rails' `resume_options` default, `{ wait: 5.seconds }`.
const RESUME_AFTER_ERROR_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Pause between cleanup batches; false if shutdown began meanwhile.
async fn pause_unless_shutdown(shutdown: &CancellationToken) -> bool {
    tokio::select! {
        _ = shutdown.cancelled() => false,
        _ = tokio::time::sleep(std::time::Duration::from_millis(300)) => true,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ContinuationInfo {
    pub(crate) state: crate::continuation::ContinuationState,
    pub(crate) resumptions: i32,
    /// Whether this execution completed a step or moved a cursor.
    pub(crate) advanced: bool,
}

impl ContinuationInfo {
    /// Whether any step has completed or holds a cursor.
    fn has_progress(&self) -> bool {
        !self.state.completed.is_empty() || self.state.current.is_some()
    }

    /// `arguments` with this run's step progress and resumption count in
    /// place of the ones loaded at start, as ActiveJob's `serialize` does for
    /// `retry_job`. Everything else in `arguments` (e.g. the bumped
    /// `executions`) is kept.
    fn apply_to(&self, arguments: &str) -> String {
        let (_, _, base) = crate::continuation::parse_continuation_from_arguments(Some(arguments));
        crate::continuation::serialize_continuation_to_arguments(
            &base,
            &self.state,
            self.resumptions,
        )
        .to_string()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RetryInfo {
    pub(crate) scheduled_at: chrono::NaiveDateTime,
    pub(crate) arguments: String,
}

/// Outcome of matching a job error against its `retry_on` declarations.
enum RetryDecision {
    /// Attempts remain — re-enqueue with the strategy's wait.
    Retry {
        strategy: RetryStrategy,
        exception_key: String,
    },
    /// The matching declaration is out of attempts. Carries the strategy so the
    /// caller can run its handler (mirrors ActiveJob's `retry_on ... do` block,
    /// which fires once attempts are exhausted).
    Exhausted { strategy: RetryStrategy },
}

impl Runnable {
    pub fn new(class_name: String, handler: Py<PyAny>, queue_as: String, priority: i64) -> Self {
        Self {
            class_name,
            module_path: String::new(),
            handler,
            queue_as,
            priority,
            retry_info: None,
            concurrency_limit: None,
            concurrency_duration: None,
            concurrency_on_conflict: ConcurrencyConflict::default(),
            continuation_info: None,
            hooks: HookFlags::default(),
            rate_limit_max: None,
            rate_limit_duration_seconds: None,
            rate_limit_on_throttle: crate::context::RateLimitConflict::default(),
            exclusive: false,
        }
    }

    /// Safe clone method that requires GIL
    pub fn clone_with_gil(&self, _py: Python<'_>) -> Self {
        Self {
            class_name: self.class_name.clone(),
            module_path: self.module_path.clone(),
            handler: self.handler.clone(),
            queue_as: self.queue_as.clone(),
            priority: self.priority,
            retry_info: self.retry_info.clone(),
            concurrency_limit: self.concurrency_limit,
            concurrency_duration: self.concurrency_duration,
            concurrency_on_conflict: self.concurrency_on_conflict,
            continuation_info: self.continuation_info.clone(),
            hooks: self.hooks.clone(),
            rate_limit_max: self.rate_limit_max,
            rate_limit_duration_seconds: self.rate_limit_duration_seconds,
            rate_limit_on_throttle: self.rate_limit_on_throttle,
            exclusive: self.exclusive,
        }
    }

    /// Get the concurrency constraint for this job with given arguments
    /// Returns Some(ConcurrencyConstraint) if concurrency control is enabled, None otherwise
    /// Handles Python GIL internally and performs all checks once
    pub fn get_concurrency_constraint<T, K>(
        &self,
        args: Option<T>,
        kwargs: Option<K>,
    ) -> Result<Option<ConcurrencyConstraint>>
    where
        T: crate::utils::IntoPython,
        K: crate::utils::IntoPython,
    {
        self.get_concurrency_constraint_on(args, kwargs, None)
    }

    pub(crate) fn get_concurrency_constraint_on<T, K>(
        &self,
        args: Option<T>,
        kwargs: Option<K>,
        instance: Option<Py<PyAny>>,
    ) -> Result<Option<ConcurrencyConstraint>>
    where
        T: crate::utils::IntoPython,
        K: crate::utils::IntoPython,
    {
        Python::attach(|py| {
            let bound = self.handler.bind(py);
            let instance = match instance {
                Some(instance) => instance.into_bound(py),
                None => bound.call0()?,
            };

            // Check if the instance has a concurrency_key method (not just the property)
            if !instance.hasattr("concurrency_key")? {
                return Ok(None);
            }

            // Get the concurrency_key attribute and check if it's callable
            let concurrency_key_attr = instance.getattr("concurrency_key")?;
            if concurrency_key_attr.is_none() || !concurrency_key_attr.is_callable() {
                return Ok(None);
            }

            // Convert args to Python tuple
            let py_args: Py<pyo3::types::PyTuple> = if let Some(args_value) = args {
                let args_py = args_value.into_python(py)?;
                let args_bound = args_py.bind(py);

                if args_bound.is_instance_of::<pyo3::types::PyTuple>() {
                    args_bound.cast::<pyo3::types::PyTuple>()?.clone().into()
                } else if args_bound.is_instance_of::<pyo3::types::PyList>() {
                    let list = args_bound.cast::<pyo3::types::PyList>()?;
                    pyo3::types::PyTuple::new(py, list)?.into()
                } else {
                    // Single value - wrap in tuple
                    pyo3::types::PyTuple::new(py, &[args_bound])?.into()
                }
            } else {
                pyo3::types::PyTuple::empty(py).into()
            };

            // Convert kwargs to Python dict
            let py_kwargs: Py<pyo3::types::PyDict> = if let Some(kwargs_value) = kwargs {
                let kwargs_py = kwargs_value.into_python(py)?;
                let kwargs_bound = kwargs_py.bind(py);

                if kwargs_bound.is_instance_of::<pyo3::types::PyDict>() {
                    kwargs_bound.cast::<pyo3::types::PyDict>()?.clone().into()
                } else {
                    // If not a dict, create empty dict
                    pyo3::types::PyDict::new(py).into()
                }
            } else {
                pyo3::types::PyDict::new(py).into()
            };

            // Call the concurrency_key method with the job arguments
            let result = concurrency_key_attr.call(py_args.bind(py), Some(&py_kwargs.bind(py)))?;

            // Mirror Solid Queue's `[group, key].compact.join("/")` semantics:
            // when the user's `concurrency_key` returns None or empty string,
            // fall back to a group-only key instead of silently dropping
            // concurrency control. `warn!` so users who forgot `return` (Python
            // default-returns None) discover the misconfiguration via logs.
            let raw_key = if result.is_none() {
                None
            } else {
                let s = result.extract::<String>()?;
                if s.is_empty() {
                    None
                } else {
                    Some(s)
                }
            };

            // Get concurrency_group (defaults to class name)
            let concurrency_group = if instance.hasattr("concurrency_group")? {
                instance.getattr("concurrency_group")?.extract::<String>()?
            } else {
                self.class_name.clone()
            };

            // Build final concurrency_key — "group/key" when key is non-empty,
            // otherwise group-only (matches Solid Queue's behaviour).
            let key = match &raw_key {
                Some(k) => format!("{concurrency_group}/{k}"),
                None => {
                    warn!(
                        class = self.class_name,
                        "concurrency_key returned None or empty string; falling back to \
                         group-only key '{concurrency_group}'. Implement the method to \
                         return a non-empty per-instance string for proper isolation."
                    );
                    concurrency_group.clone()
                }
            };

            // Return explicit limit or default to 1 (per Solid Queue spec)
            let limit = self.concurrency_limit.unwrap_or(1);

            // Return duration (convert from seconds to chrono::Duration)
            let duration = self
                .concurrency_duration
                .map(|seconds| chrono::Duration::seconds(seconds as i64));

            Ok(Some(ConcurrencyConstraint {
                key,
                limit,
                duration,
                on_conflict: self.concurrency_on_conflict,
            }))
        })
        .map_err(|e: PyErr| QuebecError::Python(format!("get_concurrency_constraint: {e}")))
    }

    /// Call the Python instance's `rate_limit_key(*args, **kwargs)` method.
    /// `arguments_json` is the raw `jobs.arguments` column (a Solid-Queue-style
    /// envelope `{ "arguments": [...], ... }`). Falls back to the class name
    /// if the method is missing for any reason — defensive only, since
    /// `BaseClass` always provides a default.
    pub fn compute_rate_limit_key(&self, arguments_json: &str) -> Result<String> {
        Python::attach(|py| -> PyResult<String> {
            let bound = self.handler.bind(py);
            let instance = bound.call0()?;

            if !instance.hasattr("rate_limit_key")? {
                return Ok(self.class_name.clone());
            }
            let attr = instance.getattr("rate_limit_key")?;
            if !attr.is_callable() {
                return Ok(self.class_name.clone());
            }

            // Decode the args envelope. Tolerate any shape — bad JSON or
            // missing "arguments" just means call with empty args.
            //
            // Solid Queue / Quebec wraps the args dict more than once
            // depending on the enqueue path (perform_later vs scheduler);
            // mirror Execution::parse_job_arguments_from_json
            // and walk nested `arguments` keys until we reach the Array.
            let parsed = serde_json::from_str::<serde_json::Value>(arguments_json)
                .unwrap_or(serde_json::Value::Null);
            let mut v = &parsed;
            while let serde_json::Value::Object(o) = v {
                match o.get("arguments") {
                    Some(next @ serde_json::Value::Array(_)) => {
                        v = next;
                        break;
                    }
                    Some(next @ serde_json::Value::Object(_)) => v = next,
                    _ => break,
                }
            }
            let args_array = match v {
                serde_json::Value::Array(arr) => arr.as_slice(),
                _ => &[],
            };

            // Split off `_quebec_kwargs` marker dict at tail (mirrors
            // parse_job_arguments_from_json on the Execution side).
            let (positional, kwargs_map) = match args_array.last() {
                Some(serde_json::Value::Object(obj)) if obj.contains_key("_quebec_kwargs") => {
                    (&args_array[..args_array.len() - 1], Some(obj))
                }
                _ => (args_array, None),
            };

            let py_args = pyo3::types::PyTuple::new(py, positional.iter().map(JsonValueRef))?;

            let py_kwargs = pyo3::types::PyDict::new(py);
            if let Some(kw) = kwargs_map {
                for (k, v) in kw {
                    if k != "_quebec_kwargs" && k != "_aj_symbol_keys" {
                        py_kwargs.set_item(k, json_to_py(py, v)?)?;
                    }
                }
            }

            // Fall back to class name on any user-side failure (raise,
            // non-str, None). Surfacing PyErr would bounce the claim_job tx
            // and leave the candidate spinning in ready until the user fixes
            // their code.
            match attr
                .call(py_args, Some(&py_kwargs))
                .and_then(|r| r.extract::<String>())
            {
                Ok(s) if !s.is_empty() => Ok(s),
                Ok(_) => Ok(self.class_name.clone()),
                Err(e) => {
                    warn!(
                        class = self.class_name,
                        "rate_limit_key failed ({e}); using class name as bucket"
                    );
                    Ok(self.class_name.clone())
                }
            }
        })
        .map_err(|e: PyErr| QuebecError::Python(format!("compute_rate_limit_key: {e}")))
    }

    /// Check if should retry, return matching retry strategy and its exception key.
    /// Matches ActiveJob's behavior: find the first matching exception declaration,
    /// then check that declaration's per-exception counter (not the global executions).
    fn should_retry(
        &self,
        py: Python,
        bound: &Bound<PyAny>,
        error: &PyErr,
        job_arguments: Option<&str>,
    ) -> PyResult<Option<RetryDecision>> {
        if !bound.hasattr("retry_on")? {
            return Ok(None);
        }

        let retry_strategies = bound.getattr("retry_on")?.extract::<Vec<RetryStrategy>>()?;

        for strategy in retry_strategies {
            if !self.is_exception_match(py, &strategy.exceptions, error)? {
                continue;
            }

            // Found matching strategy — check per-exception counter
            let key = Self::strategy_exception_key(py, &strategy.exceptions)?;
            let count = crate::utils::get_exception_executions(job_arguments, &key);
            if i64::from(count) + 1 >= strategy.attempts {
                // Exhausted for this declaration — don't try other strategies
                // (matches ActiveJob's rescue_from: first match wins)
                return Ok(Some(RetryDecision::Exhausted { strategy }));
            }

            return Ok(Some(RetryDecision::Retry {
                strategy,
                exception_key: key,
            }));
        }

        Ok(None)
    }

    /// Generate an exception key from a strategy's exception list.
    /// Matches ActiveJob's `exceptions.to_s` format: "[RuntimeError, IOError]".
    fn strategy_exception_key(py: Python, exceptions: &Py<PyAny>) -> PyResult<String> {
        let bound = exceptions.bind(py);
        let mut names = Vec::new();

        if let Ok(exception_type) = bound.cast::<PyType>() {
            names.push(exception_type.qualname()?.to_string());
        } else if let Ok(exception_tuple) = bound.cast::<PyTuple>() {
            for item in exception_tuple.iter() {
                if let Ok(t) = item.cast::<PyType>() {
                    names.push(t.qualname()?.to_string());
                }
            }
        }

        Ok(format!("[{}]", names.join(", ")))
    }

    /// Check if should discard, return matching discard strategy
    fn should_discard(
        &self,
        py: Python,
        bound: &Bound<PyAny>,
        error: &PyErr,
    ) -> PyResult<Option<DiscardStrategy>> {
        if !bound.hasattr("discard_on")? {
            return Ok(None);
        }

        let discard_strategies = bound
            .getattr("discard_on")?
            .extract::<Vec<DiscardStrategy>>()?;

        for strategy in discard_strategies {
            if self.is_exception_match(py, &strategy.exceptions, error)? {
                return Ok(Some(strategy));
            }
        }

        Ok(None)
    }

    /// Check if has rescue handling, return matching rescue strategy
    fn should_rescue(
        &self,
        py: Python,
        bound: &Bound<PyAny>,
        error: &PyErr,
    ) -> PyResult<Option<RescueStrategy>> {
        if !bound.hasattr("rescue_from")? {
            return Ok(None);
        }

        let rescue_strategies = bound
            .getattr("rescue_from")?
            .extract::<Vec<RescueStrategy>>()?;

        for strategy in rescue_strategies {
            if self.is_exception_match(py, &strategy.exceptions, error)? {
                return Ok(Some(strategy));
            }
        }

        Ok(None)
    }

    /// Check whether `error` matches the strategy's declared exception spec.
    ///
    /// The spec must be an exception class or a tuple of them. Every entry is
    /// validated up front: anything that is not a `BaseException` subclass
    /// (e.g. a lambda or a non-exception type) can never match and is almost
    /// certainly a misconfiguration, so it is warned about regardless of
    /// whether another entry in the tuple matched.
    fn is_exception_match(
        &self,
        py: Python,
        exceptions: &Py<PyAny>,
        error: &PyErr,
    ) -> PyResult<bool> {
        let bound = exceptions.bind(py);

        // Normalize a single class or a tuple of classes into a flat item list.
        let items: Vec<Bound<PyAny>> = match bound.cast::<PyTuple>() {
            Ok(tuple) => tuple.iter().collect(),
            Err(_) => vec![bound.clone()],
        };

        let mut matched = false;
        for item in &items {
            let valid_class = item
                .cast::<PyType>()
                .ok()
                .filter(|ty| ty.is_subclass_of::<PyBaseException>().unwrap_or(false));

            match valid_class {
                Some(ty) => {
                    if error.is_instance(py, ty) {
                        matched = true;
                    }
                }
                None => warn!(
                    "retry_on/discard_on/rescue_from exception spec must be exception \
                     classes; got an unsupported entry (e.g. a lambda or non-exception \
                     type), which can never match and was ignored"
                ),
            }
        }

        Ok(matched)
    }

    /// Build the job instance handed to error-strategy handlers as the first
    /// argument, mirroring ActiveJob's `yield self, error` (the block's first
    /// parameter is the job instance), and the instance `after_discard` runs
    /// on: instantiate the job class and stamp its id.
    /// Falls back to `None` so the handler still receives `error`.
    fn build_job_instance<'py>(
        &self,
        py: Python<'py>,
        job: &quebec_jobs::Model,
    ) -> Option<Bound<'py, PyAny>> {
        let instance = self.handler.bind(py).call0().ok()?;
        instance.setattr("id", job.id).ok();
        Self::inject_batch_ids(&instance, job, None).ok();
        Some(instance)
    }

    /// Stamp the batch ids `BaseClass.batch` reads: the member batch from the
    /// jobs row, and for callback jobs the batch that enqueued them (carried
    /// only in the serialized envelope, as in Active Job).
    fn inject_batch_ids(
        instance: &Bound<'_, PyAny>,
        job: &quebec_jobs::Model,
        parsed_arguments: Option<&serde_json::Value>,
    ) -> PyResult<()> {
        instance.setattr("_batch_id", job.batch_id)?;
        let callback_batch_id = parsed_arguments.map_or_else(
            || crate::utils::get_callback_batch_id(job.arguments.as_deref()),
            crate::utils::get_callback_batch_id_from_value,
        );
        instance.setattr("_callback_batch_id", callback_batch_id)
    }

    /// Invoke an error-strategy handler with `(job, error)`. An error raised
    /// inside the handler is logged and returned so the caller can decide
    /// whether it fails the job.
    fn call_strategy_handler(
        &self,
        py: Python,
        handler: &Py<PyAny>,
        job: &quebec_jobs::Model,
        error: &PyErr,
        label: &str,
    ) -> PyResult<()> {
        let job_arg = self
            .build_job_instance(py, job)
            .unwrap_or_else(|| py.None().into_bound(py));
        handler
            .call1(py, (job_arg, error.value(py)))
            .map(|_| ())
            .inspect_err(|handler_error| warn!("Error in {label} handler: {handler_error}"))
    }

    /// Handle discard - run the handler and `after_discard`, then mark the job
    /// completed without recording a failure. As in ActiveJob's
    /// `discard_on ... do |job, error|`, an error raised by the handler
    /// propagates: the job fails with it and `after_discard` is skipped.
    fn handle_discard(
        &self,
        py: Python,
        strategy: &DiscardStrategy,
        error: &PyErr,
        job: &mut quebec_jobs::Model,
    ) -> Result<quebec_jobs::Model> {
        // Call discard handler (if any)
        if let Some(handler) = &strategy.handler {
            if let Err(handler_error) =
                self.call_strategy_handler(py, handler, job, error, "discard")
            {
                return self.handle_handler_failure(py, job, error, &handler_error);
            }
        }

        let error_name = error
            .get_type(py)
            .name()
            .map_or_else(|_| "unknown error".to_string(), |s| s.to_string());
        info!("Job discarded due to {}", error_name);

        self.finish_given_up(py, job, error)
    }

    /// Complete a job that was given up after its error was handled (discarded,
    /// or retries exhausted with a handler): run `after_discard`, then mark the
    /// job finished. A hook error fails the job instead.
    fn finish_given_up(
        &self,
        py: Python,
        job: &mut quebec_jobs::Model,
        error: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        match self.run_after_discard(py, job, error) {
            Ok(()) => Ok(job.clone()),
            Err(hook_error) => self.handle_handler_failure(py, job, error, &hook_error),
        }
    }

    /// Run the job's `after_discard` hook, mirroring ActiveJob's
    /// `run_after_discard_procs`: it fires whenever the job is given up for
    /// good — discarded, retries exhausted, or failed with no strategy
    /// handling the error — and receives that error when the hook accepts an
    /// argument. A hook error is returned so the caller fails the job with it,
    /// as ActiveJob re-raises it.
    fn run_after_discard(
        &self,
        py: Python,
        job: &quebec_jobs::Model,
        error: &PyErr,
    ) -> PyResult<()> {
        if !self.hooks.after_discard {
            return Ok(());
        }
        let Some(instance) = self.build_job_instance(py, job) else {
            return Ok(());
        };
        let result = if self.hooks.after_discard_takes_error {
            instance.call_method1("after_discard", (error.value(py),))
        } else {
            instance.call_method0("after_discard")
        };
        result
            .map(|_| ())
            .inspect_err(|hook_error| warn!("Error in after_discard hook: {hook_error}"))
    }

    /// Handle retry exhaustion — run the strategy's handler and mark the job
    /// completed without recording a failure. Mirrors ActiveJob's
    /// `retry_on ... do |job, error|` block, which fires once attempts are used up.
    /// As in ActiveJob, an error raised by the handler (e.g. re-raising
    /// `error`) propagates and fails the job with that error.
    fn handle_retry_exhausted(
        &self,
        py: Python,
        strategy: &RetryStrategy,
        error: &PyErr,
        job: &mut quebec_jobs::Model,
    ) -> Result<quebec_jobs::Model> {
        if let Some(handler) = &strategy.handler {
            if let Err(handler_error) = self.call_strategy_handler(py, handler, job, error, "retry")
            {
                return self.handle_handler_failure(py, job, error, &handler_error);
            }
        }

        let error_name = error
            .get_type(py)
            .name()
            .map_or_else(|_| "unknown error".to_string(), |s| s.to_string());
        info!("Job retries exhausted for {error_name}, handled by retry handler");

        self.finish_given_up(py, job, error)
    }

    /// Create error payload
    fn create_error_payload(&self, py: Python, error: &PyErr) -> String {
        let mut backtrace: Vec<String> = vec![];
        if let Some(tb) = error.traceback(py) {
            if let Ok(formatted) = tb.format() {
                backtrace = formatted.to_string().lines().map(String::from).collect();
            }
        }

        let exception_class = error
            .get_type(py)
            .name()
            .map_or_else(|_| "UnknownError".to_string(), |s| s.to_string());

        let error_payload = serde_json::json!({
            "exception_class": exception_class,
            "message": error.value(py).to_string(),
            "backtrace": backtrace,
        });

        serde_json::to_string(&error_payload)
            .unwrap_or_else(|_| "Failed to serialize error".to_string())
    }

    fn invoke(
        &mut self,
        job: &mut quebec_jobs::Model,
        cancellation_token: Option<CancellationToken>,
    ) -> Result<quebec_jobs::Model> {
        // Execute Python task and handle any errors in a single GIL acquisition
        Python::attach(|py| {
            // Execute Python task within the same GIL session
            match self.execute_python_task(py, job, cancellation_token) {
                Ok(_) => Ok(job.clone()),
                Err(error) => {
                    // Handle execution error within the same GIL session
                    // This prevents other threads from acquiring GIL between task execution and error handling
                    self.handle_execution_error(py, job, &error)
                }
            }
        })
    }

    /// Run `before_perform`, `perform` (wrapped by `around_perform` when
    /// overridden) and `after_perform`. Every error comes back as `Err`,
    /// whichever of them raised it, so the caller handles them in one place.
    fn perform_with_hooks(
        &self,
        py: Python,
        instance: &Bound<'_, PyAny>,
        args: &Py<PyTuple>,
        kwargs: &Py<PyDict>,
    ) -> PyResult<()> {
        if self.hooks.before_perform {
            instance.call_method0("before_perform")?;
        }

        let perform = || {
            instance
                .getattr("perform")?
                .call(args.bind(py), Some(kwargs.bind(py)))
                .map(|_| ())
        };

        if self.hooks.around_perform {
            // Yield-style: def around_perform(self): ... yield ... perform runs at yield
            let gen = instance.call_method0("around_perform")?;
            let next = py.import("builtins")?.getattr("next")?;
            let is_stop = |e: &PyErr| e.is_instance_of::<pyo3::exceptions::PyStopIteration>(py);
            match next.call1((&gen,)) {
                // Generator returned without yielding — skip perform (job completes normally)
                Err(e) if is_stop(&e) => {
                    info!("Job `{}' skipped by around_perform hook", self.class_name);
                    return Ok(());
                }
                Err(e) => return Err(e),
                Ok(_) => {}
            }
            // Execute perform() at the yield point, then resume the generator.
            // If perform failed, throw its error into the generator: the hook
            // may swallow it (job succeeds); otherwise perform's own error is
            // the job's error.
            match perform() {
                Ok(()) => match next.call1((&gen,)) {
                    Err(e) if !is_stop(&e) => return Err(e),
                    _ => {}
                },
                Err(err) => match gen.call_method1("throw", (err.get_type(py), err.value(py))) {
                    Err(e) if !is_stop(&e) => return Err(err),
                    _ => {}
                },
            }
        } else {
            perform()?;
        }

        // after_perform — only if overridden and perform() actually ran
        if self.hooks.after_perform {
            if let Err(e) = instance.call_method0("after_perform") {
                error!("after_perform hook error: {:?}", e);
            }
        }
        Ok(())
    }

    /// Copy the continuation state the job instance reached into
    /// `continuation_info`, when it changed during this run.
    fn capture_continuation_state(&mut self, instance: &Bound<'_, PyAny>) {
        let continuable = instance
            .getattr("_continuation")
            .ok()
            .and_then(|attr| attr.extract::<crate::continuation::Continuable>().ok());
        let (Some(continuable), Some(info)) = (continuable, self.continuation_info.as_mut()) else {
            return;
        };
        info.advanced = continuable.advanced();
        let captured = continuable.get_state().ok().filter(|(_, _, dirty)| *dirty);
        if let Some((state, resumptions, _)) = captured {
            info.state = state;
            info.resumptions = resumptions;
            debug!(
                "Captured continuation state: completed={:?}, current={:?}",
                info.state.completed, info.state.current
            );
        }
    }

    /// Execute Python task (parameter parsing + invocation)
    fn execute_python_task(
        &mut self,
        py: Python,
        job: &quebec_jobs::Model,
        cancellation_token: Option<CancellationToken>,
    ) -> PyResult<()> {
        use crate::continuation::{parse_continuation_from_arguments, Continuable};

        // Parse continuation state from arguments
        let (cont_state, resumptions, original_args) =
            parse_continuation_from_arguments(job.arguments.as_deref());

        // Keep the loaded state; it is updated from the instance on error
        self.continuation_info = Some(ContinuationInfo {
            state: cont_state.clone(),
            resumptions,
            advanced: false,
        });

        // Parse task parameters from original args (without continuation metadata)
        let (args, kwargs) = Self::parse_job_arguments_from_json(py, &original_args)?;

        // Create Python instance and invoke
        let bound = self.handler.bind(py);
        let instance = bound.call0()?;
        instance.setattr("id", job.id)?;
        let executions = crate::utils::get_executions_from_value(&original_args);
        instance.setattr("executions", executions)?;
        Self::inject_batch_ids(&instance, job, Some(&original_args))?;

        // Check if the job class inherits from Continuable mixin
        // We check for _continuation attribute (defined in Continuable class) and verify it's None
        // (indicating it's from the class definition, not accidentally set)
        let is_continuable = if let Ok(cont_attr) = instance.getattr("_continuation") {
            // Has _continuation attribute - check if it's the class default (None)
            // This is a reliable indicator that the class inherits from Continuable
            cont_attr.is_none()
        } else {
            false
        };

        if is_continuable {
            // Create a Continuable instance with the restored state
            // Pass the cancellation token so checkpoint() can detect SIGTERM
            let continuable = Continuable::with_state(cont_state, resumptions, cancellation_token);

            // Inject the continuation context into the instance
            let cont_py = continuable.into_pyobject(py)?;
            instance.setattr("_continuation", cont_py.clone())?;

            // Make step method available on instance (delegates to _continuation.step)
            // This is handled by the Python Continuable mixin
        }

        let result = self.perform_with_hooks(py, &instance, &args, &kwargs);

        // On any error (including JobInterrupted) — from perform or from a
        // hook before or after it — capture the continuation state from the
        // instance BEFORE it goes out of scope, so a retry or resume keeps
        // the steps completed so far.
        if result.is_err() {
            self.capture_continuation_state(&instance);
        }

        // Propagate the result (error or success)
        result?;

        // After successful execution, clear continuation info
        self.continuation_info = None;

        Ok(())
    }

    /// Parse job arguments from JSON value (used for continuation support)
    pub(crate) fn parse_job_arguments_from_json(
        py: Python,
        json_args: &serde_json::Value,
    ) -> PyResult<(Py<PyTuple>, Py<PyDict>)> {
        let mut v = json_args;

        // Unwrap nested "arguments" key until we reach the actual Array.
        // Flat (SQ/scheduler): {"arguments": [1, 2], ...}
        // Double-nested (perform_later → enqueue_job): {"arguments": {"arguments": [1, 2], ...}, ...}
        while let serde_json::Value::Object(o) = v {
            match o.get("arguments") {
                Some(next @ serde_json::Value::Array(_)) => {
                    v = next;
                    break;
                }
                Some(next @ serde_json::Value::Object(_)) => v = next,
                _ => break,
            }
        }

        // If not an array, wrap it
        let empty = serde_json::Value::Array(vec![]);
        if !v.is_array() {
            v = &empty;
        }

        let binding = json_to_py(py, v)?;
        let args = binding.cast_bound::<pyo3::types::PyList>(py).map_err(|e| {
            PyException::new_err(format!("Failed to convert arguments to PyList: {e:?}"))
        })?;

        // Initialize kwargs
        let kwargs = PyDict::new(py);

        // Extract kwargs: only if the last argument is a dict with _quebec_kwargs marker.
        // Plain dict positional args (without the marker) are left as-is.
        if !args.is_empty() {
            let last_index = args.len() - 1;
            let last = args.get_item(last_index)?;

            if last.is_instance_of::<pyo3::types::PyDict>() {
                let last_dict = last.cast::<pyo3::types::PyDict>()?;
                if last_dict.contains("_quebec_kwargs")?
                    || last_dict.contains("_aj_ruby2_keywords")?
                {
                    for (key, value) in last_dict {
                        let key_str: String = key.extract()?;
                        if key_str == "_quebec_kwargs"
                            || key_str == "_aj_symbol_keys"
                            || key_str == "_aj_ruby2_keywords"
                        {
                            continue;
                        }
                        kwargs.set_item(key, value)?;
                    }
                    args.del_item(last_index)?;
                }
            }
        }

        let args_tuple = PyTuple::new(py, args)?;
        Ok((args_tuple.into(), kwargs.into()))
    }

    /// Handle execution error
    fn handle_execution_error(
        &mut self,
        py: Python,
        job: &mut quebec_jobs::Model,
        error: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        // Check for JobInterrupted first (continuation checkpoint)
        let job_interrupted =
            <crate::continuation::JobInterrupted as pyo3::PyTypeInfo>::type_object(py);
        // Unlike Rails, whose `resume_job` applies `max_resumptions` and
        // `resume_options` to interruptions too, an interrupted job (shutdown,
        // isolated step) is re-enqueued at once and without a limit: it is
        // interrupted only on shutdown or after an isolated step, so it can't
        // loop on its own.
        if error.is_instance(py, &job_interrupted) {
            info!(
                "Job `{}' interrupted for continuation, will be re-enqueued",
                self.class_name
            );
            return self.handle_job_interrupted(py, job, std::time::Duration::ZERO);
        }

        if let Some(tb) = error.traceback(py) {
            if let Ok(formatted) = tb.format() {
                error!("Job execution error: {}\n{}", error, formatted.trim_end());
            } else {
                error!("Job execution error: {}", error);
            }
        } else {
            error!("Job execution error: {}", error);
        }

        // Like Rails' Continuable: an error raised after this execution
        // completed a step or moved a cursor resumes the job from its
        // checkpoint instead of going through retry_on / discard_on.
        let bound = self.handler.bind(py);

        // None (the default) means no limit, as in Rails. Anything else that
        // isn't an int allows no resumption rather than unlimited ones.
        let max_resumptions: Option<i32> = match bound.getattr("max_resumptions") {
            Ok(attr) if attr.is_none() => None,
            // bool is an int subclass in Python; True isn't a limit of 1.
            Ok(attr) => Some(
                (!attr.is_instance_of::<PyBool>())
                    .then(|| attr.extract::<i32>().ok())
                    .flatten()
                    .unwrap_or_else(|| {
                        error!(
                    "Job `{}': max_resumptions must be an int or None, got {}; not resuming",
                    self.class_name,
                    attr.repr()
                        .map_or_else(|_| "?".to_string(), |r| r.to_string())
                );
                        0
                    }),
            ),
            Err(_) => None,
        };

        let resume_errors_after_advancing: bool = bound
            .getattr("resume_errors_after_advancing")
            .ok()
            .and_then(|attr| attr.extract::<bool>().ok())
            .unwrap_or(true);

        let (advanced, current_resumptions) = self
            .continuation_info
            .as_ref()
            .map_or((false, 0), |info| (info.advanced, info.resumptions));

        if resume_errors_after_advancing && advanced {
            match max_resumptions {
                Some(max) if current_resumptions >= max => {
                    error!(
                        "Job `{}' exceeded max resumptions ({}), will not resume",
                        self.class_name, max
                    );
                    // Fall through to normal error handling
                }
                _ => {
                    info!(
                        "Job `{}' failed after advancing (resumptions: {}), will resume from checkpoint in {}s",
                        self.class_name,
                        current_resumptions,
                        RESUME_AFTER_ERROR_WAIT.as_secs()
                    );
                    return self.handle_job_interrupted(py, job, RESUME_AFTER_ERROR_WAIT);
                }
            }
        }

        // Check error handling strategies by priority

        // 1. Check if should retry
        match self.should_retry(py, &bound, error, job.arguments.as_deref())? {
            Some(RetryDecision::Retry {
                strategy,
                exception_key,
            }) => {
                return self.apply_retry_strategy(py, job, error, strategy, &exception_key);
            }
            // Attempts exhausted with a handler — run it and complete the job,
            // matching ActiveJob's `retry_on ... do |job, error|` block.
            Some(RetryDecision::Exhausted { strategy }) if strategy.handler.is_some() => {
                return self.handle_retry_exhausted(py, &strategy, error, job);
            }
            // Exhausted without a handler (or no match) — fall through to
            // discard / rescue / default failure handling.
            _ => {}
        }

        // 2. Check if should discard
        if let Some(discard_strategy) = self.should_discard(py, &bound, error)? {
            warn!("Job will be discarded");
            return self.handle_discard(py, &discard_strategy, error, job);
        }

        // 3. Check if there's rescue handling
        if let Some(rescue_strategy) = self.should_rescue(py, &bound, error)? {
            return self.apply_rescue_strategy(py, job, &rescue_strategy, error);
        }

        // 4. Default failure handling. Nothing handled the error, so the job is
        // given up: as in ActiveJob's `perform_now`, run after_discard first.
        match self.run_after_discard(py, job, error) {
            Ok(()) => self.handle_job_failure(py, job, error),
            Err(hook_error) => self.handle_handler_failure(py, job, error, &hook_error),
        }
    }

    /// Re-enqueue the job with its continuation state, `wait` from now.
    fn handle_job_interrupted(
        &mut self,
        _py: Python,
        job: &quebec_jobs::Model,
        wait: std::time::Duration,
    ) -> Result<quebec_jobs::Model> {
        // State was already captured in execute_python_task before the instance went out of scope
        let Some(cont_info) = self.continuation_info.take() else {
            warn!("JobInterrupted raised but no continuation info available");
            return Ok(job.clone());
        };

        debug!(
            "Job will be re-enqueued with continuation state: completed={:?}, current={:?}",
            cont_info.state.completed, cont_info.state.current
        );

        // Re-enqueue `wait` from now. Interruption does not count as an
        // execution: only the continuation state and the
        // resumption count change, and only once a step has made progress.
        let current = job.arguments.clone().unwrap_or_default();
        let arguments = if cont_info.has_progress() {
            ContinuationInfo {
                resumptions: cont_info.resumptions + 1,
                ..cont_info
            }
            .apply_to(&current)
        } else {
            current
        };
        let wait = chrono::Duration::from_std(wait).unwrap_or_default();
        self.retry_info = Some(RetryInfo {
            scheduled_at: chrono::Utc::now().naive_utc() + wait,
            arguments,
        });

        Ok(job.clone())
    }

    /// Apply retry strategy
    fn apply_retry_strategy(
        &mut self,
        py: Python,
        job: &mut quebec_jobs::Model,
        error: &PyErr,
        strategy: RetryStrategy,
        exception_key: &str,
    ) -> Result<quebec_jobs::Model> {
        let exception_count =
            crate::utils::get_exception_executions(job.arguments.as_deref(), exception_key);

        // ActiveJob passes `executions_for(exceptions)`, i.e. the count
        // including this failure. A custom `wait` that raises (or a delay out
        // of range) fails the job like any other raising handler.
        let scheduled_at = match strategy.next_attempt_at(py, i64::from(exception_count) + 1) {
            Ok(at) => at,
            // Count it against the matched declaration's key, not the raised
            // class, so the retry budget isn't spent twice on a later attempt.
            Err(wait_error) => return self.fail_with_error(py, job, exception_key, &wait_error),
        };
        warn!("Job will be retried (attempt #{})", exception_count + 1);
        let new_arguments =
            crate::utils::increment_executions(job.arguments.as_deref(), Some(exception_key));
        // Keep the step progress made so far: the retry resumes from it and
        // its resumption count still applies, as ActiveJob serializes the
        // continuation into `retry_job`. Replacing the bumped arguments with
        // the ones loaded at start would reset `executions`, so `retry_on`
        // would never run out of attempts.
        let new_arguments = match self.continuation_info.as_ref() {
            Some(info) if info.has_progress() => info.apply_to(&new_arguments),
            _ => new_arguments,
        };

        // Set retry information to runnable
        self.retry_info = Some(RetryInfo {
            scheduled_at,
            arguments: new_arguments,
        });

        Ok(job.clone())
    }

    /// Apply rescue strategy. As in ActiveJob's `rescue_from`, an error raised
    /// by the handler propagates and fails the job with that error.
    fn apply_rescue_strategy(
        &self,
        py: Python,
        job: &mut quebec_jobs::Model,
        strategy: &RescueStrategy,
        error: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        let job_arg = self
            .build_job_instance(py, job)
            .unwrap_or_else(|| py.None().into_bound(py));
        match strategy.handler.call1(py, (job_arg, error.value(py))) {
            Ok(_) => {
                info!("Job rescued from error");
                Ok(job.clone())
            }
            Err(rescue_error) => {
                warn!("Error in rescue handler: {}", rescue_error);
                // Rescue failed: fail the job with the handler's error
                self.handle_handler_failure(py, job, error, &rescue_error)
            }
        }
    }

    /// Handle task failure
    fn handle_job_failure(
        &self,
        py: Python,
        job: &mut quebec_jobs::Model,
        error: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        self.handle_handler_failure(py, job, error, error)
    }

    /// Fail the job with `raised` — the error that escaped an error-strategy
    /// handler or `after_discard` — while counting the job's own `error` in
    /// exception_executions, so a handler's error never spends another
    /// `retry_on` budget.
    fn handle_handler_failure(
        &self,
        py: Python,
        job: &mut quebec_jobs::Model,
        error: &PyErr,
        raised: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        let error_type = error
            .get_type(py)
            .qualname()
            .map_or_else(|_| "Unknown".to_string(), |q| q.to_string());
        self.fail_with_error(py, job, &format!("[{error_type}]"), raised)
    }

    /// Count the failure under `exception_key` and fail the job with `raised`
    /// (its class, message and traceback become the failed execution's error).
    fn fail_with_error(
        &self,
        py: Python,
        job: &mut quebec_jobs::Model,
        exception_key: &str,
        raised: &PyErr,
    ) -> Result<quebec_jobs::Model> {
        job.arguments = Some(crate::utils::increment_executions(
            job.arguments.as_deref(),
            Some(exception_key),
        ));
        let error_payload = self.create_error_payload(py, raised);
        Err(QuebecError::generic(error_payload))
    }
}

#[pymethods]
impl Runnable {
    #[getter]
    fn get_handler(&self) -> Py<PyAny> {
        self.handler.clone()
    }

    fn perform(&mut self, job: &mut quebec_jobs::Model) -> Result<quebec_jobs::Model> {
        // Direct Python invocation doesn't have cancellation context
        self.invoke(job, None)
    }

    fn __repr__(&self) -> String {
        format!(
            "Runnable(class_name={}, queue_as={}, priority={})",
            self.class_name, self.queue_as, self.priority
        )
    }
}

#[pyclass(name = "Metric", subclass, from_py_object)]
#[derive(Debug, Clone)]
pub struct Metric {
    id: i64,
    success: bool,
    duration: tokio::time::Duration,
    delay: tokio::time::Duration,
    /// Minor page faults taken by the job's native thread during perform().
    minor_faults: Option<u64>,
    /// Major page faults taken by the job's native thread during perform().
    major_faults: Option<u64>,
    /// Process-wide RSS samples around the job window.
    process_rss_start_bytes: Option<u64>,
    process_rss_peak_bytes: Option<u64>,
    process_rss_end_bytes: Option<u64>,
    process_rss_peak_delta_bytes: Option<u64>,
    /// True when this supervised worker could run only this job in the window.
    process_rss_single_job: bool,
}

#[pymethods]
impl Metric {
    #[getter]
    fn get_duration(&self) -> tokio::time::Duration {
        self.duration
    }

    #[getter]
    fn get_delay(&self) -> tokio::time::Duration {
        self.delay
    }

    /// Minor page faults taken by the native job thread.
    #[getter]
    fn get_minor_faults(&self) -> Option<u64> {
        self.minor_faults
    }

    /// Major page faults taken by the native job thread.
    #[getter]
    fn get_major_faults(&self) -> Option<u64> {
        self.major_faults
    }

    /// Process RSS at the start of the job window.
    #[getter]
    fn get_process_rss_start_bytes(&self) -> Option<u64> {
        self.process_rss_start_bytes
    }

    /// Highest sampled process RSS during the job window.
    #[getter]
    fn get_process_rss_peak_bytes(&self) -> Option<u64> {
        self.process_rss_peak_bytes
    }

    /// Process RSS at the end of the job window.
    #[getter]
    fn get_process_rss_end_bytes(&self) -> Option<u64> {
        self.process_rss_end_bytes
    }

    /// Sampled process RSS peak minus the job-start process RSS.
    #[getter]
    fn get_process_rss_peak_delta_bytes(&self) -> Option<u64> {
        self.process_rss_peak_delta_bytes
    }

    /// Whether the process RSS window is attributable to this job.
    #[getter]
    fn get_process_rss_single_job(&self) -> bool {
        self.process_rss_single_job
    }

    fn __repr__(&self) -> String {
        format!(
            "Metric(id={}, success={}, duration={:?}, delay={:?}, minor_faults={:?}, major_faults={:?}, process_rss_start_bytes={:?}, process_rss_peak_bytes={:?}, process_rss_end_bytes={:?}, process_rss_peak_delta_bytes={:?}, process_rss_single_job={})",
            self.id,
            self.success,
            self.duration,
            self.delay,
            self.minor_faults,
            self.major_faults,
            self.process_rss_start_bytes,
            self.process_rss_peak_bytes,
            self.process_rss_end_bytes,
            self.process_rss_peak_delta_bytes,
            self.process_rss_single_job,
        )
    }
}

/// RAII flag set for the duration of a worker claim transaction so
/// `should_drain_exit` (quiet_then_exit self-exit) cannot observe an empty idle
/// snapshot while a batch that passed the quiet gate is still being claimed and
/// dispatched. Set on construction, cleared on drop.
struct ClaimInProgressGuard<'a>(&'a std::sync::atomic::AtomicBool);

impl<'a> ClaimInProgressGuard<'a> {
    fn new(flag: &'a std::sync::atomic::AtomicBool) -> Self {
        flag.store(true, std::sync::atomic::Ordering::SeqCst);
        Self(flag)
    }
}

impl Drop for ClaimInProgressGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

#[pyclass(name = "Execution", subclass)]
#[derive(Debug)]
pub struct Execution {
    ctx: Arc<AppContext>,
    timer: Instant,
    tid: String,
    pub(crate) claimed: quebec_claimed_executions::Model,
    job: quebec_jobs::Model,
    runnable: Runnable,
    metric: Option<Metric>,
    retry_info: Option<RetryInfo>,
    /// Wall-clock timestamp when the worker thread picked up this execution.
    /// Used to compute queue delay (start - max(scheduled_at, created_at)).
    pub(crate) started_at: Option<chrono::NaiveDateTime>,
    /// Direct reference to idle notifier - avoids RwLock access in async context
    idle_notify: Option<Arc<tokio::sync::Notify>>,
    /// Page-fault counters of the job thread when perform() started (Linux only).
    faults_at_start: Option<crate::job_metrics::ThreadFaults>,
    /// Process RSS sampling window covering perform().
    rss_window: Option<crate::job_metrics::ProcessRssWindow>,
}

impl Drop for Execution {
    fn drop(&mut self) {
        // Backstop for the claim ledger, by state. `release_all_claimed_executions`
        // is ledger-authoritative: it requeues only `Dispatched` rows.
        //   * `InFlight` — pick_job marked it in-flight but the Execution is being
        //     dropped without `after_executed` (e.g. it failed to enqueue to the
        //     Python work queue). Whether perform() ran is ambiguous, so REMOVE
        //     the entry: this unblocks the shutdown drain (which waits on InFlight)
        //     and leaves the claimed row for the orphan-sweep rather than risking a
        //     double-run by requeuing it.
        //   * `Dispatched` — the Execution was pulled from the dispatch channel but
        //     dropped BEFORE pick_job marked it InFlight (the pre-perform shutdown
        //     race). The job never ran, so LEAVE the entry: graceful release then
        //     requeues it, honouring the "claimed-but-not-started → released"
        //     guarantee. (A Dispatched entry is only dropped here during shutdown;
        //     in normal operation pick_job transitions it to InFlight.)
        //   * `CleanupPending` — already executed; preserve so requeue stays blocked.
        let mut ledger = self
            .ctx
            .claim_ledger
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if matches!(
            ledger.get(&self.claimed.id),
            Some(crate::context::ClaimState::InFlight)
        ) {
            ledger.remove(&self.claimed.id);
        }
        drop(ledger);

        // Exclusive backstop: if this Execution owns the exclusive seat and is
        // being dropped without after_executed having cleared it (e.g.
        // dispatch-channel enqueue failure before perform(), or pick_job
        // returning Err from the exclusive wait on shutdown), release
        // ownership so the next claim cycle can resume. CAS-gated by
        // claimed_id: only the actual owner can clear, so a late drop of a
        // previous-exclusive's Execution after a NEW exclusive has taken the
        // seat will fail the CAS and leave the new owner intact.
        if self.runnable.exclusive {
            self.ctx.clear_exclusive_owner_if(self.claimed.id);
        }
    }
}

impl Execution {
    pub fn new(
        ctx: Arc<AppContext>,
        claimed: quebec_claimed_executions::Model,
        job: quebec_jobs::Model,
        runnable: Runnable,
    ) -> Self {
        // Get current thread's ThreadId
        let thread_id = std::thread::current().id();

        // Convert ThreadId to string
        let thread_id_str = format!("{thread_id:?}");

        // Extract numeric part (fallback to 0 if parsing fails)
        let thread_id_num: u64 = thread_id_str
            .trim_start_matches("ThreadId(")
            .trim_end_matches(")")
            .parse()
            .unwrap_or(0);
        Self {
            ctx,
            timer: Instant::now(),
            tid: format!("{thread_id_num}"),
            claimed,
            job,
            runnable,
            metric: None,
            retry_info: None,
            started_at: None,
            idle_notify: None,
            faults_at_start: None,
            rss_window: None,
        }
    }

    /// Create execution with idle notifier for on_idle wake-up
    pub fn with_idle_notify(
        ctx: Arc<AppContext>,
        claimed: quebec_claimed_executions::Model,
        job: quebec_jobs::Model,
        runnable: Runnable,
        idle_notify: Arc<tokio::sync::Notify>,
    ) -> Self {
        let mut exec = Self::new(ctx, claimed, job, runnable);
        exec.idle_notify = Some(idle_notify);
        exec
    }

    async fn invoke(&mut self) -> Result<quebec_jobs::Model> {
        // Mark this claimed_execution as in-flight for the whole perform()
        // window. `release_all_claimed_executions` (graceful shutdown) skips
        // ids still in this state so a job actively inside perform() is never
        // handed back to a neighbour worker. Clearing model:
        //   * normal path: `after_executed` clears the entry — removes it on
        //     cleanup success, marks it `CleanupPending` on cleanup failure;
        //   * `Execution::Drop` is the backstop when a picked Execution is
        //     dropped before finishing `after_executed`;
        //   * `InFlightGuard::Drop` marks the entry `CleanupPending` when this
        //     frame unwinds on a panic (it does nothing on a normal drop), so a
        //     possibly-executed InFlight job is skipped by graceful shutdown's
        //     release (never requeued) rather than leaking, even if the owning
        //     `Execution` is kept alive by the Python runner and never dropped.
        let Some(_in_flight) =
            crate::context::InFlightGuard::begin(self.ctx.claim_ledger.clone(), self.claimed.id)
        else {
            warn!(
                claimed_id = self.claimed.id,
                job_id = self.job.id,
                "Not performing: the claim was handed back or already ran"
            );
            return Err(QuebecError::runtime(format!(
                "claimed execution {} is no longer held by this worker",
                self.claimed.id
            )));
        };

        let supervised = self
            .ctx
            .supervisor_pid
            .load(std::sync::atomic::Ordering::Relaxed)
            != 0;
        let rss_single_job =
            supervised && (self.ctx.worker_threads == 1 || self.runnable.exclusive);
        let now = chrono::Utc::now().naive_utc();
        self.started_at = Some(now);
        let target = self.job.scheduled_at.unwrap_or(self.job.created_at);
        let delay_ms = (now - target).to_std().unwrap_or_default().as_secs_f64() * 1000.0;
        let mut job = self.job.clone();
        let jid = job.active_job_id.clone().unwrap_or_default();
        let span = tracing::info_span!(
            "runner",
            queue = job.queue_name,
            jid = jid,
            tid = tracing::field::Empty,
            pid = tracing::field::Empty,
        );
        if supervised {
            span.record("pid", std::process::id());
        } else {
            span.record("tid", self.tid.clone());
        }
        // Get cancellation token from context for continuation support
        let cancellation_token = Some(self.ctx.graceful_shutdown.clone());
        let result = async {
            let class_name = &self.runnable.class_name;
            if job.priority == 0 {
                info!(
                    event = "job.started",
                    id = job.id,
                    class_name = %class_name,
                    delay_ms,
                    "Job `{class_name}' started"
                );
            } else {
                info!(
                    event = "job.started",
                    id = job.id,
                    class_name = %class_name,
                    priority = job.priority,
                    delay_ms,
                    "Job `{class_name}' started"
                );
            }
            // USDT probe (Linux, SystemTap SDT): a nop unless a tracer attaches.
            // Strings are (ptr, len) pairs — read with `str(argN, argN+1)`.
            usdt!(
                quebec,
                job_start,
                jid.as_ptr(),
                jid.len(),
                class_name.as_ptr(),
                class_name.len(),
                job.queue_name.as_ptr(),
                job.queue_name.len()
            );
            self.rss_window = self.ctx.job_metrics.rss_sampler().begin(rss_single_job);
            // `perform()` runs synchronously on this native thread, so the end
            // sample in `after_executed` reads the same thread counters. Start
            // after RSS setup so sampler bookkeeping is not charged to the job.
            self.faults_at_start = crate::job_metrics::thread_faults();
            self.timer = Instant::now();
            let invoke_result = self.runnable.invoke(&mut job, cancellation_token);
            // Move retry information from runnable to execution
            if let Some(retry_info) = self.runnable.retry_info.take() {
                self.retry_info = Some(retry_info);
            }
            invoke_result
        }
        .instrument(span.clone())
        .await;

        // Sync updated arguments (e.g. incremented executions) back to self.job
        // so after_executed can persist them to the database
        self.job.arguments = job.arguments.clone();
        let ret = self.after_executed(result).instrument(span).await;

        // Always propagate after_executed errors (e.g. DB transaction failure)
        // to avoid silently leaving claimed_executions records leaked
        ret
    }

    /// Schedule a retry job with the given parameters
    async fn schedule_retry_job<C: ConnectionTrait>(
        txn: &C,
        ctx: &AppContext,
        job: &quebec_jobs::Model,
        scheduled_at: chrono::NaiveDateTime,
        arguments: &str,
    ) -> std::result::Result<(), DbErr> {
        let table_config = &ctx.table_config;
        // The retry is a new job: the slot record belongs to this attempt,
        // and the retry records its own when it acquires one (in Solid Queue
        // the retry is re-serialized by Active Job and carries no record).
        let arguments = crate::concurrency_lock::without_lock(arguments);
        let arguments = arguments.as_str();

        let new_job_id = query_builder::jobs::insert(
            txn,
            table_config,
            &job.queue_name,
            &job.class_name,
            Some(arguments),
            job.priority,
            job.active_job_id.as_deref(),
            Some(scheduled_at),
            job.concurrency_key.as_deref(),
            job.batch_id,
        )
        .await?;

        // A retry or a resumption is a new attempt of the same logical job: it
        // keeps the batch open with its own tracking row but does not bump
        // `total_jobs`. A resumption does not count as an execution, so its
        // `executions` can still be 0; treat it as a later attempt anyway.
        // Inserted before the previous attempt's row is released in the same
        // transaction, so the batch cannot finish in between. The batch is only
        // ever already finished if the sweep removed our row underneath us;
        // then the retry runs untracked.
        if let Some(batch_id) = job.batch_id {
            let executions = std::cmp::max(crate::utils::get_executions(Some(arguments)), 1);
            let active_job_id = job.active_job_id.as_deref().unwrap_or_default();
            match crate::batch::track_jobs(
                txn,
                ctx,
                batch_id,
                &[(new_job_id, executions, active_job_id)],
            )
            .await
            {
                Ok(()) => {}
                Err(e) if crate::batch::already_finished_id(&e).is_some() => {
                    warn!(
                        batch_id,
                        job_id = new_job_id,
                        "batch already finished; retry runs outside the batch"
                    );
                }
                Err(e) => return Err(e),
            }
        }

        query_builder::scheduled_executions::insert(
            txn,
            table_config,
            new_job_id,
            &job.queue_name,
            job.priority,
            scheduled_at,
        )
        .await?;

        info!("Retry job {} scheduled for {}", new_job_id, scheduled_at);
        Ok(())
    }

    async fn after_executed(
        &mut self,
        result: Result<quebec_jobs::Model>,
    ) -> Result<quebec_jobs::Model> {
        let class_name = self.runnable.class_name.clone();

        let claimed = self.claimed.clone();
        let job_id = self.claimed.job_id;
        let job = self.job.clone();

        let elapsed = self.timer.elapsed();
        let duration_ms = elapsed.as_secs_f64() * 1000.0;
        let delay = self
            .started_at
            .map(|started| {
                let target = self.job.scheduled_at.unwrap_or(self.job.created_at);
                (started - target).to_std().unwrap_or_default()
            })
            .unwrap_or_default();
        let delay_ms = delay.as_secs_f64() * 1000.0;
        let faults = self
            .faults_at_start
            .take()
            .and_then(|start| crate::job_metrics::thread_faults().map(|end| end.since(start)));
        let minor_faults = faults.map(|f| f.minflt);
        let major_faults = faults.map(|f| f.majflt);
        let rss = self
            .rss_window
            .take()
            .and_then(|window| self.ctx.job_metrics.rss_sampler().finish(window));
        let process_rss_start_bytes = rss.map(|sample| sample.start_bytes);
        let process_rss_peak_bytes = rss.map(|sample| sample.peak_bytes);
        let process_rss_end_bytes = rss.map(|sample| sample.end_bytes);
        let process_rss_peak_delta_bytes = rss.map(|sample| sample.peak_delta_bytes());
        let process_rss_single_job = rss.is_some_and(|sample| sample.single_job);
        let process_rss_start_kb = process_rss_start_bytes.map(|bytes| bytes / 1024);
        let process_rss_peak_kb = process_rss_peak_bytes.map(|bytes| bytes / 1024);
        let process_rss_end_kb = process_rss_end_bytes.map(|bytes| bytes / 1024);
        let process_rss_peak_delta_kb = process_rss_peak_delta_bytes.map(|bytes| bytes / 1024);
        let attributed_rss_peak_delta_kb = if process_rss_single_job {
            process_rss_peak_delta_kb
        } else {
            None
        };
        async {
            if result.is_ok() {
                info!(
                    event = "job.completed",
                    status = "executed",
                    id = job_id,
                    class_name = %self.runnable.class_name,
                    duration_ms,
                    delay_ms,
                    minor_faults,
                    major_faults,
                    process_rss_start_kb,
                    process_rss_peak_kb,
                    process_rss_end_kb,
                    process_rss_peak_delta_kb,
                    process_rss_single_job,
                    "Job `{}' executed in: {}",
                    self.runnable.class_name,
                    hl(format_args!("{elapsed:?}")),
                );
            } else {
                error!(
                    event = "job.completed",
                    status = "failed",
                    id = job_id,
                    class_name = %self.runnable.class_name,
                    duration_ms,
                    delay_ms,
                    minor_faults,
                    major_faults,
                    process_rss_start_kb,
                    process_rss_peak_kb,
                    process_rss_end_kb,
                    process_rss_peak_delta_kb,
                    process_rss_single_job,
                    "Job `{}' failed in: {:?}",
                    self.runnable.class_name, elapsed
                );
            }

            let metric = Metric {
                id: job_id,
                success: result.is_ok(),
                duration: elapsed,
                delay,
                minor_faults,
                major_faults,
                process_rss_start_bytes,
                process_rss_peak_bytes,
                process_rss_end_bytes,
                process_rss_peak_delta_bytes,
                process_rss_single_job,
            };
            self.metric = Some(metric);
        }
        .await;

        let jid = job.active_job_id.as_deref().unwrap_or_default();
        // USDT probe: RSS delta is -1 unless the process was dedicated to this
        // job, so consumers cannot accidentally aggregate shared-process data
        // as if it were per-job memory.
        usdt!(
            quebec,
            job_end,
            jid.as_ptr(),
            jid.len(),
            class_name.as_ptr(),
            class_name.len(),
            result.is_ok() as u8,
            elapsed.as_nanos() as u64,
            minor_faults.map_or(-1, |v| v as i64),
            if process_rss_single_job {
                process_rss_peak_delta_bytes.map_or(-1, |v| v as i64)
            } else {
                -1
            }
        );
        self.ctx
            .job_metrics
            .aggregator()
            .observe(&crate::job_metrics::JobObservation {
                class: &class_name,
                jid,
                ok: result.is_ok(),
                duration_ms,
                minor_faults,
                rss_peak_delta_kb: attributed_rss_peak_delta_kb,
            });
        let recorder = self.ctx.job_metrics.recorder();
        if recorder.is_active() {
            recorder.record(crate::job_metrics::JobRecord {
                ts_ms: chrono::Utc::now().timestamp_millis(),
                pid: std::process::id(),
                tid: crate::job_metrics::native_tid(),
                jid: job.active_job_id.clone().unwrap_or_default(),
                class: class_name.clone(),
                queue: job.queue_name.clone(),
                status: if result.is_ok() { "executed" } else { "failed" },
                duration_ms: (duration_ms * 1000.0).round() / 1000.0,
                delay_ms: (delay_ms * 1000.0).round() / 1000.0,
                minor_faults,
                major_faults,
                process_rss_start_kb,
                process_rss_peak_kb,
                process_rss_end_kb,
                process_rss_peak_delta_kb,
                process_rss_single_job,
                active_jobs: self.ctx.ledger_active_count(),
            });
        }

        let mut db = self.ctx.get_db().await?;
        let failed = result.is_err();
        let err = result.as_ref().err().map(|e| e.to_string());

        // Check if retry is needed (determined by execution.retry_info)
        let retry_job_data = self
            .retry_info
            .as_ref()
            .map(|info| (info.scheduled_at, info.arguments.clone()));

        // Solid Queue's `finished!`: keep the finished job, or delete it.
        let preserve_finished_jobs = self.ctx.preserve_finished_jobs;
        // EXPERIMENTAL queue-level concurrency: release is delegated to
        // `Worker::release_queue_slot` which looks up the limit from `ctx`
        // at call time.
        let queue_name = job.queue_name.clone();
        let table_config_orig = self.ctx.table_config.clone();
        let ctx = self.ctx.clone();

        let claimed_id = claimed.id;
        let max_retries = 3u32;
        let mut transaction_result: std::result::Result<
            (bool, Option<i64>),
            TransactionError<DbErr>,
        > = Err(TransactionError::Transaction(DbErr::Custom(
            "not attempted".into(),
        )));
        // Whether this call's own transaction committed the claim's removal,
        // and so owns giving back the job's concurrency slot.
        let mut finalized_here = false;

        for attempt in 0..=max_retries {
            if attempt > 0 {
                let backoff = std::time::Duration::from_millis(200 * (attempt as u64));
                warn!(
                    "Retrying after_executed transaction for job {} (attempt {}/{})",
                    job_id, attempt, max_retries
                );
                tokio::time::sleep(backoff).await;
                // Re-acquire connection from pool for retry
                db = match self.ctx.get_db().await {
                    Ok(db) => db,
                    Err(e) => {
                        warn!("Failed to re-acquire connection: {}", e);
                        continue;
                    }
                };

                // Lost-ack guard (mirrors Solid Queue's "the claimed row is the
                // source of truth"): the cleanup closure is atomic, so a prior
                // attempt either committed everything — mark_finished/failed,
                // retry schedule AND the claimed-row delete — or rolled back
                // entirely. If the claimed row is already gone, either the
                // previous attempt committed and we merely lost the commit ack,
                // or a recovery path finalized the claim; re-running the
                // closure would double every side effect (second
                // failed_executions row, second retry job). Treat the missing
                // row as success instead, but leave the concurrency slot alone:
                // we can't tell which of the two finalized it, and a recovery
                // path gives the slot back itself. Worst case the slot is held
                // until its semaphore expires.
                match query_builder::claimed_executions::find_by_id(
                    db.as_ref(),
                    &table_config_orig,
                    claimed_id,
                )
                .await
                {
                    Ok(None) => {
                        // The cleanup transaction committed, but its COMMIT
                        // acknowledgement was lost. Its post-commit batch
                        // check may not have run; retry that idempotent check.
                        transaction_result = Ok((failed, job.batch_id));
                        break;
                    }
                    Ok(Some(_)) => {} // still present: safe to re-run the closure
                    Err(e) => {
                        warn!(
                            "Could not verify claimed_execution {} before retry {}: {:?}; re-running cleanup transaction",
                            claimed_id, attempt, e
                        );
                    }
                }
            }

            // The common case — a successful, kept job outside any batch,
            // retry or queue limit — finishes in one autocommitted statement
            // on PostgreSQL instead of BEGIN/UPDATE/DELETE/COMMIT.
            if !failed
                && retry_job_data.is_none()
                && job.batch_id.is_none()
                && preserve_finished_jobs
                && !ctx.experimental_queue_concurrency.contains_key(&queue_name)
                && db.get_database_backend() == sea_orm::DbBackend::Postgres
            {
                transaction_result = match query_builder::claimed_executions::finish_job_postgres(
                    db.as_ref(),
                    &table_config_orig,
                    claimed_id,
                )
                .await
                {
                    Ok(true) => Ok((false, None)),
                    // Same as the transactional path's delete of 0 rows: the
                    // claim is gone, nothing was written.
                    Ok(false) => Err(TransactionError::Transaction(DbErr::Custom(
                        "Claimed job not found".into(),
                    ))),
                    Err(e) => Err(TransactionError::Transaction(e)),
                };
                if transaction_result.is_ok() {
                    finalized_here = true;
                    break;
                }
                continue;
            }

            let retry_job_data = retry_job_data.clone();
            let table_config = table_config_orig.clone();
            let job = job.clone();
            let err = err.clone();
            let ctx = ctx.clone();
            let claimed = claimed.clone();
            let queue_name = queue_name.clone();

            transaction_result = db
                .transaction::<_, (bool, Option<i64>), DbErr>(|txn| {
                    let queue_name = queue_name.clone();
                    Box::pin(async move {
                        if let Some((scheduled_at, ref arguments)) = retry_job_data {
                            Self::schedule_retry_job(txn, &ctx, &job, scheduled_at, arguments)
                                .await?;
                        }

                        if failed {
                            // Persist updated arguments (executions/exception_executions counters)
                            if let Some(ref args) = job.arguments {
                                query_builder::jobs::update_arguments(
                                    txn,
                                    &table_config,
                                    job_id,
                                    args,
                                )
                                .await?;
                            }
                            // Write to failed_executions table
                            // Note: Like Solid Queue, failed jobs do NOT get finished_at set
                            query_builder::failed_executions::insert(
                                txn,
                                &table_config,
                                job_id,
                                err.map(|e| e.to_string()).as_deref(),
                            )
                            .await?;
                        } else if preserve_finished_jobs {
                            // Only mark as finished for successful jobs (like Solid Queue)
                            query_builder::jobs::mark_finished(txn, &table_config, job_id).await?;
                        }

                        // Either outcome is terminal for this attempt: drop its
                        // batch tracking row. The completion check runs after
                        // commit (see below), never inside this transaction.
                        let released_batch = if job.batch_id.is_some() {
                            crate::batch::release_job(&ctx, txn, job_id).await?
                        } else {
                            None
                        };

                        // Directly delete record from claimed_executions table
                        let delete_result = query_builder::claimed_executions::delete_by_id(
                            txn,
                            &table_config,
                            claimed.id,
                        )
                        .await?;

                        if delete_result == 0 {
                            return Err(DbErr::Custom("Claimed job not found".into()));
                        }

                        // Solid Queue's `finished!` without preserve_finished_jobs:
                        // the job is deleted outright. After the claimed row,
                        // whose delete above is the ownership gate.
                        if !failed && !preserve_finished_jobs {
                            query_builder::jobs::delete_by_id(txn, &table_config, job_id).await?;
                        }

                        // The concurrency slot is given back after this commits
                        // (see below), not here.

                        // EXPERIMENTAL: release queue-level semaphore
                        // acquired at claim time. No release_next_blocked
                        // counterpart because queue-throttled jobs stay in
                        // ready, not blocked — the next worker poll picks
                        // them up.
                        Worker::release_queue_slot(&ctx, txn, &table_config, &queue_name).await?;

                        Ok((failed, released_batch))
                    })
                })
                .await;

            if transaction_result.is_ok() {
                finalized_here = true;
                break;
            }
        }

        // Give the job's concurrency slot back and unblock the next job only
        // now, outside the transaction that recorded its outcome, as Solid
        // Queue's `ClaimedExecution#finalize` does: a failure here (a deadlock
        // on the semaphore row, say) can't roll back a job that already
        // finished, nor send it down the emergency path as failed. Should it
        // fail, the slot comes back when its semaphore expires.
        if finalized_here {
            Worker::unblock_after_commit(&self.ctx, db.as_ref(), &job).await;
        }

        // The attempt's outcome is committed; now see whether it was the
        // batch's last outstanding attempt. Errors are logged only: the
        // job is done either way and the dispatcher sweep repairs misses.
        if let Ok((_, Some(batch_id))) = transaction_result {
            crate::core::finish_released_batches(&self.ctx, db.as_ref(), [batch_id]).await;
        }

        // Cleanup succeeded: the transaction committed and the claimed row was
        // deleted, so the ledger entry is no longer needed. Removal lives here
        // (not in InFlightGuard::drop) so it tracks the real DB outcome.
        if transaction_result.is_ok() {
            self.ctx.ledger_remove(self.claimed.id);
            // Clear exclusive ownership for this row so the dispatcher can
            // resume claiming. CAS gate: only the row that actually owns
            // the seat can clear it, so a stale Execution drop arriving
            // late cannot wipe a newer exclusive's ownership.
            if self.runnable.exclusive {
                self.ctx.clear_exclusive_owner_if(self.claimed.id);
            }
        }

        // Emergency cleanup: if the transaction failed after all retries, mark the job
        // as failed and release the concurrency semaphore to prevent permanent deadlock.
        if transaction_result.is_err() {
            error!(
                "All {} retries exhausted for job {} cleanup, performing emergency release of claimed_execution {}",
                max_retries, job_id, claimed_id
            );
            if let Ok(cleanup_db) = self.ctx.get_db().await.inspect_err(|e| {
                error!(
                    "Failed to get DB for emergency cleanup of job {}: {}",
                    job_id, e
                );
            }) {
                // Try fail_claimed first (marks failed + deletes claimed, then
                // releases the semaphore)
                let fail_result = Worker::fail_claimed(
                    &self.ctx,
                    cleanup_db.as_ref(),
                    job_id,
                    claimed_id,
                    "Emergency cleanup: after_executed transaction failed after all retries",
                )
                .await;
                if let Ok((_, released)) = fail_result {
                    crate::core::finish_released_batches(&self.ctx, cleanup_db.as_ref(), released)
                        .await;
                }
                if let Err(e) = fail_result {
                    // Do NOT fall back to deleting `claimed_executions` alone:
                    // doing so would drop the job's only recovery anchor,
                    // leaving an unfinished job with no execution rows (and
                    // any `batch_executions` row permanently stalled). Keep
                    // the claimed row so either the worker's maintenance
                    // retry or the DB orphan-sweep can record the failure and
                    // release batch/queue state once the database recovers.
                    error!(
                        "Emergency fail_claimed also failed for job {} (claimed_execution {}): {:?}; preserving claimed row for retry/orphan-sweep",
                        job_id, claimed_id, e
                    );
                    self.ctx.record_cleanup_retry(job_id, claimed_id);
                }

                // The job already executed. Decide CleanupPending vs ledger_remove
                // on whether the claimed row STILL EXISTS.
                self.resolve_emergency_cleanup_ledger(
                    cleanup_db.as_ref(),
                    &table_config_orig,
                    job_id,
                    claimed_id,
                )
                .await;
            } else {
                // Could not even get a DB handle: the claimed row is still present
                // and the job already ran. Mark CleanupPending to block requeue
                // and queue a maintenance retry once the DB comes back.
                self.ctx.record_cleanup_retry(job_id, claimed_id);
                self.ctx
                    .ledger_set(self.claimed.id, crate::context::ClaimState::CleanupPending);
            }

            // Release exclusive ownership here as well: perform() already ran
            // (only the post-perform DB cleanup failed), so the worker must
            // be allowed to resume claiming. Leaving ownership stuck would
            // block every subsequent claim cycle on this worker for no
            // benefit. CAS-gated by claimed_id for the same stale-Execution
            // safety reason as the success path above.
            if self.runnable.exclusive {
                self.ctx.clear_exclusive_owner_if(self.claimed.id);
            }
        }

        // Log the result
        let transaction_result = transaction_result
            .map(|(failed, _)| {
                let duration = self.timer.elapsed();
                if failed {
                    error!("Job `{}' processed in: {:?}", class_name, duration);
                } else {
                    debug!("Job `{}' processed in: {:?}", class_name, duration);
                }
            })
            .map_err(|e| {
                let duration = self.timer.elapsed();
                error!("Job processing failed in {:?}: {:?}", duration, e);
                e
            });

        // Notify main loop that this thread is now idle and ready for new jobs
        // Uses direct Arc<Notify> reference to avoid RwLock access in async context
        if let Some(ref notify) = self.idle_notify {
            trace!("Execution: notifying idle");
            notify.notify_one();
        }

        // Return success after processing, even if the job failed
        // Job failures are recorded in failed_executions, not propagated as errors
        // Only return error if the database transaction failed
        match transaction_result {
            Ok(_) => Ok(self.job.clone()),
            Err(e) => Err(QuebecError::Transaction(format!(
                "Database error during job processing: {e}"
            ))),
        }
    }

    /// Resolve the worker-local ledger after the emergency-cleanup tail of
    /// `after_executed`. The job has already executed and the emergency
    /// `fail_claimed` was already attempted; if it failed, the claim is queued
    /// for the maintenance retry. Three outcomes from re-checking whether the
    /// claimed row still exists:
    ///
    /// * `Ok(Some)` — row confirmed present: mark `CleanupPending` so the
    ///   shutdown release does NOT requeue an already-executed job; the
    ///   maintenance retry or the DB orphan-sweep reclaims the lingering row.
    /// * `Ok(None)` — row confirmed gone: clear the ledger entry.
    /// * `Err` — verification could not be performed: do NOT mark
    ///   `CleanupPending`. The row is still there, but the maintenance retry
    ///   reclaims it without reading the ledger, and so does the orphan-sweep
    ///   once this process is gone; shutdown release only requeues rows the
    ///   ledger marks `Dispatched`, so it is not run twice. Marking
    ///   `CleanupPending` on an unverifiable result would risk a permanent
    ///   zombie ledger entry that nothing can ever clear, so remove it.
    async fn resolve_emergency_cleanup_ledger<C>(
        &self,
        db: &C,
        table_config: &crate::context::TableConfig,
        job_id: i64,
        claimed_id: i64,
    ) where
        C: sea_orm::ConnectionTrait,
    {
        match query_builder::claimed_executions::find_by_id(db, table_config, claimed_id).await {
            Ok(Some(_)) => {
                self.ctx
                    .ledger_set(self.claimed.id, crate::context::ClaimState::CleanupPending);
            }
            Ok(None) => {
                self.ctx.ledger_remove(self.claimed.id);
            }
            Err(e) => {
                warn!(
                    "Could not verify claimed_execution {} after emergency cleanup of job {}: {:?}; removing ledger entry and deferring to orphan-sweep",
                    claimed_id, job_id, e
                );
                self.ctx.ledger_remove(self.claimed.id);
            }
        }
    }
}

#[pymethods]
impl Execution {
    #[getter]
    fn get_id(&self) -> i64 {
        self.job.id
    }

    #[getter]
    fn get_job(&self) -> quebec_jobs::Model {
        self.job.clone()
    }

    #[getter]
    fn get_jid(&self) -> String {
        self.job.active_job_id.clone().unwrap_or_default()
    }

    #[getter]
    fn get_queue(&self) -> String {
        self.job.queue_name.clone()
    }

    #[getter]
    fn get_class_name(&self) -> String {
        self.job.class_name.clone()
    }

    #[getter]
    fn get_module_path(&self) -> String {
        self.runnable.module_path.clone()
    }

    #[getter]
    fn get_tid(&self) -> String {
        self.tid.clone()
    }

    #[getter]
    fn get_metric(&self) -> Option<Metric> {
        self.metric.clone()
    }

    #[setter]
    fn set_tid(&mut self, tid: String) {
        self.tid = tid;
    }

    #[getter]
    fn get_runnable(&self) -> Runnable {
        Python::attach(|py| self.runnable.clone_with_gil(py))
    }

    fn perform(&mut self, py: Python<'_>) -> PyResult<()> {
        // Reuse the shared runtime handle when blocking on async work
        let handle = self.ctx.get_runtime_handle().ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                "Tokio runtime handle not initialized",
            )
        })?;

        // CRITICAL: Release GIL during block_on to avoid deadlock!
        // The async code calls notify_idle() which wakes the main loop,
        // and the main loop needs GIL for Python::attach() calls.
        let ret = py.detach(|| handle.block_on(async { self.invoke().await }));

        if let Err(e) = ret {
            return Err(e.into());
        }

        Ok(())
    }

    /// Test-only hook for `after_executed`'s emergency-cleanup verification tail.
    /// Drives `resolve_emergency_cleanup_ledger` directly so a regression test
    /// can pin all three decision arms (row present → CleanupPending, row gone →
    /// remove, verification error → remove), including the `Err` arm that is
    /// otherwise unreachable from Python without the full triple-failure path.
    fn _resolve_emergency_cleanup_ledger(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.ctx.get_runtime_handle().ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(
                "Tokio runtime handle not initialized",
            )
        })?;
        let table_config = self.ctx.table_config.clone();
        let job_id = self.claimed.job_id;
        let claimed_id = self.claimed.id;
        py.detach(|| {
            handle.block_on(async {
                let db = self.ctx.get_db().await.map_err(|e| {
                    PyErr::new::<pyo3::exceptions::PyRuntimeError, _>(format!(
                        "Failed to get DB: {e}"
                    ))
                })?;
                self.resolve_emergency_cleanup_ledger(
                    db.as_ref(),
                    &table_config,
                    job_id,
                    claimed_id,
                )
                .await;
                Ok(())
            })
        })
    }

    fn post(&mut self, py: Python, exc: &Bound<'_, PyAny>, traceback: &str) {
        // `post(None, ...)` reports success. Any exception, including a
        // `BaseException` such as `SystemExit`, failed the job.
        let result = if exc.is_none() {
            Ok(self.job.clone())
        } else {
            let Some(e) = exc.cast::<PyBaseException>().ok() else {
                error!("Execution.post expects None or an exception, got {}", exc);
                return;
            };

            let exception_class = e
                .get_type()
                .str()
                .map_or_else(|_| "Unknown".to_string(), |s| s.to_string());

            error!("error: {:?}", e);
            error!("error_type: {}", exception_class);
            error!("error_description: {}", e);

            let backtrace: Vec<_> = traceback.lines().map(String::from).collect();
            let error_payload = serde_json::json!({
                "exception_class": exception_class,
                "message": e.to_string(),
                "backtrace": backtrace,
            });

            Err(QuebecError::generic(
                serde_json::to_string(&error_payload)
                    .unwrap_or_else(|_| "Error serialization failed".to_string()),
            ))
        };

        py.detach(|| {
            let Some(handle) = self.ctx.get_runtime_handle() else {
                error!("Tokio runtime handle not initialized; cannot post job result");
                return;
            };
            handle.block_on(async move {
                let ret = self.after_executed(result).await;
                debug!("Job result post: {:?}", ret);
            });
        });
    }

    /// End this attempt and schedule the next one per `strategy`, as the
    /// worker does for a matching `retry_on`: the retry is scheduled and the
    /// claim released in the same transaction as finishing this attempt.
    /// Out of attempts, the job fails with `exc`, as `post(exc, ...)` would.
    fn retry(
        &mut self,
        py: Python,
        strategy: RetryStrategy,
        exc: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let job = self.job.clone();
        let exception_key = Runnable::strategy_exception_key(py, &strategy.exceptions)?;
        let exception_count =
            crate::utils::get_exception_executions(job.arguments.as_deref(), &exception_key);
        if i64::from(exception_count) + 1 >= strategy.attempts {
            error!(
                "Job `{}' failed after {} attempts for {}",
                job.class_name,
                exception_count + 1,
                exception_key
            );
            self.post(py, exc, "");
            return Ok(());
        }
        // A custom `wait` that raises fails the job with its error, as the
        // worker's `retry_on` does (`fail_with_error`).
        let scheduled_at = match strategy.next_attempt_at(py, i64::from(exception_count) + 1) {
            Ok(at) => at,
            Err(wait_error) => {
                self.post(py, wait_error.value(py).as_any(), "");
                return Ok(());
            }
        };
        warn!(
            "Attempt {} scheduled due to `{}' on {:?}",
            hl(format_args!("#{}", exception_count + 1)),
            exception_key,
            scheduled_at
        );
        self.retry_info = Some(RetryInfo {
            scheduled_at,
            arguments: crate::utils::increment_executions(
                job.arguments.as_deref(),
                Some(&exception_key),
            ),
        });

        py.detach(|| {
            let Some(handle) = self.ctx.get_runtime_handle() else {
                error!("Tokio runtime handle not initialized; cannot retry job");
                return;
            };
            handle.block_on(async move {
                if let Err(e) = self.after_executed(Ok(job)).await {
                    error!("Job failed to schedule: {:?}", e);
                }
            });
        });

        Ok(())
    }
}

#[allow(dead_code)]
#[derive(Debug)]
pub struct Worker {
    pub ctx: Arc<AppContext>,
    pub start_handlers: Arc<RwLock<Vec<Py<PyAny>>>>,
    pub stop_handlers: Arc<RwLock<Vec<Py<PyAny>>>>,
    polling: Arc<tokio::sync::Mutex<i32>>,
    token: Arc<tokio::sync::Mutex<i32>>,
    dispatch_receiver: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Execution>>>,
    dispatch_sender: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Sender<Execution>>>,
    sink_receiver: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Execution>>>,
    sink_sender: Arc<tokio::sync::Mutex<tokio::sync::mpsc::Sender<Execution>>>,
    /// Notify for idle wake-up - when a worker thread finishes a job
    idle_notify: Arc<tokio::sync::Notify>,
    /// Process ID for this worker (set after on_start)
    process_id: Arc<tokio::sync::Mutex<Option<i64>>>,
    /// Claimed rows whose dispatch-failure requeue (`release_claimed_batch`)
    /// also failed (e.g. DB transiently down). They stay claimed in the DB and
    /// `Dispatched` in the ledger, counting against the per-process in-flight
    /// limit and blocking `should_drain_exit`. The maintenance tick retries
    /// these so they eventually return to ready while the process is alive,
    /// rather than waiting for the post-death orphan sweep.
    dispatch_retry: Arc<tokio::sync::Mutex<Vec<quebec_claimed_executions::Model>>>,
}

impl Worker {
    pub fn new(ctx: Arc<AppContext>) -> Self {
        let start_handlers = Arc::new(RwLock::new(Vec::<Py<PyAny>>::new()));
        let stop_handlers = Arc::new(RwLock::new(Vec::<Py<PyAny>>::new()));
        let polling = Arc::new(tokio::sync::Mutex::new(0));
        let token = Arc::new(tokio::sync::Mutex::new(0));
        let (tx, mut _rx) = tokio::sync::mpsc::channel::<Execution>(ctx.worker_threads as usize);
        let dispatch_receiver = Arc::new(tokio::sync::Mutex::new(_rx));
        let dispatch_sender = Arc::new(tokio::sync::Mutex::new(tx));

        let (tx1, mut _rx1) = tokio::sync::mpsc::channel::<Execution>(ctx.worker_threads as usize);
        let sink_receiver = Arc::new(tokio::sync::Mutex::new(_rx1));
        let sink_sender = Arc::new(tokio::sync::Mutex::new(tx1));

        // Idle notification - simple notify for wake-up, no data needed
        let idle_notify = Arc::new(tokio::sync::Notify::new());

        // Register idle_notify with AppContext so Execution can use it
        ctx.set_idle_notify(idle_notify.clone());

        Self {
            ctx,
            start_handlers,
            stop_handlers,
            polling,
            token,
            dispatch_receiver,
            dispatch_sender,
            sink_sender,
            sink_receiver,
            idle_notify,
            process_id: Arc::new(tokio::sync::Mutex::new(None)),
            dispatch_retry: Arc::new(tokio::sync::Mutex::new(Vec::new())),
        }
    }

    pub fn process_id_handle(&self) -> Arc<tokio::sync::Mutex<Option<i64>>> {
        self.process_id.clone()
    }

    /// Register a worker process record and store its id, mirroring the
    /// `on_start` step of `run_main_loop`. Test-only hook so a regression test
    /// can claim jobs under a known process id and then exercise
    /// `release_all_claimed_executions` deterministically.
    pub(crate) async fn register_process_for_test(&self) -> Result<i64> {
        let db = self.ctx.get_db().await?;
        let process = self.on_start(&db).await?;
        *self.process_id.lock().await = Some(process.id);
        Ok(process.id)
    }

    /// Test-only wrapper around the private `release_all_claimed_executions`
    /// so the graceful-shutdown release path can be driven from pytest without
    /// spinning up the full main loop and signalling SIGTERM.
    pub(crate) async fn release_claimed_for_test(&self, process_id: i64) -> Result<usize> {
        self.release_all_claimed_executions(process_id).await
    }

    /// Test-only wrapper around the private `delete_claimed_by_id` so a
    /// regression test can assert the ledger entry is cleared after the
    /// claimed row is dropped (the job-record-missing dispatch path).
    pub(crate) async fn delete_claimed_by_id_for_test(&self, execution_id: i64) {
        Self::delete_claimed_by_id(&self.ctx, execution_id).await;
    }

    /// Test-only wrapper around the private `fail_claimed_by_id` so a
    /// regression test can assert the ledger entry is cleared after the
    /// claimed row is failed (the unregistered-runnable dispatch path).
    pub(crate) async fn fail_claimed_by_id_for_test(
        &self,
        execution_id: i64,
        job_id: i64,
        error_msg: &str,
    ) {
        Self::fail_claimed_by_id(&self.ctx, execution_id, job_id, error_msg).await;
    }

    /// Test-only: run exactly the dispatch-failure reconcile the maintenance
    /// tick runs (drain the retry set, retry release, drop ledger entries for
    /// the rows that now requeue, re-stash the rest).
    pub(crate) async fn run_dispatch_reconcile_once_for_test(&self) {
        let ctx = self.ctx.clone();
        self.reconcile_dispatch_retry(&ctx).await;
    }

    /// Test-only: run exactly the emergency-cleanup reconcile the maintenance
    /// tick runs (drain `cleanup_retries`, retry `fail_claimed`, drop ledger
    /// entries for rows that succeed, re-stash any that still fail).
    pub(crate) async fn run_cleanup_reconcile_once_for_test(&self) {
        let ctx = self.ctx.clone();
        self.reconcile_cleanup_retry(&ctx, None, None).await;
    }

    /// Test-only: load the persisted `claimed_executions` row by id and push it
    /// into the dispatch-retry set so a regression test can seed a residual
    /// deterministically.
    pub(crate) async fn add_dispatch_retry_for_test(&self, claimed_id: i64) -> Result<()> {
        let db = self.ctx.get_db().await?;
        let row = query_builder::claimed_executions::find_by_id(
            db.as_ref(),
            &self.ctx.table_config,
            claimed_id,
        )
        .await?
        .ok_or_else(|| QuebecError::runtime(format!("claimed execution {claimed_id} not found")))?;
        self.dispatch_retry.lock().await.push(row);
        Ok(())
    }

    fn register_handler(
        &self,
        py: Python,
        handler: Py<PyAny>,
        handlers: &RwLock<Vec<Py<PyAny>>>,
        handler_type: &str,
    ) -> PyResult<()> {
        if !handler.bind(py).is_callable() {
            return Err(PyTypeError::new_err(format!(
                "Expected a callable object for worker {handler_type} handler"
            )));
        }
        if let Ok(mut h) = handlers.write() {
            h.push(handler.clone());
        }
        debug!("Worker {} handler: {:?} registered", handler_type, handler);
        Ok(())
    }

    /// Check if a job class overrides a hook method from ActiveJob base class.
    /// Check if a Python subclass overrides a hook method from ActiveJob.
    /// PyO3 builtin methods (ActiveJob stubs) have no __code__ attribute;
    /// Python-defined overrides always have __code__.
    fn has_hook_override(cls: &Bound<'_, PyAny>, method: &str) -> bool {
        cls.getattr(method)
            .map(|func| func.hasattr("__code__").unwrap_or(false))
            .unwrap_or(false)
    }

    /// Whether a hook method accepts an argument after `self` (or `*args`), so
    /// a hook can take the error while zero-argument overrides keep working.
    fn hook_takes_argument(cls: &Bound<'_, PyAny>, method: &str) -> bool {
        const CO_VARARGS: u32 = 0x04;
        cls.getattr(method)
            .and_then(|func| func.getattr("__code__"))
            .and_then(|code| {
                let argcount = code.getattr("co_argcount")?.extract::<u32>()?;
                let flags = code.getattr("co_flags")?.extract::<u32>()?;
                Ok(argcount >= 2 || flags & CO_VARARGS != 0)
            })
            .unwrap_or(false)
    }

    pub fn register_start_handler(&self, py: Python, handler: Py<PyAny>) -> PyResult<()> {
        self.register_handler(py, handler, &self.start_handlers, "start")
    }

    pub fn register_stop_handler(&self, py: Python, handler: Py<PyAny>) -> PyResult<()> {
        self.register_handler(py, handler, &self.stop_handlers, "stop")
    }

    pub fn register_job_class(&self, _py: Python, klass: Py<PyAny>) -> PyResult<()> {
        Python::attach(|py| -> PyResult<()> {
            let bound = klass.bind(py);
            let class_name = bound.cast::<PyType>()?.qualname()?;
            debug!("Registered job class: {:?}", class_name);

            let mut queue_name = "default".to_string();
            if let Some((attr, attr_name)) = crate::utils::lookup_class_queue(bound, py)? {
                if !attr.is_callable() {
                    queue_name = crate::utils::extract_queue_name_attr(bound, &attr, attr_name)?;
                }
                // Callable queue is re-evaluated per-enqueue in PyQuebec::perform_later.
            }

            let priority = i64::from(crate::utils::extract_class_priority(bound, py)?);

            let mut concurrency_limit: Option<i32> = None;
            let mut concurrency_duration: Option<i32> = None;
            let mut concurrency_on_conflict = ConcurrencyConflict::default();

            // Extract concurrency_limit if exists
            if bound.hasattr("concurrency_limit")? {
                concurrency_limit = Some(bound.getattr("concurrency_limit")?.extract::<i32>()?);
            }

            // Extract concurrency_duration if exists (supports int seconds or timedelta)
            if bound.hasattr("concurrency_duration")? {
                let attr = bound.getattr("concurrency_duration")?;
                let secs: i64 = if let Ok(v) = attr.extract::<i64>() {
                    v
                } else if let Ok(dur) = attr.extract::<std::time::Duration>() {
                    let s = dur.as_secs();
                    if dur.subsec_nanos() > 0 {
                        return Err(pyo3::exceptions::PyValueError::new_err(format!(
                            "concurrency_duration does not support sub-second precision, got {}.{:03}s",
                            s, dur.subsec_millis()
                        )));
                    }
                    s as i64
                } else if attr.is_instance_of::<pyo3::types::PyDelta>() {
                    // Negative timedelta: Duration extract fails but the type is correct
                    return Err(pyo3::exceptions::PyValueError::new_err(
                        "concurrency_duration must be a positive timedelta",
                    ));
                } else {
                    return Err(pyo3::exceptions::PyTypeError::new_err(format!(
                        "concurrency_duration must be int (seconds) or timedelta, got {}",
                        attr.get_type().qualname()?
                    )));
                };
                if secs <= 0 || secs > i32::MAX as i64 {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "concurrency_duration must be between 1 and {} seconds, got {}",
                        i32::MAX,
                        secs
                    )));
                }
                concurrency_duration = Some(secs as i32);
            }

            // Extract concurrency_on_conflict if explicitly set on the class
            // Skip inherited getset_descriptor from pyclass (not a real value)
            if let Ok(attr) = bound.getattr("concurrency_on_conflict") {
                let is_descriptor = attr
                    .get_type()
                    .qualname()
                    .map(|n| n.contains("descriptor"))
                    .unwrap_or(Ok(false))
                    .unwrap_or(false);
                if !is_descriptor {
                    concurrency_on_conflict = attr.extract::<ConcurrencyConflict>()?;
                }
            }

            // Check if job has concurrency control (concurrency_key attribute exists and is not None/empty)
            let has_concurrency_control = (|| -> PyResult<bool> {
                if !bound.hasattr("concurrency_key")? {
                    return Ok(false);
                }
                let attr = bound.getattr("concurrency_key")?;
                if attr.is_none() {
                    return Ok(false);
                }
                if attr.is_callable() {
                    return Ok(true); // Method implies concurrency control
                }
                // Property: check if not empty string
                Ok(attr
                    .extract::<String>()
                    .map(|k| !k.is_empty())
                    .unwrap_or(false))
            })()
            .unwrap_or(false);

            // Solid Queue's `limits_concurrency key:` is a mandatory keyword;
            // matching that intent: if the user set concurrency_limit or
            // concurrency_duration but the class exposes no concurrency_key,
            // refuse to register rather than silently dropping the controls.
            // concurrency_on_conflict is intentionally NOT part of the trigger
            // because its default (Block) can't be distinguished from "user
            // explicitly chose Block".
            if !has_concurrency_control
                && (concurrency_limit.is_some() || concurrency_duration.is_some())
            {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "{class_name}: concurrency_limit/duration is set but \
                     `concurrency_key` is missing — concurrency control would silently \
                     not apply. Define `def concurrency_key(self, *args, **kwargs) -> str:` \
                     (returning a non-empty key) or remove the concurrency_limit / \
                     concurrency_duration attributes."
                )));
            }

            // Extract rate_limit_* declarations (optional). `rate_limit_max`
            // is the discriminator — when None, the entire feature is off
            // for this class.
            let mut rate_limit_max: Option<i32> = None;
            let mut rate_limit_duration_seconds: Option<i32> = None;
            let mut rate_limit_on_throttle = crate::context::RateLimitConflict::default();

            if bound.hasattr("rate_limit_max")? {
                let attr = bound.getattr("rate_limit_max")?;
                if !attr.is_none() {
                    let max = attr.extract::<i32>()?;
                    if max <= 0 {
                        return Err(pyo3::exceptions::PyValueError::new_err(format!(
                            "{class_name}: rate_limit_max must be positive, got {max}"
                        )));
                    }
                    rate_limit_max = Some(max);
                }
            }

            if rate_limit_max.is_some() {
                if !bound.hasattr("rate_limit_duration")? {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "{class_name}: rate_limit_max is set but \
                         `rate_limit_duration` is missing — declare \
                         `rate_limit_duration = timedelta(seconds=N)` (N >= 1) \
                         on the class."
                    )));
                }

                let td = bound.getattr("rate_limit_duration")?;
                // Type-check upfront so users get a clear error instead of
                // the cryptic `AttributeError: 'int' object has no attribute
                // 'total_seconds'` that surfaces if any non-timedelta is set.
                if !td.is_instance_of::<pyo3::types::PyDelta>() {
                    return Err(pyo3::exceptions::PyTypeError::new_err(format!(
                        "{class_name}: rate_limit_duration must be a datetime.timedelta, got {}",
                        td.get_type().qualname()?
                    )));
                }
                let total: f64 = td.call_method0("total_seconds")?.extract()?;
                if total < 1.0 {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "{class_name}: rate_limit_duration must be >= 1 second, \
                         got {total}s. Sub-second windows make jitter and \
                         retry_at solver precision insufficient."
                    )));
                }
                if total > i32::MAX as f64 {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "{class_name}: rate_limit_duration too large, got {total}s"
                    )));
                }
                // The sliding-window math operates in integer seconds (window
                // bucket index = floor(epoch / window_secs)). Silently truncating
                // 1.9s -> 1s would loosen the limit by ~50%, so refuse instead of
                // guessing whether the user wanted floor/ceil/round.
                if total.fract().abs() > f64::EPSILON {
                    return Err(pyo3::exceptions::PyValueError::new_err(format!(
                        "{class_name}: rate_limit_duration must be a whole number \
                         of seconds, got {total}s. The sliding-window algorithm \
                         operates in 1-second buckets; fractional durations would \
                         be silently rounded."
                    )));
                }
                rate_limit_duration_seconds = Some(total as i32);

                if bound.hasattr("rate_limit_on_throttle")? {
                    let attr = bound.getattr("rate_limit_on_throttle")?;
                    let is_descriptor = attr
                        .get_type()
                        .qualname()
                        .map(|n| n.contains("descriptor"))
                        .unwrap_or(Ok(false))
                        .unwrap_or(false);
                    if !is_descriptor {
                        rate_limit_on_throttle =
                            attr.extract::<crate::context::RateLimitConflict>()?;
                    }
                }
            }

            // Per-class exclusive flag. When true, the worker stops claiming new
            // jobs once a exclusive is dispatched, drains sibling in-flight jobs,
            // then runs the exclusive alone. Worker-process scope only — does NOT
            // coordinate across separate worker processes; combine with
            // `concurrency_limit = 1` + `concurrency_key` for global
            // single-instance.
            let mut exclusive = false;
            if bound.hasattr("exclusive")? {
                let attr = bound.getattr("exclusive")?;
                let is_descriptor = attr
                    .get_type()
                    .qualname()
                    .map(|n| n.contains("descriptor"))
                    .unwrap_or(Ok(false))
                    .unwrap_or(false);
                if !is_descriptor && !attr.is_none() {
                    exclusive = attr.extract::<bool>().map_err(|_| {
                        pyo3::exceptions::PyTypeError::new_err(format!(
                            "{class_name}: exclusive must be a bool, got {}",
                            attr.get_type()
                                .qualname()
                                .map(|q| q.to_string())
                                .unwrap_or_default()
                        ))
                    })?;
                }
            }

            let module_path = bound
                .getattr("__module__")
                .and_then(|m| m.extract::<String>())
                .unwrap_or_default();

            // Detect which hooks are overridden (vs ActiveJob base stubs)
            let hooks = HookFlags {
                before_enqueue: Self::has_hook_override(&bound, "before_enqueue"),
                around_enqueue: Self::has_hook_override(&bound, "around_enqueue"),
                after_enqueue: Self::has_hook_override(&bound, "after_enqueue"),
                before_perform: Self::has_hook_override(&bound, "before_perform"),
                around_perform: Self::has_hook_override(&bound, "around_perform"),
                after_perform: Self::has_hook_override(&bound, "after_perform"),
                after_discard: Self::has_hook_override(&bound, "after_discard"),
                after_discard_takes_error: Self::hook_takes_argument(&bound, "after_discard"),
            };
            if hooks.before_enqueue
                || hooks.around_enqueue
                || hooks.after_enqueue
                || hooks.before_perform
                || hooks.around_perform
                || hooks.after_perform
                || hooks.after_discard
            {
                debug!("Job {} has hooks: {:?}", class_name, hooks);
            }

            let runnable = Runnable {
                class_name: class_name.to_string(),
                module_path,
                handler: klass,
                queue_as: queue_name,
                priority,
                retry_info: None,
                concurrency_limit,
                concurrency_duration,
                concurrency_on_conflict,
                continuation_info: None,
                hooks,
                rate_limit_max,
                rate_limit_duration_seconds,
                rate_limit_on_throttle,
                exclusive,
            };
            info!("Registered job: {:?}", runnable);

            if let Ok(mut runnables) = self.ctx.runnables.write() {
                runnables.insert(class_name.to_string(), runnable);
            }

            // Cache exclusive-class presence so the claim_jobs fast-path can
            // skip the GIL + registry scan. Sticky: never cleared (classes are
            // only ever added during startup registration).
            if exclusive {
                self.ctx
                    .any_exclusive_class
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }

            // Only store concurrency info if concurrency control is actually enabled
            if has_concurrency_control {
                self.ctx.enable_concurrency_control(class_name.to_string());
            }

            // Mirror rate limit config into the AppContext registry so the
            // worker claim path can `.is_empty()` short-circuit when no
            // class uses the feature.
            //
            // Re-registration of the same class without `rate_limit_max` must
            // also clear any stale config — otherwise the prior config keeps
            // throttling silently in long-lived processes / test reuse.
            if let Ok(mut reg) = self.ctx.rate_limited_classes.write() {
                match (rate_limit_max, rate_limit_duration_seconds) {
                    (Some(max), Some(duration_secs)) => {
                        reg.insert(
                            class_name.to_string(),
                            crate::context::RateLimitConfig {
                                max,
                                window: chrono::Duration::seconds(duration_secs as i64),
                                on_throttle: rate_limit_on_throttle,
                            },
                        );
                    }
                    _ => {
                        reg.remove(&class_name.to_string());
                    }
                }
            }
            Ok(())
        })
    }

    /// EXPERIMENTAL: sliding-window rate-limit gate.
    /// Called between picking a ready row and inserting claimed_executions
    /// (only when at least one class has declared `rate_limit_max`).
    ///
    /// Returns `Granted` when the candidate may proceed to claim, or `Routed`
    /// when the candidate has been removed from `ready_executions` and either
    /// rescheduled (default) or marked finished (Discard mode). The caller
    /// should `continue` on `Routed` and re-find the next candidate.
    async fn try_consume_rate_for_candidate<C: ConnectionTrait>(
        ctx: &Arc<crate::context::AppContext>,
        txn: &C,
        table_config: &crate::context::TableConfig,
        execution: &quebec_ready_executions::Model,
    ) -> std::result::Result<RateGateResult, DbErr> {
        let job = query_builder::jobs::find_by_id(txn, table_config, execution.job_id).await?;
        let Some(job) = job else {
            // Ready row pointing at a vanished job — let the normal claim
            // flow handle it (it will fail downstream and surface the bug).
            return Ok(RateGateResult::Granted);
        };

        let cfg = {
            let reg = ctx
                .rate_limited_classes
                .read()
                .map_err(|_| DbErr::Custom("rate_limited_classes RwLock poisoned".into()))?;
            reg.get(&job.class_name).cloned()
        };
        let Some(cfg) = cfg else {
            return Ok(RateGateResult::Granted);
        };

        let runnable = ctx.get_runnable(&job.class_name).map_err(|e| {
            DbErr::Custom(format!(
                "rate-limit: get_runnable({}) failed: {e}",
                job.class_name
            ))
        })?;
        let arguments = job.arguments.clone().unwrap_or_default();
        let user_key = runnable
            .compute_rate_limit_key(&arguments)
            .map_err(|e| DbErr::Custom(format!("rate-limit: {e}")))?;

        let result = crate::semaphore::try_consume_rate_token(
            txn,
            table_config,
            &job.class_name,
            &user_key,
            cfg.window,
            cfg.max,
            job.id,
        )
        .await?;

        match result {
            crate::semaphore::ConsumeResult::Granted => Ok(RateGateResult::Granted),
            crate::semaphore::ConsumeResult::Throttled { retry_at } => {
                query_builder::ready_executions::delete_by_id(txn, table_config, execution.id)
                    .await?;
                match cfg.on_throttle {
                    crate::context::RateLimitConflict::Reschedule => {
                        debug!(
                            jid = job.active_job_id.as_deref(),
                            class = job.class_name,
                            user_key = user_key,
                            retry_at = ?retry_at,
                            "rate-limit: throttled, rescheduling"
                        );
                        query_builder::scheduled_executions::insert(
                            txn,
                            table_config,
                            job.id,
                            &job.queue_name,
                            job.priority,
                            retry_at,
                        )
                        .await?;
                    }
                    crate::context::RateLimitConflict::Discard => {
                        debug!(
                            jid = job.active_job_id.as_deref(),
                            class = job.class_name,
                            user_key = user_key,
                            "rate-limit: throttled, discarding"
                        );
                        query_builder::jobs::mark_finished(txn, table_config, job.id).await?;
                        // The completion check must wait for this claim
                        // transaction to commit; park the batch id on the
                        // context and drain it after the claim returns.
                        if job.batch_id.is_some() {
                            if let Some(batch_id) =
                                crate::batch::release_job(ctx, txn, job.id).await?
                            {
                                ctx.defer_batch_finish(batch_id);
                            }
                        }
                    }
                }
                // Release the class-level concurrency_key semaphore (if any).
                // Without this, a rate-rescheduled job stays "in flight" from
                // concurrency_key's perspective even though it's no longer in
                // ready_executions — the next scheduled→ready promotion would
                // try to re-acquire the slot the job already holds and route
                // it to blocked_executions until concurrency_duration TTL.
                // For Discard, the slot would stay held for a finished job
                // until TTL. Mirrors after_executed (worker.rs around the
                // release_semaphore call) so concurrency accounting stays
                // consistent across both code paths.
                // Propagate release errors (lock timeout, conn drop, ...) so
                // the whole rate-routed transaction rolls back. The
                // ready-delete + scheduled-insert / mark_finished writes above
                // MUST stay consistent with the semaphore state — a silently
                // failed release would re-create the very slot leak this code
                // path was added to prevent. A database error may also have
                // rolled back the whole MySQL transaction, so the caller must
                // not commit it.
                let released = Self::release_concurrency_slot(ctx, txn, &job)
                    .await
                    .inspect_err(|e| {
                        warn!(
                            jid = job.active_job_id.as_deref(),
                            "rate-limit: failed to release concurrency slot: {:?}", e
                        )
                    })?;
                // The next blocked job is released once the claim
                // transaction has ended (`finish_deferred_unblocks`).
                if released {
                    if let Some(key) = job.concurrency_key.as_deref() {
                        ctx.defer_unblock(key);
                    }
                }
                Ok(RateGateResult::Routed)
            }
        }
    }

    /// Helper: claim a single execution (insert claimed, delete ready, return model)
    async fn claim_execution<C: ConnectionTrait>(
        txn: &C,
        table_config: &crate::context::TableConfig,
        execution: &quebec_ready_executions::Model,
        process_id: Option<i64>,
    ) -> std::result::Result<Option<quebec_claimed_executions::Model>, DbErr> {
        let now = chrono::Utc::now().naive_utc();
        let id = query_builder::claimed_executions::insert(
            txn,
            table_config,
            execution.job_id,
            process_id,
            now,
        )
        .await?;
        query_builder::ready_executions::delete_by_id(txn, table_config, execution.id).await?;
        Ok(Some(quebec_claimed_executions::Model {
            id,
            job_id: execution.job_id,
            process_id,
            created_at: now,
        }))
    }

    pub async fn claim_job(&self) -> Result<quebec_claimed_executions::Model> {
        let db = self.ctx.get_db().await?;
        let table_config = self.ctx.table_config.clone();
        let queue_selector = self.ctx.worker_queues.clone();
        let use_skip_locked = self.ctx.use_skip_locked;
        let process_id = *self.process_id.lock().await;
        // EXPERIMENTAL: queue-level concurrency overrides — acquired here at
        // claim time via `try_acquire_queue_slot`, released by
        // `after_executed` (or the cleanup paths) via `release_queue_slot`.
        let ctx = self.ctx.clone();

        // Return Option here (not Err) so any rate-throttle side-effects
        // (DELETE ready + INSERT scheduled / mark_finished) inside the tx
        // commit even when no candidate was successfully claimed. The
        // pre-existing "No ready job to claim" error is re-raised at the
        // outer level.
        let job = db
            .transaction::<_, Option<quebec_claimed_executions::Model>, DbErr>(|txn| {
                let table_config = table_config.clone();
                let ctx = ctx.clone();
                Box::pin(async move {
                    let paused_queues =
                        query_builder::pauses::find_all_queue_names(txn, &table_config).await?;

                    if !paused_queues.is_empty() {
                        debug!("Paused queues: {:?}", paused_queues);
                    }

                    let queue_patterns = queue_selector
                        .as_ref()
                        .map_or_else(|| vec![(false, "*".to_string())], |q| q.ordered_patterns());

                    // Helper macro to avoid duplicating find + claim logic.
                    // When `experimental_queue_concurrency` is empty (the
                    // common case), skip the per-record acquire path
                    // entirely so feature-off workers pay zero overhead
                    // beyond a single `is_empty()` check per claim.
                    let queue_concurrency_enabled = !ctx.experimental_queue_concurrency.is_empty();
                    // EXPERIMENTAL: per-class sliding-window rate limit.
                    // Same zero-overhead pattern: when no class declared
                    // `rate_limit_max`, the entire rate gate is skipped
                    // (one `is_empty()` check per claim).
                    let rate_limit_enabled = Self::rate_limits_enabled(&ctx);

                    // For queues listed in `experimental_queue_concurrency`,
                    // attempt the `queue:<name>` semaphore between find and
                    // claim via `try_acquire_queue_slot`. A full slot ends this
                    // poll and reports the queue back through `$throttled`; the
                    // caller decides how to retry the remaining queues.
                    macro_rules! try_claim_one {
                        ($filter:expr, $throttled:expr) => {{
                            loop {
                                let record = query_builder::ready_executions::find_one_for_update(
                                    txn,
                                    &table_config,
                                    $filter,
                                    use_skip_locked,
                                )
                                .await?;
                                let Some(ref execution) = record else { break };

                                let mut queue_slot_held = false;
                                if queue_concurrency_enabled {
                                    let acquired = Self::try_acquire_queue_slot(
                                        &ctx,
                                        txn,
                                        &table_config,
                                        &execution.queue_name,
                                    )
                                    .await?;
                                    if !acquired {
                                        // Re-finding here would have to exclude
                                        // the queue with `NOT IN`, and an
                                        // anti-join cannot use the queue_name
                                        // index. Report it instead.
                                        $throttled.push(execution.queue_name.clone());
                                        break;
                                    }
                                    queue_slot_held = true;
                                }

                                if rate_limit_enabled {
                                    match Self::try_consume_rate_for_candidate(
                                        &ctx,
                                        txn,
                                        &table_config,
                                        execution,
                                    )
                                    .await?
                                    {
                                        RateGateResult::Granted => {}
                                        RateGateResult::Routed => {
                                            // Job left ready_executions (moved
                                            // to scheduled / mark_finished),
                                            // so it will never reach
                                            // `after_executed` to release the
                                            // queue slot we just took.
                                            // Release here, otherwise the
                                            // slot leaks until the TTL sweep.
                                            if queue_slot_held {
                                                Self::release_queue_slot(
                                                    &ctx,
                                                    txn,
                                                    &table_config,
                                                    &execution.queue_name,
                                                )
                                                .await?;
                                            }
                                            continue;
                                        }
                                    }
                                }

                                if let Some(claimed) =
                                    Self::claim_execution(txn, &table_config, execution, process_id)
                                        .await?
                                {
                                    return Ok(Some(claimed));
                                }
                                break;
                            }
                        }};
                    }

                    // EXPERIMENTAL (`experimental_global_priority`, off by
                    // default): poll the live queues in one query that keeps a
                    // single global ORDER BY, instead of one query per queue.
                    // A queue whose slot turns out to be full is dropped from
                    // the list and the poll is retried — shrinking an `IN` list
                    // is free, whereas expressing the same exclusion as
                    // `NOT IN` would cost a full scan of the excluded queue's
                    // backlog.
                    macro_rules! try_claim_in_queues {
                        ($queues:expr) => {{
                            let mut live: Vec<&str> = $queues;
                            loop {
                                if live.is_empty() {
                                    break;
                                }
                                let record =
                                    query_builder::ready_executions::find_many_in_queues_for_update(
                                        txn,
                                        &table_config,
                                        &live,
                                        use_skip_locked,
                                        1,
                                    )
                                    .await?
                                    .into_iter()
                                    .next();
                                let Some(execution) = record else { break };

                                match Self::gate_candidate(
                                    &ctx,
                                    txn,
                                    &table_config,
                                    &execution,
                                    queue_concurrency_enabled,
                                    rate_limit_enabled,
                                )
                                .await?
                                {
                                    CandidateGate::QueueExhausted => {
                                        let before = live.len();
                                        live.retain(|q| *q != execution.queue_name.as_str());
                                        // The DB matched a name Rust does not
                                        // (e.g. a case-insensitive MySQL
                                        // collation folding `Foo` and `foo`):
                                        // re-polling would return this same
                                        // row forever.
                                        if live.len() == before {
                                            break;
                                        }
                                        continue;
                                    }
                                    // The row left ready_executions, so the
                                    // same poll now surfaces the next one.
                                    CandidateGate::Dropped => continue,
                                    CandidateGate::Accept => {}
                                }

                                if let Some(claimed) = Self::claim_execution(
                                    txn,
                                    &table_config,
                                    &execution,
                                    process_id,
                                )
                                .await?
                                {
                                    return Ok(Some(claimed));
                                }
                                break;
                            }
                        }};
                    }

                    for (is_wildcard, pattern) in queue_patterns {
                        let mut throttled: Vec<String> = Vec::new();

                        if is_wildcard {
                            let matching_queues =
                                query_builder::ready_executions::find_matching_queue_names(
                                    txn,
                                    &table_config,
                                    &pattern,
                                )
                                .await?;

                            for queue_name in &matching_queues {
                                if paused_queues.contains(queue_name) {
                                    continue;
                                }
                                try_claim_one!(Some(queue_name.as_str()), &mut throttled);
                            }
                        } else if pattern != "*" {
                            if paused_queues.contains(&pattern) {
                                continue;
                            }
                            try_claim_one!(Some(pattern.as_str()), &mut throttled);
                        } else {
                            // Solid Queue's `QueueSelector#all?`: with nothing
                            // to skip, one unfiltered poll keeps the global
                            // priority order and rides the poll-all index.
                            if paused_queues.is_empty() {
                                try_claim_one!(None, &mut throttled);
                            }

                            // Fall back to per-queue polls only for what the
                            // unfiltered poll cannot express: paused queues, and
                            // queues whose concurrency slot was found full just
                            // now. Filtering those out with `NOT IN` would cost
                            // a full scan of their backlog on every poll, since
                            // an anti-join cannot use the queue_name index.
                            if !paused_queues.is_empty() || !throttled.is_empty() {
                                let all_queues =
                                    query_builder::ready_executions::find_all_queue_names(
                                        txn,
                                        &table_config,
                                    )
                                    .await?;
                                let live: Vec<&str> = all_queues
                                    .iter()
                                    .filter(|q| {
                                        !paused_queues.contains(*q) && !throttled.contains(*q)
                                    })
                                    .map(|q| q.as_str())
                                    .collect();

                                if ctx.experimental_global_priority {
                                    try_claim_in_queues!(live);
                                } else {
                                    for queue_name in live {
                                        try_claim_one!(Some(queue_name), &mut throttled);
                                    }
                                }
                            }
                        }
                    }

                    Ok(None)
                })
            })
            .await;
        self.finish_deferred_batches(&db).await;
        self.finish_deferred_unblocks(&db).await;
        let job =
            job?.ok_or_else(|| QuebecError::Database(DbErr::Custom("No job found".into())))?;
        // As in `claim_jobs`: a claimed row is Dispatched until it performs,
        // which is what lets a graceful shutdown hand it back.
        self.ctx
            .ledger_set(job.id, crate::context::ClaimState::Dispatched);

        Ok(job)
    }

    /// Run completion checks for batches whose jobs were discarded inside a
    /// claim transaction (rate-limit throttling). Harmless when that
    /// transaction rolled back: the check just finds the tracking row intact.
    async fn finish_deferred_batches(&self, db: &DatabaseConnection) {
        let deferred = self.ctx.take_deferred_batch_finishes();
        if !deferred.is_empty() {
            crate::core::finish_released_batches(&self.ctx, db, deferred).await;
        }
    }

    /// Release the next blocked job for each slot a claim transaction gave
    /// back (rate-limit throttling), now that the transaction has ended.
    /// Harmless when it rolled back: a blocked job is promoted only if a
    /// slot is free.
    async fn finish_deferred_unblocks(&self, db: &DatabaseConnection) {
        for key in self.ctx.take_deferred_unblocks() {
            Self::release_next_blocked_job(&self.ctx, db, &key).await;
        }
    }

    /// Whether a claim can run as one statement (see
    /// [`query_builder::ready_executions::claim_postgres`]), and over which
    /// queue: `Some(None)` for every queue, `Some(Some(name))` for one.
    ///
    /// Only on PostgreSQL with SKIP LOCKED, without experimental queue
    /// concurrency or rate limits (they gate each candidate row), and for
    /// the two poll shapes that take every row they find: all queues, or a
    /// single queue named without a wildcard. Anything else — a queue list,
    /// a prefix pattern — polls queue by queue in its transaction.
    fn single_statement_claim(
        ctx: &AppContext,
        selector: Option<&crate::config::QueueSelector>,
    ) -> Option<Option<String>> {
        if !ctx.dsn.is_postgres()
            || !ctx.use_skip_locked
            || !ctx.experimental_queue_concurrency.is_empty()
            || Self::rate_limits_enabled(ctx)
        {
            return None;
        }
        let patterns =
            selector.map_or_else(|| vec![(false, "*".to_string())], |q| q.ordered_patterns());
        match patterns.as_slice() {
            [(false, pattern)] if pattern == "*" => Some(None),
            [(false, queue)] => Some(Some(queue.clone())),
            _ => None,
        }
    }

    /// Whether any job class has a rate limit. A poisoned lock only means a
    /// writer panicked; the registry it guards is still the one to read.
    fn rate_limits_enabled(ctx: &AppContext) -> bool {
        !ctx.rate_limited_classes
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// Put back to ready the claims this process made but never received:
    /// their statement committed and then failed with the connection, so
    /// nothing here holds them and no thread ran them, yet their process
    /// stays alive, out of reach of the orphan sweeps. Found again by the
    /// stamp each claim call wrote. When the database still can't be
    /// reached, they are kept for the next call.
    ///
    /// Solid Queue never keeps such rows: its poll loop doesn't rescue a
    /// claim error, so the worker shuts down, and deregistering it releases
    /// every claim it holds back to ready; if the database is still down,
    /// its supervisor fails them with `ProcessExitError`, or pruning does
    /// later. Quebec keeps polling through the error instead, so it puts
    /// the rows back itself, without a restart, and they never fail.
    async fn recover_lost_claims(&self, db: &DatabaseConnection) {
        let lost = self.ctx.take_lost_claims();
        if lost.is_empty() {
            return;
        }
        match Self::requeue_lost_claims(&self.ctx, db, &lost).await {
            Ok(0) => debug!("No lost claims committed among {} failed claim call(s)", lost.len()),
            Ok(requeued) => warn!(
                "Put {} claimed job(s) back to ready: their claim committed but its result was lost with the database connection",
                requeued
            ),
            Err(e) => {
                debug!("Could not look up lost claims yet: {:?}", e);
                lost.into_iter()
                    .for_each(|(process_id, stamp)| self.ctx.record_lost_claim(process_id, stamp));
            }
        }
    }

    async fn requeue_lost_claims(
        ctx: &Arc<AppContext>,
        db: &DatabaseConnection,
        lost: &[(i64, chrono::NaiveDateTime)],
    ) -> std::result::Result<usize, DbErr> {
        let mut by_process: std::collections::HashMap<i64, Vec<chrono::NaiveDateTime>> =
            std::collections::HashMap::new();
        for &(process_id, stamp) in lost {
            by_process.entry(process_id).or_default().push(stamp);
        }
        let mut found = Vec::new();
        for (process_id, stamps) in by_process {
            for chunk in stamps.chunks(500) {
                found.extend(
                    query_builder::claimed_executions::find_by_process_and_stamp(
                        db,
                        &ctx.table_config,
                        process_id,
                        chunk,
                    )
                    .await?,
                );
            }
        }
        // A claim that made it into the ledger was received after all.
        let ledger = ctx.ledger_snapshot();
        let mut requeued = 0;
        for execution in found.into_iter().filter(|e| !ledger.contains_key(&e.id)) {
            let txn_ctx = ctx.clone();
            let back = db
                .transaction::<_, bool, DbErr>(|txn| {
                    Box::pin(async move {
                        Worker::requeue_claimed(&txn_ctx, txn, execution.job_id, execution.id).await
                    })
                })
                .await
                .map_err(|e| match e {
                    sea_orm::TransactionError::Connection(e)
                    | sea_orm::TransactionError::Transaction(e) => e,
                })?;
            requeued += usize::from(back);
        }
        Ok(requeued)
    }

    pub async fn claim_jobs(
        &self,
        batch_size: u64,
    ) -> Result<Vec<quebec_claimed_executions::Model>> {
        let timer = Instant::now();
        let db = self.ctx.get_db().await?;
        let use_skip_locked = self.ctx.use_skip_locked;
        let table_config = self.ctx.table_config.clone();
        let queue_selector = self.ctx.worker_queues.clone();
        let process_id = *self.process_id.lock().await;
        // EXPERIMENTAL: shared `ctx` for per-record queue-level acquire below.
        let ctx = self.ctx.clone();

        // The common poll — every queue, or one named queue, with no queue
        // or rate limits — claims in one statement on PostgreSQL instead of a
        // transaction of five. Its result is final, empty or not, unless an
        // all-queue poll was held back by a pause: then the transactional
        // path below polls the unpaused queues one by one, as before.
        self.recover_lost_claims(db.as_ref()).await;
        // Every claim row this call writes carries this `created_at`, unique
        // to the call, so if its result is lost the rows can be found again.
        let stamp = self.ctx.next_claim_stamp();

        let fast_claimed = match Self::single_statement_claim(&self.ctx, queue_selector.as_ref()) {
            Some(queue) => match query_builder::ready_executions::claim_postgres(
                db.as_ref(),
                &table_config,
                queue.as_deref(),
                process_id,
                batch_size,
                stamp,
            )
            .await
            {
                Ok((claims, held_by_pause)) => (!held_by_pause).then_some(Ok(claims)),
                Err(e) => Some(Err(sea_orm::TransactionError::Transaction(e))),
            },
            None => None,
        };

        let jobs = if let Some(result) = fast_claimed {
            result
        } else {
            db.transaction::<_, Vec<quebec_claimed_executions::Model>, DbErr>(|txn| {
                let table_config = table_config.clone();
                let ctx = ctx.clone();
                Box::pin(async move {
                    // Get list of paused queues
                    let paused_queues =
                        query_builder::pauses::find_all_queue_names(txn, &table_config).await?;

                    if !paused_queues.is_empty() {
                        debug!("Paused queues: {:?}", paused_queues);
                    }

                    let mut claimed_jobs = Vec::new();
                    let mut remaining = batch_size;

                    // Get ordered queue patterns from selector
                    // This preserves Solid Queue's queue ordering semantics
                    let queue_patterns = queue_selector
                        .as_ref()
                        .map_or_else(|| vec![(false, "*".to_string())], |q| q.ordered_patterns()); // Default to all

                    // When `experimental_queue_concurrency` is empty (the
                    // common case), `claim_from_queue!` skips the per-record
                    // acquire path entirely so feature-off workers pay zero
                    // overhead beyond a single `is_empty()` check per claim.
                    let queue_concurrency_enabled = !ctx.experimental_queue_concurrency.is_empty();
                    // EXPERIMENTAL: same zero-overhead pattern for the
                    // sliding-window rate gate.
                    let rate_limit_enabled = Self::rate_limits_enabled(&ctx);

                    // Helper macro to claim jobs from a queue (batch insert + batch delete).
                    // EXPERIMENTAL: when `experimental_queue_concurrency` is
                    // configured, each candidate goes through
                    // `try_acquire_queue_slot` before being added to the
                    // batch. Throttled candidates stay in ready_executions
                    // so the next poll re-attempts them, and their queue is
                    // reported back through `$throttled` so the caller can
                    // decide how to retry the remaining queues.
                    macro_rules! claim_from_queue {
                        ($filter:expr, $throttled:expr) => {{
                            let mut hit_throttle = false;
                            loop {
                                if remaining == 0 {
                                    break;
                                }
                                let requested = remaining;
                                let records =
                                    query_builder::ready_executions::find_many_for_update(
                                        txn,
                                        &table_config,
                                        $filter,
                                        use_skip_locked,
                                        requested,
                                    )
                                    .await?;
                                if records.is_empty() {
                                    break;
                                }
                                // If DB returned fewer than we asked for,
                                // there are no more matching rows beyond
                                // this batch — stop after processing.
                                let exhausted = (records.len() as u64) < requested;

                                let mut accepted: Vec<&quebec_ready_executions::Model> = Vec::new();
                                if !queue_concurrency_enabled && !rate_limit_enabled {
                                    // Both feature flags off: accept every
                                    // found record verbatim — no per-record
                                    // HashMap lookup, no async helper call.
                                    accepted.extend(records.iter());
                                } else {
                                    for record in &records {
                                        let mut queue_slot_held = false;
                                        if queue_concurrency_enabled {
                                            if $throttled.iter().any(|q| q == &record.queue_name) {
                                                hit_throttle = true;
                                                continue;
                                            }
                                            let acquired = Self::try_acquire_queue_slot(
                                                &ctx,
                                                txn,
                                                &table_config,
                                                &record.queue_name,
                                            )
                                            .await?;
                                            if !acquired {
                                                $throttled.push(record.queue_name.clone());
                                                hit_throttle = true;
                                                continue;
                                            }
                                            queue_slot_held = true;
                                        }
                                        if rate_limit_enabled {
                                            match Self::try_consume_rate_for_candidate(
                                                &ctx,
                                                txn,
                                                &table_config,
                                                record,
                                            )
                                            .await?
                                            {
                                                RateGateResult::Granted => {}
                                                RateGateResult::Routed => {
                                                    // Release the queue slot
                                                    // taken just above — the
                                                    // job moved out of
                                                    // ready_executions so
                                                    // `after_executed` never
                                                    // fires for it.
                                                    if queue_slot_held {
                                                        Self::release_queue_slot(
                                                            &ctx,
                                                            txn,
                                                            &table_config,
                                                            &record.queue_name,
                                                        )
                                                        .await?;
                                                    }
                                                    continue;
                                                }
                                            }
                                        }
                                        accepted.push(record);
                                    }
                                }

                                if !accepted.is_empty() {
                                    let now = stamp;
                                    let insert_data: Vec<(
                                        i64,
                                        Option<i64>,
                                        chrono::NaiveDateTime,
                                    )> = accepted
                                        .iter()
                                        .map(|r| (r.job_id, process_id, now))
                                        .collect();
                                    let ready_ids: Vec<i64> =
                                        accepted.iter().map(|r| r.id).collect();
                                    let job_ids: Vec<i64> =
                                        accepted.iter().map(|r| r.job_id).collect();

                                    // Batch insert claimed (RETURNING *) + batch delete ready
                                    let mut claimed =
                                        query_builder::claimed_executions::insert_all_returning(
                                            txn,
                                            &table_config,
                                            &insert_data,
                                        )
                                        .await?;
                                    query_builder::ready_executions::delete_by_ids(
                                        txn,
                                        &table_config,
                                        &ready_ids,
                                    )
                                    .await?;

                                    // Reorder to match original priority/job_id selection order
                                    let order_map: std::collections::HashMap<i64, usize> = job_ids
                                        .iter()
                                        .enumerate()
                                        .map(|(i, &id)| (id, i))
                                        .collect();
                                    claimed.sort_by_key(|c| {
                                        order_map.get(&c.job_id).copied().unwrap_or(usize::MAX)
                                    });
                                    claimed_jobs.extend(claimed);
                                    remaining = remaining.saturating_sub(accepted.len() as u64);
                                }

                                // Re-finding after a throttle would have to
                                // exclude the queue with `NOT IN`, which cannot
                                // use the queue_name index. Stop and let the
                                // caller retry the rest per queue.
                                if exhausted || hit_throttle {
                                    break;
                                }
                            }
                        }};
                    }

                    // EXPERIMENTAL (`experimental_global_priority`, off by
                    // default): batch counterpart of `try_claim_in_queues!`.
                    // One query per round over the whole live queue list, so
                    // the batch is filled in global (priority, job_id) order
                    // rather than queue by queue. A round is repeated only when
                    // it changed something the next query would see: a queue
                    // dropped for a full slot, or a row routed away by the rate
                    // limiter. Accepted rows are claimed before the retry, so
                    // they cannot come back.
                    macro_rules! claim_in_queues {
                        ($queues:expr) => {{
                            let mut live: Vec<&str> = $queues;
                            loop {
                                if remaining == 0 || live.is_empty() {
                                    break;
                                }
                                let requested = remaining;
                                let records =
                                    query_builder::ready_executions::find_many_in_queues_for_update(
                                        txn,
                                        &table_config,
                                        &live,
                                        use_skip_locked,
                                        requested,
                                    )
                                    .await?;
                                if records.is_empty() {
                                    break;
                                }
                                let exhausted = (records.len() as u64) < requested;

                                let mut accepted: Vec<&quebec_ready_executions::Model> = Vec::new();
                                let mut retry_worthwhile = false;
                                if !queue_concurrency_enabled && !rate_limit_enabled {
                                    accepted.extend(records.iter());
                                } else {
                                    for record in &records {
                                        // Either the queue was dropped earlier
                                        // in this batch, or the DB matched a
                                        // name Rust does not (a case-insensitive
                                        // MySQL collation folding `Foo` and
                                        // `foo`). Gating it again is wasted
                                        // work at best; counting it as a retry
                                        // would re-poll the same row forever.
                                        if !live.contains(&record.queue_name.as_str()) {
                                            continue;
                                        }
                                        match Self::gate_candidate(
                                            &ctx,
                                            txn,
                                            &table_config,
                                            record,
                                            queue_concurrency_enabled,
                                            rate_limit_enabled,
                                        )
                                        .await?
                                        {
                                            CandidateGate::QueueExhausted => {
                                                live.retain(|q| *q != record.queue_name.as_str());
                                                retry_worthwhile = true;
                                            }
                                            CandidateGate::Dropped => retry_worthwhile = true,
                                            CandidateGate::Accept => accepted.push(record),
                                        }
                                    }
                                }

                                if !accepted.is_empty() {
                                    let now = stamp;
                                    let insert_data: Vec<(
                                        i64,
                                        Option<i64>,
                                        chrono::NaiveDateTime,
                                    )> = accepted
                                        .iter()
                                        .map(|r| (r.job_id, process_id, now))
                                        .collect();
                                    let ready_ids: Vec<i64> =
                                        accepted.iter().map(|r| r.id).collect();
                                    let job_ids: Vec<i64> =
                                        accepted.iter().map(|r| r.job_id).collect();

                                    let mut claimed =
                                        query_builder::claimed_executions::insert_all_returning(
                                            txn,
                                            &table_config,
                                            &insert_data,
                                        )
                                        .await?;
                                    query_builder::ready_executions::delete_by_ids(
                                        txn,
                                        &table_config,
                                        &ready_ids,
                                    )
                                    .await?;

                                    let order_map: std::collections::HashMap<i64, usize> = job_ids
                                        .iter()
                                        .enumerate()
                                        .map(|(i, &id)| (id, i))
                                        .collect();
                                    claimed.sort_by_key(|c| {
                                        order_map.get(&c.job_id).copied().unwrap_or(usize::MAX)
                                    });
                                    claimed_jobs.extend(claimed);
                                    remaining = remaining.saturating_sub(accepted.len() as u64);
                                }

                                if exhausted || !retry_worthwhile {
                                    break;
                                }
                            }
                        }};
                    }

                    for (is_wildcard, pattern) in queue_patterns {
                        if remaining == 0 {
                            break;
                        }

                        let mut throttled: Vec<String> = Vec::new();

                        if is_wildcard {
                            let matching_queues =
                                query_builder::ready_executions::find_matching_queue_names(
                                    txn,
                                    &table_config,
                                    &pattern,
                                )
                                .await?;

                            for queue_name in &matching_queues {
                                if remaining == 0 {
                                    break;
                                }
                                if paused_queues.contains(queue_name) {
                                    continue;
                                }
                                claim_from_queue!(Some(queue_name.as_str()), &mut throttled);
                            }
                        } else if pattern != "*" {
                            if paused_queues.contains(&pattern) {
                                continue;
                            }
                            claim_from_queue!(Some(pattern.as_str()), &mut throttled);
                        } else {
                            // Solid Queue's `QueueSelector#all?`: with nothing
                            // to skip, one unfiltered poll keeps the global
                            // priority order and rides the poll-all index.
                            if paused_queues.is_empty() {
                                claim_from_queue!(None, &mut throttled);
                            }

                            // Fall back to per-queue polls only for what the
                            // unfiltered poll cannot express: paused queues, and
                            // queues whose concurrency slot was found full just
                            // now. Filtering those out with `NOT IN` would cost
                            // a full scan of their backlog on every poll, since
                            // an anti-join cannot use the queue_name index.
                            if remaining > 0 && (!paused_queues.is_empty() || !throttled.is_empty())
                            {
                                let all_queues =
                                    query_builder::ready_executions::find_all_queue_names(
                                        txn,
                                        &table_config,
                                    )
                                    .await?;
                                let live: Vec<&str> = all_queues
                                    .iter()
                                    .filter(|q| {
                                        !paused_queues.contains(*q) && !throttled.contains(*q)
                                    })
                                    .map(|q| q.as_str())
                                    .collect();

                                if ctx.experimental_global_priority {
                                    claim_in_queues!(live);
                                } else {
                                    for queue_name in live {
                                        if remaining == 0 {
                                            break;
                                        }
                                        claim_from_queue!(Some(queue_name), &mut throttled);
                                    }
                                }
                            }
                        }
                    }

                    Ok(claimed_jobs)
                })
            })
            .await
        };
        self.finish_deferred_batches(&db).await;
        self.finish_deferred_unblocks(&db).await;
        // A claim that failed may still have committed: the server can die
        // after its commit and before its reply. Remember the call, unless the
        // error came before any statement reached the server.
        if let (Err(e), Some(process_id)) = (&jobs, process_id) {
            let never_sent = matches!(
                e,
                sea_orm::TransactionError::Connection(DbErr::ConnectionAcquire(_))
                    | sea_orm::TransactionError::Transaction(DbErr::ConnectionAcquire(_))
            );
            if !never_sent {
                self.ctx.record_lost_claim(process_id, stamp);
            }
        }
        let jobs = jobs?;

        // Record each claimed row as Dispatched. It stays Dispatched until
        // `pick_job` hands it to the Python side and flips it to InFlight.
        for row in &jobs {
            self.ctx
                .ledger_set(row.id, crate::context::ClaimState::Dispatched);
        }

        // Exclusive sieve. When the batch contains a `exclusive = True` job, keep
        // only the FIRST one (batch order) and release every other claimed row
        // (exclusive or not) back to ready. This guarantees:
        //
        //   1. The dispatcher will not start any more non-exclusive work on
        //      this worker (we set `exclusive_active` here so the next
        //      `process_available_jobs` short-circuits at its gate).
        //   2. Exactly one exclusive is ever in flight on this worker at a
        //      time, so the exclusive's pick_job wait loop has a deterministic
        //      exit condition (zero non-self InFlight/Dispatched entries).
        //   3. Both production (`process_available_jobs` → `claim_jobs`) and
        //      the test helper (`drain_batch` → `claim_jobs`) see the same
        //      sieve, so tests can drive the exclusive behavior end-to-end
        //      without an extra hook.
        //
        // Fast-path: short-circuit when no class has declared `exclusive = True`
        // (the common case). A single atomic load — no GIL, no registry scan —
        // off the cached flag set at registration time. Avoids both the
        // find_by_ids lookup and the class_name scan.
        let any_exclusive_class = self
            .ctx
            .any_exclusive_class
            .load(std::sync::atomic::Ordering::Relaxed);
        let jobs = if any_exclusive_class && !jobs.is_empty() {
            self.apply_exclusive_sieve(jobs).await
        } else {
            jobs
        };

        trace!("elpased: {:?}", timer.elapsed());
        Ok(jobs)
    }

    /// Detect the first exclusive-flagged claimed row in `batch`, set
    /// `exclusive_active`, and release every other row back to ready. Returns
    /// either the unchanged `batch` (no exclusive found) or a single-row
    /// vector containing just the exclusive.
    ///
    /// `release_claimed_batch` handles the per-row tx and removes the released
    /// rows' ledger entries; failures are stashed for the maintenance
    /// reconcile, mirroring how channel-full and post-claim DB errors are
    /// handled.
    async fn apply_exclusive_sieve(
        &self,
        batch: Vec<quebec_claimed_executions::Model>,
    ) -> Vec<quebec_claimed_executions::Model> {
        // Look up class_name for each claimed row. Cheap one-shot batch read.
        let job_ids: Vec<i64> = batch.iter().map(|r| r.job_id).collect();
        let table_config = self.ctx.table_config.clone();
        let Ok(db) = self.ctx.get_db().await else {
            // No DB connection: cannot inspect class_names, so cannot apply
            // the sieve. Return the unchanged batch — worst case is a exclusive
            // job running concurrently with siblings, which is at most the
            // pre-feature behavior. Logged via the outer claim_jobs path.
            return batch;
        };
        let jobs_lookup = query_builder::jobs::find_by_ids(db.as_ref(), &table_config, job_ids)
            .await
            .ok();
        let job_map: std::collections::HashMap<i64, String> = match jobs_lookup {
            Some(jobs) => jobs.into_iter().map(|j| (j.id, j.class_name)).collect(),
            None => return batch,
        };

        let exclusive_idx = batch.iter().position(|row| {
            job_map
                .get(&row.job_id)
                .and_then(|class_name| {
                    Python::attach(|_py| {
                        self.ctx.get_runnable(class_name).ok().map(|r| r.exclusive)
                    })
                })
                .unwrap_or(false)
        });

        let Some(idx) = exclusive_idx else {
            return batch;
        };

        let mut kept: Vec<quebec_claimed_executions::Model> = Vec::with_capacity(1);
        let mut to_release: Vec<quebec_claimed_executions::Model> = Vec::new();
        for (i, row) in batch.into_iter().enumerate() {
            if i == idx {
                kept.push(row);
            } else {
                to_release.push(row);
            }
        }

        // Take ownership BEFORE releasing siblings so a concurrent
        // process_available_jobs poll sees the gate even if it interleaves
        // with the release calls. The owner is the exclusive's claimed id;
        // any later clear is a CAS that only succeeds for that same id, so
        // a stale Execution drop cannot wipe out a newer exclusive.
        let exclusive_id = kept
            .first()
            .map(|row| row.id)
            .expect("kept contains exactly one exclusive row");
        self.ctx
            .exclusive_owner
            .store(exclusive_id, std::sync::atomic::Ordering::SeqCst);

        if !to_release.is_empty() {
            let failed = Self::release_claimed_batch(&self.ctx, &to_release).await;
            if !failed.is_empty() {
                self.stash_dispatch_retry(failed).await;
            }
        }

        kept
    }

    /// Check if this worker should handle the notify message for the given queue.
    ///
    /// Current producers emit the queue name as a plain string. Older releases
    /// (and any third-party publisher) emitted `{"queue":"...","event":"..."}`
    /// JSON; we still accept that shape transparently so a mid-upgrade fleet
    /// keeps working.
    fn should_handle_notify(&self, msg: &str) -> bool {
        let queue_name = if msg.starts_with('{') {
            match serde_json::from_str::<crate::notify::NotifyMessage>(msg) {
                Ok(m) => m.queue,
                Err(e) => {
                    warn!("Failed to parse legacy JSON NOTIFY '{}': {}", msg, e);
                    return true; // best-effort: process anyway
                }
            }
        } else {
            msg.to_string()
        };

        trace!("Received NOTIFY for queue: {}", queue_name);

        let Some(ref queues) = self.ctx.worker_queues else {
            return true; // No queue config, process all queues
        };

        if queues.is_all() {
            return true;
        }

        let exact = queues.exact_names();
        let wildcards = queues.wildcard_prefixes();

        exact.contains(&queue_name)
            || wildcards
                .iter()
                .any(|prefix| queue_name.starts_with(prefix))
    }

    /// Receive buffered notifications before disabling a closed listener.
    /// Waiting here leaves polling, heartbeat and shutdown branches active.
    async fn receive_notify(
        notify_rx: &mut Option<tokio::sync::mpsc::Receiver<String>>,
    ) -> Option<String> {
        if let Some(rx) = notify_rx.as_mut() {
            if let Some(message) = rx.recv().await {
                return Some(message);
            }
            // LISTEN exhausted its retry budget and dropped the sender.
            // Leaving the closed receiver installed would make this select
            // branch immediately ready on every iteration and spin the CPU.
            *notify_rx = None;
            warn!("LISTEN channel closed; falling back to polling");
        }
        std::future::pending().await
    }

    /// Drain pending notify messages from the channel, return count drained
    fn drain_pending_notifies(
        notify_rx: &mut Option<tokio::sync::mpsc::Receiver<String>>,
    ) -> usize {
        let mut count = 0;
        while let Some(rx) = notify_rx.as_mut() {
            if rx.try_recv().is_err() {
                break;
            }
            count += 1;
        }
        count
    }

    /// Fail all orphaned claimed executions (jobs claimed by non-existent processes)
    /// Called at startup to clean up jobs left by crashed workers
    async fn fail_orphaned_executions(&self) -> Result<usize> {
        let db = self.ctx.get_db().await?;
        let table_config = self.ctx.table_config.clone();

        let orphaned =
            query_builder::claimed_executions::find_orphaned(db.as_ref(), &table_config).await?;

        if orphaned.is_empty() {
            return Ok(0);
        }

        let count = orphaned.len();
        info!(
            "Found {} orphaned claimed execution(s) from crashed workers, marking as failed",
            count
        );

        let mut reclaimed = 0usize;
        for execution in orphaned {
            let job_id = execution.job_id;
            let execution_id = execution.id;
            let process_id = execution.process_id;

            // Per-row best-effort: a failure here (e.g. an experimental
            // queue-slot release error) must not abort the sweep of the
            // remaining orphaned rows. The crash-recovery path is the last
            // line of defense, so one bad row is logged and skipped, left for
            // the next sweep tick / another process to retry, instead of
            // propagating and leaving every other orphan un-reclaimed.
            let result = Self::fail_claimed(
                &self.ctx,
                db.as_ref(),
                job_id,
                execution_id,
                "Process crashed or was killed before job completion",
            )
            .await;

            match result {
                Ok((true, released)) => {
                    // A claim taken through this instance before the worker
                    // registered (e.g. a discarded `drain_one`) left a
                    // `Dispatched` entry with no process behind it. The row is
                    // gone now, so drop the entry too, or it holds one of this
                    // worker's threads forever in `ledger_active_count`.
                    self.ctx.ledger_remove(execution_id);
                    crate::core::finish_released_batches(&self.ctx, db.as_ref(), released).await;
                    reclaimed += 1;
                    debug!(
                        "Marked orphaned job {} as failed (was claimed by process {:?})",
                        job_id, process_id
                    );
                }
                Ok((false, _)) => {}
                Err(e) => {
                    warn!(
                        "Failed to reclaim orphaned execution {} (job {}, claimed by process {:?}): {:?}; leaving it for a later sweep",
                        execution_id, job_id, process_id, e
                    );
                }
            }
        }

        Ok(reclaimed)
    }

    /// Prune dead processes and fail their claimed executions
    /// Called periodically to clean up stale processes
    async fn prune_dead_processes(&self, exclude_process_id: Option<i64>) -> Result<usize> {
        let db = self.ctx.get_db().await?;
        let table_config = self.ctx.table_config.clone();

        // Processes with heartbeat older than this are considered dead
        let threshold = chrono::Utc::now().naive_utc()
            - chrono::Duration::from_std(self.ctx.process_alive_threshold)
                .map_err(|e| QuebecError::Other(e.into()))?;

        let stale_processes = query_builder::processes::find_prunable(
            db.as_ref(),
            &table_config,
            threshold,
            exclude_process_id,
            self.ctx.use_skip_locked,
        )
        .await?;

        if stale_processes.is_empty() {
            return Ok(0);
        }

        let count = stale_processes.len();
        info!(
            "Found {} stale process(es) (no heartbeat since {}), pruning",
            count, threshold
        );

        // Per-row AND per-process best-effort. We deliberately trade the old
        // single-transaction atomicity (fail-all-rows + prune as one unit) for
        // best-effort cleanup backed by the orphan-sweep: each row's
        // `fail_claimed_execution` runs in its OWN small transaction so a single
        // row's failure (e.g. an experimental queue-slot release error) rolls
        // back only that row, not its siblings or the process prune. The process
        // row is pruned regardless of whether some rows failed — once the row is
        // gone, `fail_orphaned_executions` (which matches claimed rows whose
        // process row no longer exists) becomes the safety net that reclaims the
        // leftovers. A failure pruning one process is logged and skipped so it
        // does not block pruning the remaining stale processes.
        let mut pruned = 0usize;
        for process in stale_processes {
            let process_id = process.id;
            let process_pid = process.pid;
            let process_hostname = process.hostname.clone();
            let error_msg = serde_json::json!({
                "exception_class": "ProcessPrunedError",
                "message": format!(
                    "Worker process {process_id} (pid={process_pid}, host={process_hostname:?}) stopped responding"
                ),
                "backtrace": Vec::<String>::new(),
            })
            .to_string();

            let claimed = match query_builder::claimed_executions::find_by_process_id(
                db.as_ref(),
                &table_config,
                process_id,
            )
            .await
            {
                Ok(claimed) => claimed,
                Err(e) => {
                    warn!(
                        "Failed to list claimed jobs for stale process {} (pid={}, host={:?}): {:?}; skipping this process for now",
                        process_id, process_pid, process_hostname, e
                    );
                    continue;
                }
            };

            let mut failed = 0u64;
            for execution in &claimed {
                let job_id = execution.job_id;
                let execution_id = execution.id;
                let result =
                    Self::fail_claimed(&self.ctx, db.as_ref(), job_id, execution_id, &error_msg)
                        .await;

                match result {
                    Ok((true, released)) => {
                        crate::core::finish_released_batches(&self.ctx, db.as_ref(), released)
                            .await;
                        failed += 1
                    }
                    Ok((false, _)) => {}
                    Err(e) => warn!(
                        "Failed to fail claimed execution {} (job {}) for stale process {}: {:?}; leaving it for the orphan-sweep",
                        execution_id, job_id, process_id, e
                    ),
                }
            }

            // Prune the process row even if some rows failed: this hands the
            // leftovers to the orphan-sweep.
            if let Err(e) =
                query_builder::processes::prune(db.as_ref(), &table_config, process_id).await
            {
                warn!(
                    "Failed to prune stale process {} (pid={}, host={:?}): {:?}; will retry next tick",
                    process_id, process_pid, process_hostname, e
                );
                continue;
            }

            pruned += 1;
            warn!(
                "Pruned stale process {} (pid={}, host={:?}), failed {} of {} claimed job(s)",
                process_id,
                process_pid,
                process_hostname,
                failed,
                claimed.len()
            );
        }

        Ok(pruned)
    }

    /// Clear finished jobs older than the configured threshold.
    /// Called periodically to clean up completed jobs, in a task of its own
    /// (see `spawn_cleanup`). Returns the total number of jobs deleted.
    async fn clear_finished_jobs(ctx: Arc<AppContext>) -> Result<u64> {
        // Skip if preserve_finished_jobs is false (jobs are deleted immediately after completion)
        if !ctx.preserve_finished_jobs {
            return Ok(0);
        }

        let db = ctx.get_db().await?;
        let table_config = ctx.table_config.clone();
        let batch_size = ctx.cleanup_batch_size;
        let clear_after = ctx.clear_finished_jobs_after;
        let graceful_shutdown = ctx.graceful_shutdown.clone();

        // Calculate the cutoff timestamp
        let finished_before = chrono::Utc::now().naive_utc()
            - chrono::Duration::from_std(clear_after).map_err(|e| {
                QuebecError::validation(format!("Invalid clear_finished_jobs_after duration: {e}"))
            })?;

        let mut total_deleted: u64 = 0;

        // Loop: delete batch → sleep → repeat until 0 deleted or shutdown requested
        loop {
            // Check for graceful shutdown between batches
            if graceful_shutdown.is_cancelled() {
                debug!("Clear finished jobs interrupted by shutdown");
                break;
            }

            let deleted = query_builder::jobs::delete_finished_before(
                db.as_ref(),
                &table_config,
                finished_before,
                batch_size,
            )
            .await?;

            total_deleted += deleted;

            if deleted == 0 {
                break;
            }

            debug!(
                "Cleared {} finished job(s) (total: {})",
                deleted, total_deleted
            );

            if deleted < batch_size {
                continue;
            }

            // Sleep briefly between batches to reduce database pressure
            if !pause_unless_shutdown(&graceful_shutdown).await {
                break;
            }
        }

        if total_deleted > 0 {
            info!(
                "Cleared {} finished job(s) older than {:?}",
                total_deleted, clear_after
            );
        }

        // Succeeded batches age out on the same schedule; failed ones are kept.
        if ctx.ensure_batches(db.as_ref()).await {
            let mut batches_deleted = 0u64;
            while !graceful_shutdown.is_cancelled() {
                let deleted = query_builder::batches::delete_finished_before(
                    db.as_ref(),
                    &table_config,
                    finished_before,
                    batch_size,
                )
                .await?;
                batches_deleted += deleted;
                if deleted == 0 {
                    break;
                }
                if deleted < batch_size {
                    continue;
                }
                if !pause_unless_shutdown(&graceful_shutdown).await {
                    break;
                }
            }
            if batches_deleted > 0 {
                info!(
                    "Cleared {} finished batch(es) older than {:?}",
                    batches_deleted, clear_after
                );
            }
        }

        Ok(total_deleted)
    }

    /// Wait for a running cleanup to stop, at most `wait`, then abort it, so
    /// it doesn't outlive the worker's loop.
    async fn stop_cleanup(task: Option<tokio::task::JoinHandle<()>>, wait: std::time::Duration) {
        let Some(mut task) = task else { return };
        if tokio::time::timeout(wait, &mut task).await.is_err() {
            task.abort();
            debug!("Aborted finished-job cleanup still running at shutdown");
        }
    }

    /// Clear finished jobs in a task of its own, so a long backlog doesn't
    /// hold up claiming, heartbeats or shutdown in the main loop. Skips the
    /// tick while the previous run is still going.
    fn spawn_cleanup(&self, running: &mut Option<tokio::task::JoinHandle<()>>) {
        if running.as_ref().is_some_and(|task| !task.is_finished()) {
            debug!("Previous finished-job cleanup still running; skipping this tick");
            return;
        }
        let ctx = self.ctx.clone();
        *running = Some(tokio::spawn(
            async move {
                if let Err(e) = Self::clear_finished_jobs(ctx).await {
                    warn!("Failed to clear finished jobs: {}", e);
                }
            }
            .in_current_span(),
        ));
    }

    /// Release claimed executions for a process back to ready state during
    /// graceful shutdown. Releases jobs that have not started running — those
    /// still sitting in the dispatch channel — so the dispatcher can re-claim
    /// them immediately. Jobs that have been handed to the Python side (tracked
    /// as `ClaimState::InFlight` in `ctx.claim_ledger`) are skipped, as are jobs
    /// that already executed but whose claimed-row cleanup failed
    /// (`ClaimState::CleanupPending`) — releasing either would let a neighbour
    /// run an in-flight or already-finished job a second time. The shutdown
    /// drain waits for the ledger to empty first, so in normal shutdown there
    /// are none left here.
    /// Any that remain (the drain hit `shutdown_timeout`) are left in
    /// `claimed_executions` rather than released, because releasing a job whose
    /// perform thread is still running would let a neighbour run it a second
    /// time; those leftovers are reclaimed by the supervisor's orphan sweep or a
    /// restarting worker's `fail_orphaned_executions` (both match claims whose
    /// process row no longer exists — `prune_dead_processes`, which only finds
    /// stale-but-present rows, would miss them since this process deletes its
    /// own row right after).
    /// Unlike fail_orphaned_executions, this does NOT mark jobs as failed.
    /// Matches Solid Queue's Process::Executor#after_destroy :release_all_claimed_executions.
    async fn release_all_claimed_executions(&self, process_id: i64) -> Result<usize> {
        let db = self.ctx.get_db().await?;
        let table_config = self.ctx.table_config.clone();

        let claimed = query_builder::claimed_executions::find_by_process_id(
            db.as_ref(),
            &table_config,
            process_id,
        )
        .await?;

        // Release is ledger-authoritative: requeue ONLY rows the ledger still
        // records as `Dispatched` (claimed, queued, never performed). Skip
        // everything else:
        //   * `InFlight` — the drain above waits for it to finish;
        //   * `CleanupPending` — already executed; requeuing would double-run it;
        //   * no ledger entry — error / `Execution::Drop` residue, NOT a live
        //     Dispatched claim (`claim_jobs` records every claim as `Dispatched`,
        //     so a missing entry means some path already removed it). Requeuing a
        //     missing-entry row is the duplicate-run hazard where an
        //     executed-but-cleanup-failed claim lost its ledger entry. Leave it
        //     claimed for the DB orphan-sweep, which reclaims it once `on_stop`
        //     deletes this process's row.
        // This mirrors `should_drain_exit`'s ledger-authoritative gate.
        // `ledger_snapshot` recovers from poisoning rather than treating the
        // ledger as empty (which would skip a genuine Dispatched claim).
        let ledger = self.ctx.ledger_snapshot();
        let claimed: Vec<_> = claimed
            .into_iter()
            .filter(|execution| {
                matches!(
                    ledger.get(&execution.id),
                    Some(crate::context::ClaimState::Dispatched)
                )
            })
            .collect();

        if claimed.is_empty() {
            return Ok(0);
        }

        let total = claimed.len();
        info!("Releasing {} claimed job(s) back to ready state", total);

        let mut released = 0usize;
        for execution in claimed {
            let ctx = self.ctx.clone();
            let job_id = execution.job_id;
            let execution_id = execution.id;

            // The snapshot above can be stale by now: an Execution handed out
            // by drain_one/drain_batch may have started meanwhile. Take the
            // claim over under the ledger lock first; the loser of that race
            // leaves it alone, so the job never both runs here and goes back
            // to ready for another worker.
            if !self.ctx.ledger_take_dispatched(execution_id) {
                continue;
            }

            let result = db
                .transaction::<_, bool, DbErr>(|txn| {
                    let ctx = ctx.clone();
                    Box::pin(async move {
                        // Bypass class-level concurrency limits: the job
                        // already holds the class-level semaphore slot from
                        // when it was dispatched. Put it back to ready
                        // directly so the dispatcher can re-claim it without
                        // re-acquiring. Matches Solid Queue's
                        // `dispatch_bypassing_concurrency_limits`.
                        Worker::requeue_claimed(&ctx, txn, job_id, execution_id).await
                    })
                })
                .await;

            // Per-row best-effort: a failure here must not abort the release of
            // the remaining rows. A row left claimed is recovered later by the
            // orphan sweep / restarting worker's `fail_orphaned_executions`,
            // whereas aborting would orphan every still-claimed row once
            // `on_stop` deletes this process's row.
            match result {
                Ok(requeued) => {
                    if requeued {
                        released += 1;
                        debug!("Released job {} back to ready state", job_id);
                    }
                    // Claim gone (requeued or finalized elsewhere): drop the ledger entry so
                    // close()/test-hook paths don't leak (the real
                    // graceful_shutdown exits the process, but those paths
                    // keep running). Also CAS-clear exclusive ownership in case
                    // the released row was an unowned exclusive sieve leftover.
                    self.ctx.ledger_remove(execution_id);
                    self.ctx.clear_exclusive_owner_if(execution_id);
                }
                Err(e) => {
                    warn!(
                        "Failed to release claimed execution {} (job {}) on shutdown: {:?}; leaving it claimed for recovery",
                        execution_id, job_id, e
                    );
                    // Do not restore `Dispatched`: an error does not prove the
                    // requeue rolled back (a lost commit ack leaves the job
                    // ready for another worker), so the old handle must stay
                    // unable to `begin()`. A claim that really survived is
                    // reclaimed by the orphan sweep like any missing-entry row.
                }
            }
        }

        Ok(released)
    }

    /// Put a claimed execution's job back to ready, if the claim still exists
    /// (Solid Queue's `ClaimedExecution#release`, guarded by
    /// `unless_already_finalized`). The claimed-row delete comes first and is
    /// the ownership gate: if a recovery path already failed the job and
    /// removed the claim, the job must not also go back to ready, or it would
    /// be both failed and run again.
    ///
    /// Returns whether the job went back to ready. Either way the claim is
    /// gone afterwards.
    async fn requeue_claimed<C>(
        ctx: &Arc<AppContext>,
        txn: &C,
        job_id: i64,
        execution_id: i64,
    ) -> std::result::Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_config = &ctx.table_config;
        if query_builder::claimed_executions::delete_by_id(txn, table_config, execution_id).await?
            == 0
        {
            debug!(
                "Claimed execution {} (job {}) already finalized, not requeuing",
                execution_id, job_id
            );
            return Ok(false);
        }
        let Some(job) = query_builder::jobs::find_by_id(txn, table_config, job_id).await? else {
            warn!(
                "Job {} not found, dropping claimed execution {}",
                job_id, execution_id
            );
            return Ok(false);
        };
        query_builder::ready_executions::insert(
            txn,
            table_config,
            job.id,
            &job.queue_name,
            job.priority,
        )
        .await?;
        // EXPERIMENTAL queue-level slot was acquired at claim time and must be
        // released here — the next worker that re-claims this job will
        // re-acquire.
        Worker::release_queue_slot(ctx, txn, table_config, &job.queue_name).await?;
        Ok(true)
    }

    /// Release a batch of claimed executions back to ready state (best-effort).
    /// Used when a transient error prevents dispatching claimed jobs to worker
    /// threads.
    ///
    /// For each row that requeues successfully, its ledger entry is removed
    /// (the claim no longer exists, so it must not count against the in-flight
    /// limit or block drain). Returns the rows that FAILED to requeue (e.g. DB
    /// down) so the caller can stash them for a later retry; their ledger
    /// entries are left intact (still `Dispatched`) until they succeed.
    async fn release_claimed_batch(
        ctx: &Arc<AppContext>,
        claimed: &[quebec_claimed_executions::Model],
    ) -> Vec<quebec_claimed_executions::Model> {
        let Ok(db) = ctx.get_db().await.inspect_err(|e| {
            warn!("Failed to get DB for release_claimed_batch: {:?}", e);
        }) else {
            // No DB connection: nothing could be released, all rows fail.
            return claimed.to_vec();
        };
        let mut failed: Vec<quebec_claimed_executions::Model> = Vec::new();
        let mut requeued = 0usize;
        for row in claimed {
            let ctx = ctx.clone();
            let job_id = row.job_id;
            let execution_id = row.id;
            match db
                .transaction::<_, bool, DbErr>(|txn| {
                    let ctx = ctx.clone();
                    Box::pin(async move {
                        Worker::requeue_claimed(&ctx, txn, job_id, execution_id).await
                    })
                })
                .await
            {
                Err(e) => {
                    warn!(
                        "Failed to release claimed execution {} back to ready: {:?}",
                        execution_id, e
                    );
                    failed.push(row.clone());
                    continue;
                }
                Ok(true) => requeued += 1,
                Ok(false) => {}
            }
            // Requeued or finalized elsewhere: the claim is gone, drop it from
            // the ledger so it stops counting against in-flight / blocking
            // drain exit.
            ctx.ledger_remove(execution_id);
            // CAS-clear exclusive ownership: if this row was the exclusive
            // sieve's kept row (e.g. find_by_ids failure released it
            // pre-dispatch), release the seat. CAS so non-exclusive rows and
            // rows from older exclusives are no-ops.
            ctx.clear_exclusive_owner_if(execution_id);
        }
        if !claimed.is_empty() {
            info!(
                "Released {}/{} claimed execution(s) back to ready state",
                requeued,
                claimed.len()
            );
        }
        failed
    }

    /// Append rows that failed to requeue to the worker-local retry set so the
    /// maintenance tick can retry them. No-op for an empty list.
    async fn stash_dispatch_retry(&self, failed: Vec<quebec_claimed_executions::Model>) {
        if failed.is_empty() {
            return;
        }
        warn!(
            "Stashing {} claimed execution(s) for dispatch-failure retry",
            failed.len()
        );
        self.dispatch_retry.lock().await.extend(failed);
    }

    /// Retry requeuing the residual claimed rows that earlier failed to release
    /// (their dispatch failed AND the requeue failed). Drains the retry set,
    /// retries `release_claimed_batch` (which removes the ledger entry for each
    /// row that now succeeds), and puts the still-failing rows back for the next
    /// tick. Called from the maintenance tick of `run_main_loop` next to
    /// `prune_dead_processes`. Only touches rows that genuinely failed to
    /// requeue — normal in-channel `Dispatched` rows never enter this path.
    async fn reconcile_dispatch_retry(&self, ctx: &Arc<AppContext>) {
        let pending: Vec<quebec_claimed_executions::Model> = {
            let mut guard = self.dispatch_retry.lock().await;
            if guard.is_empty() {
                return;
            }
            std::mem::take(&mut *guard)
        };
        let count = pending.len();
        debug!("Reconciling {} dispatch-failure residual(s)", count);
        let still_failed = Self::release_claimed_batch(ctx, &pending).await;
        if !still_failed.is_empty() {
            warn!(
                "{}/{} dispatch-failure residual(s) still could not be requeued; \
                 will retry next maintenance tick",
                still_failed.len(),
                count
            );
            self.dispatch_retry.lock().await.extend(still_failed);
        }
    }

    /// Maximum emergency-cleanup retries processed per periodic maintenance
    /// tick so a large backlog cannot starve the main loop's heartbeat timer.
    const CLEANUP_RETRY_MAX_PER_TICK: usize = 50;

    /// Retry failing already-executed claims whose `after_executed` AND
    /// emergency `fail_claimed` both failed (e.g. `failed_executions` was
    /// unwritable). Preserving the `claimed_executions` row instead of
    /// deleting it keeps the job recoverable; this reconcile finishes
    /// recording the failure and releasing batch/queue state as soon as the
    /// database recovers, without waiting for the worker process to restart.
    ///
    /// Both `max_items` and `time_budget` bound how much work a single call
    /// performs, checked strictly **between** items — never by cancelling an
    /// in-flight `fail_claimed()` future mid-way (which could drop post-commit
    /// semaphore release or `finish_released_batches` after the transaction
    /// already committed). Unprocessed items are re-queued ahead of items that
    /// failed in this tick (round-robin FIFO) so persistent failures at the
    /// head of the queue cannot starve healthy items behind them.
    async fn reconcile_cleanup_retry(
        &self,
        ctx: &Arc<AppContext>,
        max_items: Option<usize>,
        time_budget: Option<std::time::Duration>,
    ) {
        let pending = ctx.take_cleanup_retries_up_to(max_items);
        if pending.is_empty() {
            return;
        }

        let deadline = time_budget.map(|b| tokio::time::Instant::now() + b);
        let db = match deadline {
            Some(dl) => {
                let remaining = dl.saturating_duration_since(tokio::time::Instant::now());
                match tokio::time::timeout(remaining, ctx.get_db()).await {
                    Ok(Ok(db)) => Some(db),
                    Ok(Err(e)) => {
                        warn!(
                            "Failed to get DB for emergency cleanup reconcile ({} pending): {:?}",
                            pending.len(),
                            e
                        );
                        None
                    }
                    Err(_) => {
                        warn!(
                            "Timed out acquiring DB for emergency cleanup reconcile ({} pending)",
                            pending.len()
                        );
                        None
                    }
                }
            }
            None => ctx
                .get_db()
                .await
                .inspect_err(|e| {
                    warn!(
                        "Failed to get DB for emergency cleanup reconcile ({} pending): {:?}",
                        pending.len(),
                        e
                    );
                })
                .ok(),
        };
        let Some(db) = db else {
            ctx.requeue_cleanup_retries_front(pending);
            return;
        };

        let count = pending.len();
        debug!("Reconciling {} emergency-cleanup residual(s)", count);
        let mut failed_this_tick = Vec::new();
        let mut remaining_in_batch = Vec::new();
        let mut iter = pending.into_iter();
        while let Some((job_id, claimed_id)) = iter.next() {
            // Check the time budget BEFORE starting the next item; never cancel
            // an already-started `fail_claimed` whose transaction may already
            // have committed and still needs `unblock_after_commit` +
            // `finish_released_batches`.
            if let Some(dl) = deadline {
                if tokio::time::Instant::now() >= dl {
                    remaining_in_batch.push((job_id, claimed_id));
                    remaining_in_batch.extend(iter);
                    warn!(
                        "Emergency cleanup reconcile reached time budget; deferring {} residual(s)",
                        remaining_in_batch.len()
                    );
                    break;
                }
            }

            match Self::fail_claimed(
                ctx,
                db.as_ref(),
                job_id,
                claimed_id,
                "Emergency cleanup: after_executed transaction failed after all retries",
            )
            .await
            {
                Ok((_, released)) => {
                    crate::core::finish_released_batches(ctx, db.as_ref(), released).await;
                    ctx.ledger_remove(claimed_id);
                }
                Err(e) => {
                    warn!(
                        "Emergency cleanup reconcile still failed for job {} (claimed_execution {}): {:?}; will retry next maintenance tick",
                        job_id, claimed_id, e
                    );
                    failed_this_tick.push((job_id, claimed_id));
                }
            }
        }

        // Unprocessed items (stopped by time budget) go back to the FRONT so
        // they stay ahead of concurrent arrivals; items that failed this tick
        // rotate to the BACK (round-robin FIFO, no starvation).
        ctx.requeue_cleanup_retries_front(remaining_in_batch);
        for (job_id, claimed_id) in &failed_this_tick {
            ctx.record_cleanup_retry(*job_id, *claimed_id);
        }

        if !failed_this_tick.is_empty() {
            warn!(
                "{}/{} emergency-cleanup residual(s) still failed; will retry next maintenance tick",
                failed_this_tick.len(),
                count
            );
        }
    }

    /// Delete a claimed execution record without writing to failed_executions.
    /// Used when the job record itself is already gone (FK would prevent insert).
    async fn delete_claimed_by_id(ctx: &Arc<AppContext>, execution_id: i64) {
        // CAS-clear exclusive ownership on any path that abandons the row.
        // Idempotent and free for non-exclusive rows (compare fails). Done up
        // front so even the "no DB" early-return path frees the seat.
        ctx.clear_exclusive_owner_if(execution_id);
        let Ok(db) = ctx.get_db().await.inspect_err(|e| {
            warn!("Failed to get DB for delete_claimed_by_id: {:?}", e);
        }) else {
            // Terminal row: hand off the residual claim to the DB orphan-sweep
            // and stop tracking it locally so it can't block drain forever.
            ctx.ledger_remove(execution_id);
            return;
        };
        let table_config = ctx.table_config.clone();
        match query_builder::claimed_executions::delete_by_id(
            db.as_ref(),
            &table_config,
            execution_id,
        )
        .await
        {
            Ok(_) => {
                // Claim row gone: drop the ledger entry so it stops counting
                // against in-flight / blocking drain exit.
                ctx.ledger_remove(execution_id);
            }
            Err(e) => {
                warn!(
                    "Failed to delete orphaned claimed execution {}: {:?}",
                    execution_id, e
                );
                // Delete failed: leave the residual claimed row for the DB
                // orphan-sweep, but drop the ledger entry so it stops blocking
                // drain. This row is terminal and must never be requeued.
                ctx.ledger_remove(execution_id);
            }
        }
    }

    /// Fail a claimed execution by ID (best-effort). Acquires its own DB connection.
    async fn fail_claimed_by_id(
        ctx: &Arc<AppContext>,
        execution_id: i64,
        job_id: i64,
        error_msg: &str,
    ) {
        // CAS-clear exclusive ownership: covers the runnable-lookup-failure
        // path in process_available_jobs (which calls this on the
        // sieved-but-undispatchable kept exclusive). No-op for non-exclusive
        // rows.
        ctx.clear_exclusive_owner_if(execution_id);
        let Ok(db) = ctx.get_db().await.inspect_err(|e| {
            warn!("Failed to get DB for fail_claimed_by_id: {:?}", e);
        }) else {
            // Terminal row: hand off the residual claim to the DB orphan-sweep
            // and stop tracking it locally so it can't block drain forever.
            ctx.ledger_remove(execution_id);
            return;
        };
        match Self::fail_claimed(ctx, db.as_ref(), job_id, execution_id, error_msg).await {
            Ok((_, released)) => {
                crate::core::finish_released_batches(&ctx, db.as_ref(), released).await;
                // Claim row failed + deleted: drop the ledger entry so it stops
                // counting against in-flight / blocking drain exit.
                ctx.ledger_remove(execution_id);
            }
            Err(e) => {
                warn!(
                    "Failed to clean up claimed execution {}: {:?}",
                    execution_id, e
                );
                // Transaction failed: leave the residual claimed row for the DB
                // orphan-sweep, but drop the ledger entry so it stops blocking
                // drain. This row is terminal (unregistered runnable) and must
                // never be requeued.
                ctx.ledger_remove(execution_id);
            }
        }
    }

    /// Fail a single claimed execution, if it still exists. The delete is the
    /// ownership gate: a concurrent recovery that finds no row must not release
    /// its queue slot or semaphore a second time.
    ///
    /// Returns whether this call owned it, the batch the job belonged to (for
    /// a completion check once the caller's transaction has committed), and
    /// the job, whose concurrency slot the owner gives back after commit (see
    /// [`Self::fail_claimed`]).
    pub(crate) async fn fail_claimed_execution<C>(
        ctx: &Arc<AppContext>,
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        execution_id: i64,
        error_msg: &str,
    ) -> std::result::Result<(bool, Option<i64>, Option<quebec_jobs::Model>), DbErr>
    where
        C: ConnectionTrait,
    {
        if query_builder::claimed_executions::delete_by_id(db, table_config, execution_id).await?
            == 0
        {
            return Ok((false, None, None));
        }
        query_builder::failed_executions::insert(db, table_config, job_id, Some(error_msg)).await?;
        let released_batch = crate::batch::release_job(ctx, db, job_id).await?;
        let job = query_builder::jobs::find_by_id(db, table_config, job_id).await?;
        // EXPERIMENTAL: the queue-level slot belongs to the claim, so it goes
        // with it, even when the job has no class-level concurrency_key.
        if let Some(job) = &job {
            Self::release_queue_slot(ctx, db, table_config, &job.queue_name).await?;
        }
        Ok((true, released_batch, job))
    }

    /// Fail a claimed execution in its own transaction (see
    /// [`Self::fail_claimed_execution`]) and, if this call owned it, give the
    /// job's concurrency slot back afterwards, like Solid Queue's
    /// `ClaimedExecution#failed_with` → `finalize`.
    pub(crate) async fn fail_claimed(
        ctx: &Arc<AppContext>,
        db: &DatabaseConnection,
        job_id: i64,
        execution_id: i64,
        error_msg: &str,
    ) -> std::result::Result<(bool, Option<i64>), DbErr> {
        let (owned, released_batch, job) = {
            let ctx = ctx.clone();
            let error_msg = error_msg.to_string();
            db.transaction::<_, _, DbErr>(|txn| {
                Box::pin(async move {
                    Self::fail_claimed_execution(
                        &ctx,
                        txn,
                        &ctx.table_config,
                        job_id,
                        execution_id,
                        &error_msg,
                    )
                    .await
                })
            })
            .await
            .map_err(crate::dispatcher::flatten_txn_err)?
        };
        if let Some(job) = job {
            Self::unblock_after_commit(ctx, db, &job).await;
        }
        Ok((owned, released_batch))
    }

    /// Give `job`'s concurrency slot back, then release the next blocked job,
    /// after the job's outcome has committed (Solid Queue's
    /// `unblock_next_blocked_job`: `Semaphore.signal`, then
    /// `BlockedExecution.release_one`, run outside `finalize`).
    ///
    /// The slot goes back in an autocommitted statement, as Solid Queue's
    /// `update_all`, not an explicit transaction: the semaphore row is the
    /// hottest row under concurrency limits, and BEGIN/UPDATE/COMMIT kept it
    /// locked across two more client round trips while other jobs of the key
    /// queued on it. Only a legacy release by key, which takes two
    /// statements, keeps its transaction. The next blocked job is released
    /// in a transaction of its own.
    ///
    /// Releasing the blocked job while still holding the semaphore row would
    /// lock the two rows in the reverse of `qc.unblock` and the dispatcher
    /// (blocked row, then semaphore), which deadlocks when the blocked-row
    /// lock waits instead of skipping (`use_skip_locked = false`).
    ///
    /// Only the caller that finalized the claim calls this, so the slot is
    /// given back once. A failure is logged: the job's outcome stands, the
    /// slot comes back when its semaphore expires, and the dispatcher's
    /// concurrency maintenance releases the blocked job.
    pub(crate) async fn unblock_after_commit(
        ctx: &Arc<AppContext>,
        db: &DatabaseConnection,
        job: &quebec_jobs::Model,
    ) {
        let Some(key) = job.concurrency_key.as_deref().filter(|k| !k.is_empty()) else {
            return;
        };
        // A job enqueued before semaphore ids were recorded releases by key
        // in two statements: increment, then, if that missed, refresh
        // `expires_at`. Keep those in one transaction so that on SQLite no
        // other writer can recreate the key's semaphore in between and have
        // its expiry overwritten. Releases by id are one statement and
        // autocommit.
        let legacy = matches!(
            crate::concurrency_lock::ConcurrencyLock::read(job.arguments.as_deref()),
            crate::concurrency_lock::ConcurrencyLock::NotRecorded
        );
        let released = if legacy {
            let (txn_ctx, txn_job) = (ctx.clone(), job.clone());
            db.transaction::<_, bool, DbErr>(|txn| {
                Box::pin(
                    async move { Self::release_concurrency_slot(&txn_ctx, txn, &txn_job).await },
                )
            })
            .await
            .map_err(|e| match e {
                sea_orm::TransactionError::Connection(e)
                | sea_orm::TransactionError::Transaction(e) => e,
            })
        } else {
            Self::release_concurrency_slot(ctx, db, job).await
        };
        match released {
            Ok(true) => Self::release_next_blocked_job(ctx, db, key).await,
            Ok(false) => {}
            Err(e) => warn!(
                job_id = job.id,
                concurrency_key = key,
                "Failed to give back concurrency slot: {:?}; it frees up when its semaphore expires",
                e
            ),
        }
    }

    /// Release the next blocked job for `key` in a transaction of its own,
    /// after a slot on it was given back. A failure is logged and left to the
    /// dispatcher's concurrency maintenance.
    ///
    /// On MySQL the release's INSERT into ready_executions can deadlock with
    /// a claim's next-key locks on the same index under REPEATABLE READ.
    /// InnoDB then rolls the release back whole, so it is run again: left to
    /// maintenance, the key's blocked jobs would wait out
    /// `concurrency_maintenance_interval` (600s by default) with the slot
    /// free. Solid Queue raises here and waits for maintenance.
    async fn release_next_blocked_job(ctx: &Arc<AppContext>, db: &DatabaseConnection, key: &str) {
        let mut attempt = 0;
        loop {
            match crate::dispatcher::Dispatcher::release_one(db, ctx, key).await {
                Ok(_) => return,
                Err(e)
                    if attempt < crate::core::MYSQL_DEADLOCK_RETRIES
                        && crate::core::is_mysql_deadlock_error(&e) =>
                {
                    attempt += 1;
                    debug!(
                        attempt,
                        concurrency_key = key,
                        "Retrying release of the next blocked job after MySQL deadlock"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(10 * u64::from(attempt)))
                        .await;
                }
                Err(e) => {
                    warn!(
                        concurrency_key = key,
                        "Failed to release the next blocked job: {:?}", e
                    );
                    return;
                }
            }
        }
    }

    /// Give `job`'s concurrency slot back to the semaphore it came from.
    /// Runs in the caller's transaction; database errors propagate. Returns
    /// whether a slot was given back, in which case the caller releases the
    /// next blocked job once this transaction has committed (see
    /// [`Self::unblock_after_commit`]).
    pub(crate) async fn release_concurrency_slot<C>(
        ctx: &AppContext,
        db: &C,
        job: &quebec_jobs::Model,
    ) -> std::result::Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let Some(key) = job.concurrency_key.as_deref().filter(|k| !k.is_empty()) else {
            return Ok(false);
        };
        // Read plain fields without the GIL: the release below holds the
        // semaphore row lock until commit. A class that isn't registered here
        // falls back to limit 1; a recorded limit takes precedence anyway.
        let (limit, duration) = ctx
            .class_concurrency(&job.class_name)
            .map(|c| (c.limit, c.duration))
            .unwrap_or_else(|| (1, ctx.concurrency_period(None)));

        crate::concurrency_lock::release(db, &ctx.table_config, job, key, limit, duration).await
    }

    /// EXPERIMENTAL: attempt to acquire the `queue:<name>` semaphore at
    /// claim time. Returns `Ok(true)` when the queue has no override or
    /// the slot was acquired; `Ok(false)` when the queue is throttled and
    /// no slot is currently free.
    ///
    /// Run one candidate past the queue-concurrency and rate-limit gates.
    ///
    /// Keeps the slot bookkeeping — including handing back a slot taken just
    /// before the rate limiter routes the row away — in one place. On `Accept`
    /// the caller owns any acquired slot and must claim the row; the slot is
    /// released later by `after_executed`.
    async fn gate_candidate<C>(
        ctx: &Arc<AppContext>,
        txn: &C,
        table_config: &TableConfig,
        execution: &quebec_ready_executions::Model,
        queue_concurrency_enabled: bool,
        rate_limit_enabled: bool,
    ) -> std::result::Result<CandidateGate, DbErr>
    where
        C: ConnectionTrait,
    {
        let mut queue_slot_held = false;
        if queue_concurrency_enabled {
            if !Self::try_acquire_queue_slot(ctx, txn, table_config, &execution.queue_name).await? {
                return Ok(CandidateGate::QueueExhausted);
            }
            queue_slot_held = true;
        }

        if rate_limit_enabled {
            if let RateGateResult::Routed =
                Self::try_consume_rate_for_candidate(ctx, txn, table_config, execution).await?
            {
                // The row left ready_executions, so `after_executed` will never
                // fire for it — hand the slot back or it leaks until the TTL
                // sweep.
                if queue_slot_held {
                    Self::release_queue_slot(ctx, txn, table_config, &execution.queue_name).await?;
                }
                return Ok(CandidateGate::Dropped);
            }
        }

        Ok(CandidateGate::Accept)
    }

    /// Zero-overhead fast path when the override map is empty: a single
    /// `is_empty()` check returns immediately, skipping the per-queue
    /// HashMap lookup, hash, and async work.
    pub(crate) async fn try_acquire_queue_slot<C>(
        ctx: &Arc<AppContext>,
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> std::result::Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        if ctx.experimental_queue_concurrency.is_empty() {
            return Ok(true);
        }
        let Some(&limit) = ctx.experimental_queue_concurrency.get(queue_name) else {
            return Ok(true);
        };
        let duration = ctx.concurrency_period(None);
        // Queue slots are taken and given back by key: they are not a job's
        // concurrency slot and have no record on the job.
        crate::semaphore::acquire_semaphore(
            db,
            table_config,
            format!("queue:{}", queue_name),
            limit,
            duration,
        )
        .await
        .map(|semaphore_id| semaphore_id.is_some())
    }

    /// EXPERIMENTAL: release the `queue:<name>` semaphore. No-op when the
    /// queue isn't in the override map. Called from every code path that
    /// removes a row from `claimed_executions` (normal completion, requeue
    /// on graceful shutdown, dispatch failure batch release, orphan
    /// recovery) so the slot doesn't leak until the TTL sweep.
    ///
    /// Zero-overhead fast path when the override map is empty: a single
    /// `is_empty()` check returns immediately.
    pub(crate) async fn release_queue_slot<C>(
        ctx: &Arc<AppContext>,
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> std::result::Result<(), DbErr>
    where
        C: ConnectionTrait,
    {
        if ctx.experimental_queue_concurrency.is_empty() {
            return Ok(());
        }
        let Some(&limit) = ctx.experimental_queue_concurrency.get(queue_name) else {
            return Ok(());
        };
        let duration = ctx.concurrency_period(None);
        // Propagate failures: callers already `.await?` this helper. In-tx callers
        // (claim/throttle/cleanup paths) rely on the propagation to abort the
        // enclosing tx; the out-of-tx emergency cleanup caller relies on it to
        // route to its delete-only fallback. Silently swallowing the DbErr would
        // leave the slot accounted as held in `solid_queue_semaphores` while the
        // caller's state change (claimed deleted, ready re-inserted, scheduled
        // inserted, etc.) commits — the exact slot-leak class of bug we already
        // saw reintroduced through every claim/throttle path.
        release_semaphore(
            db,
            table_config,
            format!("queue:{}", queue_name),
            limit,
            duration,
        )
        .await
        .inspect_err(|e| warn!("Failed to release queue:{} semaphore: {:?}", queue_name, e))?;
        Ok(())
    }

    /// Set up PostgreSQL LISTEN/NOTIFY for immediate job notifications
    async fn setup_notify_listener(&self) -> Option<tokio::sync::mpsc::Receiver<String>> {
        if !self.ctx.is_postgres() {
            info!("Non-PostgreSQL database detected, using polling only");
            return None;
        }
        if !self.ctx.use_listen_notify {
            info!("LISTEN/NOTIFY disabled by config, using polling only");
            return None;
        }

        info!("PostgreSQL detected, enabling LISTEN/NOTIFY for immediate job processing");
        let notify_manager = NotifyManager::new(self.ctx.clone());

        match notify_manager.start_listener().await {
            Ok(rx) => {
                info!(
                    "LISTEN started on '{}_jobs' channel - jobs will be processed immediately when notified",
                    self.ctx.name
                );
                Some(rx)
            }
            Err(e) => {
                warn!(
                    "Failed to start real LISTEN, falling back to polling only: {}",
                    e
                );
                None
            }
        }
    }

    async fn check_worker_memory_recycle(
        &self,
        process: &crate::entities::quebec_processes::Model,
        over_limit_count: &mut u64,
        rss_unsupported_logged: &mut bool,
        quiet_announced: &mut bool,
    ) {
        let Some(limit_bytes) = self.ctx.worker_max_rss_bytes else {
            return;
        };

        let Some(rss_bytes) = crate::memory::current_rss_bytes() else {
            if !*rss_unsupported_logged {
                warn!(
                    "worker_max_rss_mb is configured, but current RSS is unavailable \
                     on this platform; worker memory recycle is disabled"
                );
                *rss_unsupported_logged = true;
            }
            return;
        };

        self.ctx.update_worker_rss(rss_bytes);
        if rss_bytes <= limit_bytes {
            *over_limit_count = 0;
            return;
        }

        *over_limit_count = (*over_limit_count).saturating_add(1);
        let confirmations = std::cmp::max(self.ctx.worker_memory_recycle_confirmations, 1);
        if *over_limit_count < confirmations {
            debug!(
                "Worker RSS {} MiB exceeds configured limit {} MiB ({}/{})",
                rss_bytes / (1024 * 1024),
                limit_bytes / (1024 * 1024),
                *over_limit_count,
                confirmations
            );
            return;
        }

        let newly_requested = self.ctx.request_worker_memory_recycle(rss_bytes);
        if newly_requested {
            warn!(
                "Worker RSS {} MiB exceeded configured limit {} MiB for {} consecutive check(s); \
                 entering quiet mode for planned recycle",
                rss_bytes / (1024 * 1024),
                limit_bytes / (1024 * 1024),
                confirmations
            );
        }

        if !self.ctx.quiet.is_cancelled() {
            self.ctx.quiet.cancel();
        }

        *quiet_announced = true;
        if let Ok(db) = self.ctx.get_db().await {
            if let Err(e) = self.heartbeat(&db, process).await {
                warn!("Failed to flush memory recycle heartbeat: {}", e);
            }
        }
    }

    pub(crate) async fn should_exit_for_worker_memory_recycle(&self, process_id: i64) -> bool {
        if !self
            .ctx
            .worker_memory_recycle_requested
            .load(Ordering::Relaxed)
            || !self.ctx.quiet.is_cancelled()
        {
            return false;
        }

        if self
            .ctx
            .worker_memory_recycle_elapsed()
            .is_some_and(|elapsed| elapsed >= self.ctx.worker_memory_graceful_timeout)
        {
            warn!(
                "Worker memory recycle graceful timeout {:?} reached; exiting planned recycle",
                self.ctx.worker_memory_graceful_timeout
            );
            return true;
        }

        self.ctx.worker_drained(process_id).await
    }

    async fn shutdown_worker_process(
        &self,
        process: &crate::entities::quebec_processes::Model,
        drain_budget: std::time::Duration,
    ) -> Result<()> {
        // Ensure pick_job is stopped before we snapshot the ledger / requeue
        // Dispatched rows. The graceful-shutdown branch already cancelled this
        // token (the signal that brought us here), but the memory-recycle exit
        // path enters here while only `quiet` is cancelled, which does NOT
        // stop pick_job. Cancelling here makes "no new dispatches mid-drain"
        // a local invariant of the helper so neither caller can race the
        // release_all_claimed_executions snapshot below.
        self.ctx.graceful_shutdown.cancel();
        // The outer graceful_shutdown force-quits once this budget is spent.
        let shutdown_deadline = tokio::time::Instant::now() + self.ctx.effective_shutdown_timeout();

        // Call worker stop handlers before exiting.
        Python::attach(|py| {
            for handler in crate::types::handler_snapshot(py, &self.stop_handlers) {
                match handler.bind(py).call0() {
                    Ok(_) => debug!("Worker stop handler executed successfully in main loop"),
                    Err(e) => error!("Error calling worker stop handler in main loop: {:?}", e),
                }
            }
        });

        // With a very small or zero shutdown_timeout the deadline is effectively
        // now: the loop still checks the ledger once, then falls through to
        // release rather than draining.
        let drain_deadline = tokio::time::Instant::now() + drain_budget;
        // The heartbeat lived on the main loop we just left, so without this the
        // process row goes stale while we drain. Solid Queue keeps beating for
        // the whole drain (`after_shutdown :stop_heartbeat`), and it has to: a
        // drain outlasting `process_alive_threshold` gets the row pruned and the
        // jobs still inside perform() handed to another worker, which is exactly
        // the double execution the drain exists to prevent.
        let mut next_heartbeat = tokio::time::Instant::now() + self.ctx.process_heartbeat_interval;
        loop {
            // pick_job has been stopped via the cancellation above, so
            // Dispatched rows never advance to InFlight. Drain only waits for
            // rows already inside perform() (InFlight); the un-started
            // Dispatched rows are requeued by release_all_claimed_executions
            // immediately below.
            let no_in_flight = self
                .ctx
                .ledger_snapshot()
                .values()
                .all(|s| *s != crate::context::ClaimState::InFlight);
            if no_in_flight {
                break;
            }
            let now = tokio::time::Instant::now();
            if drain_budget.is_zero() || now >= drain_deadline {
                warn!(
                    "Shutdown drain timed out with jobs still inside perform(); \
                     leaving them claimed to avoid a double-execution race"
                );
                break;
            }
            if now >= next_heartbeat {
                next_heartbeat = now + self.ctx.process_heartbeat_interval;
                // Same tolerance as the main loop's heartbeat branch: a
                // transient failure is logged and retried on the next beat
                // rather than cutting the drain short.
                match self.ctx.get_db().await {
                    Ok(db) => {
                        if let Err(e) = self.heartbeat(&db, process).await {
                            warn!("Failed to flush heartbeat while draining: {}", e);
                        }
                    }
                    Err(e) => warn!("Failed to get DB for drain heartbeat: {}", e),
                }
            }
            // Cap the nap at the remaining budget so we never oversleep past
            // the deadline and eat into the release + on_stop time.
            let nap = (drain_deadline - now).min(std::time::Duration::from_millis(50));
            tokio::time::sleep(nap).await;
        }

        if let Ok(db) = self.ctx.get_db().await {
            self.recover_lost_claims(db.as_ref()).await;
        }
        if let Err(e) = self.release_all_claimed_executions(process.id).await {
            warn!("Failed to release claimed executions on shutdown: {}", e);
        }
        // Best-effort bounded flush of any CleanupPending residuals before
        // `on_stop` removes our process record so recovered DB writes record
        // their failures right away rather than stranding orphaned claims on
        // standalone workers until restart. Take at most half of what is left
        // of the shutdown budget (capped at 2s) so `on_stop` still runs before
        // the outer timeout fires.
        let shutdown_reconcile_budget =
            (shutdown_deadline.saturating_duration_since(tokio::time::Instant::now()) / 2)
                .min(std::time::Duration::from_secs(2));
        self.reconcile_cleanup_retry(&self.ctx, None, Some(shutdown_reconcile_budget))
            .await;

        let stop_db = self.ctx.get_db().await?;
        self.on_stop(&stop_db, process).await?;

        Ok(())
    }

    pub async fn run_main_loop(&self) -> Result<()> {
        // Don't acquire long-term connections here, get them when needed
        let mut polling_interval = crate::utils::ticker(self.ctx.worker_polling_interval);
        let mut heartbeat_interval = crate::utils::ticker(self.ctx.process_heartbeat_interval);
        // Maintenance interval: 3x heartbeat interval (same as Solid Queue's process_alive_threshold)
        let mut maintenance_interval =
            crate::utils::ticker(self.ctx.process_heartbeat_interval * 3);
        // Cleanup interval for clearing finished jobs (disabled if zero)
        let cleanup_enabled = !self.ctx.cleanup_interval.is_zero();
        let cleanup_duration = if cleanup_enabled {
            self.ctx
                .cleanup_interval
                .max(std::time::Duration::from_secs(1))
        } else {
            std::time::Duration::from_secs(3600) // dummy interval when disabled
        };
        let mut cleanup_interval = tokio::time::interval(cleanup_duration);
        let mut cleanup_task: Option<tokio::task::JoinHandle<()>> = None;
        let memory_check_enabled = self.ctx.worker_max_rss_bytes.is_some();
        let memory_check_duration = if memory_check_enabled {
            self.ctx
                .worker_memory_check_interval
                .max(std::time::Duration::from_secs(1))
        } else {
            std::time::Duration::from_secs(3600)
        };
        let mut memory_check_interval = tokio::time::interval(memory_check_duration);
        let mut memory_over_limit_count = 0u64;
        let mut memory_unsupported_logged = false;
        // Orphan check: detect supervisor death via ppid change (Solid Queue parity).
        // Only enabled when running as a supervisor-managed child so the old
        // single-process threaded mode is unaffected.
        let supervised = self
            .ctx
            .supervisor_pid
            .load(std::sync::atomic::Ordering::Relaxed)
            != 0;
        let mut parent_check_interval = tokio::time::interval(std::time::Duration::from_secs(1));
        let worker_threads = self.ctx.worker_threads;
        let tx = self.dispatch_sender.clone();
        let ctx = self.ctx.clone();

        // Ensure only one main loop is running
        let _ = self.polling.lock().await;
        let thread_id = Self::get_tid();

        let quit = self.ctx.graceful_shutdown.clone();
        let quiet_token = self.ctx.quiet.clone();
        let mut quiet_announced = false;

        // Initialize process record
        let init_db = self.ctx.get_db().await?;
        let process = self.on_start(&init_db).await?;
        info!(">> Process started: {:?}", process);

        // Store process_id for use in claim_jobs
        *self.process_id.lock().await = Some(process.id);

        // Clean up orphaned executions from crashed workers at startup
        match self.fail_orphaned_executions().await {
            Ok(count) if count > 0 => {
                info!("Cleaned up {} orphaned job(s) at startup", count);
            }
            Err(e) => {
                warn!("Failed to clean up orphaned executions at startup: {}", e);
            }
            _ => {}
        }

        let mut notify_rx = self.setup_notify_listener().await;

        // Get idle notifier for on_idle wake-up
        let idle_notify = self.idle_notify.clone();

        // Call worker start handlers before starting the main loop
        Python::attach(|py| {
            for handler in crate::types::handler_snapshot(py, &self.start_handlers) {
                match handler.bind(py).call0() {
                    Ok(_) => debug!("Worker start handler executed successfully in main loop"),
                    Err(e) => error!("Error calling worker start handler in main loop: {:?}", e),
                }
            }
        });

        // Producer sends tasks
        loop {
            tokio::select! {
                _ = heartbeat_interval.tick() => {
                    let Ok(heartbeat_db) = self.ctx.get_db().await.inspect_err(|e| {
                        warn!("Failed to get DB for heartbeat: {}", e);
                    }) else { continue };
                    // A transient heartbeat failure must not tear down the whole
                    // worker. Like every other periodic branch (prune, cleanup,
                    // reconcile) and the quiet-mode heartbeat below, log and
                    // continue — the next tick retries. If heartbeats fail
                    // persistently the process row goes stale and another
                    // worker's prune reclaims its jobs, which is the designed
                    // recovery path.
                    if let Err(e) = self.heartbeat(&heartbeat_db, &process).await {
                        warn!("Failed to flush heartbeat: {}", e);
                    }
                }
                // Quiet mode entered: immediately push a heartbeat so the
                // metadata column reflects the new state without waiting
                // for the next tick (which can be up to ~60s away).
                _ = quiet_token.cancelled(), if !quiet_announced => {
                    quiet_announced = true;
                    info!("Quiet mode active, flushing heartbeat to surface state");
                    if let Ok(db) = self.ctx.get_db().await {
                        if let Err(e) = self.heartbeat(&db, &process).await {
                            warn!("Failed to flush quiet heartbeat: {}", e);
                        }
                    }
                }
                _ = memory_check_interval.tick(), if memory_check_enabled => {
                    if self.ctx.worker_memory_recycle_requested.load(Ordering::Relaxed) {
                        if self.should_exit_for_worker_memory_recycle(process.id).await {
                            info!("Worker memory recycle drained or timed out; exiting with planned recycle status");
                            // Only quiet is cancelled here, which a cleanup
                            // doesn't watch: abort it.
                            Self::stop_cleanup(cleanup_task.take(), std::time::Duration::ZERO).await;
                            self.shutdown_worker_process(&process, std::time::Duration::ZERO).await?;
                            let metrics = self.ctx.job_metrics.clone();
                            let _ = tokio::task::spawn_blocking(move || metrics.recorder().stop()).await;
                            std::process::exit(WORKER_MEMORY_RECYCLE_EXIT_CODE);
                        }
                    } else {
                        self.check_worker_memory_recycle(
                            &process,
                            &mut memory_over_limit_count,
                            &mut memory_unsupported_logged,
                            &mut quiet_announced,
                        ).await;
                    }
                }
                // Periodic maintenance: prune dead processes and fail their claimed jobs
                _ = maintenance_interval.tick() => {
                    if let Err(e) = self.prune_dead_processes(Some(process.id)).await {
                        warn!("Failed to prune dead processes: {}", e);
                    }
                    // Retry requeuing claimed rows whose dispatch-failure release
                    // also failed. Left unhandled they stay claimed + Dispatched,
                    // counting against in-flight and blocking should_drain_exit.
                    self.reconcile_dispatch_retry(&ctx).await;
                    // Retry recording failures for already-executed claims whose
                    // emergency `fail_claimed` also failed, bounded per tick so
                    // a backlog cannot starve the main loop's heartbeat timer.
                    let cleanup_budget = (self.ctx.process_heartbeat_interval / 2)
                        .max(std::time::Duration::from_secs(1))
                        .min(std::time::Duration::from_secs(5));
                    self.reconcile_cleanup_retry(
                        &ctx,
                        Some(Self::CLEANUP_RETRY_MAX_PER_TICK),
                        Some(cleanup_budget),
                    )
                    .await;
                }
                // Periodic cleanup: clear finished jobs older than threshold (if enabled)
                _ = cleanup_interval.tick(), if cleanup_enabled => {
                    self.spawn_cleanup(&mut cleanup_task);
                }
                // Detect supervisor death: if our ppid changed we were reparented
                // (usually to init/launchd), so shut down gracefully. Only armed
                // for supervisor-managed children.
                _ = parent_check_interval.tick(), if supervised => {
                    if self.ctx.is_orphaned() {
                        warn!("Supervisor went away (ppid changed), initiating graceful shutdown");
                        self.ctx.graceful_shutdown.cancel();
                    }
                }
                _ = quit.cancelled() => {
                    info!("Graceful shutdown, stop polling");

                    // Wait for jobs already handed to the Python side to finish
                    // before releasing anything. pick_job stops feeding the
                    // Python work queue once shutdown begins (it returns Err on
                    // the cancellation token), so the ThreadedRunner drains the
                    // buffered jobs and in_flight empties as each completes via
                    // after_executed(), which removes its claimed row. Use a
                    // fraction of shutdown_timeout so the outer graceful_shutdown
                    // block_on still has budget to run the release and on_stop
                    // below before its own timeout fires.
                    // A cleanup stops at its next batch once shutdown begins.
                    Self::stop_cleanup(cleanup_task.take(), std::time::Duration::from_secs(2)).await;
                    self.shutdown_worker_process(
                        &process,
                        self.ctx.effective_shutdown_timeout().mul_f64(0.8),
                    ).await?;

                    return Ok(());
                }
                // Handle real PostgreSQL NOTIFY messages for immediate job processing
                notify_msg = Self::receive_notify(&mut notify_rx) => {
                    if let Some(msg) = notify_msg {
                        if self.should_handle_notify(&msg) {
                            let total_notifies = 1 + Self::drain_pending_notifies(&mut notify_rx);

                            async { debug!("Processing jobs immediately (batched {} notifications)", total_notifies); }
                                .instrument(tracing::info_span!("listener", consumed = total_notifies))
                                .await;

                            // Run to completion: this call claims rows (committing
                            // claimed_executions + Dispatched ledger entries) before
                            // sending them to the channel / stashing into
                            // dispatch_retry. Cancelling it mid-claim would leave rows
                            // claimed in the DB and Dispatched in the ledger but absent
                            // from both the channel and dispatch_retry, so reconcile
                            // could never recover them — leaking ledger entries that
                            // block should_drain_exit and burn claim capacity. The DB
                            // ops inside already honour the pool's own timeouts, so a
                            // slow batch should just take the time it needs.
                            self.process_available_jobs(worker_threads, &tx, &ctx, &thread_id, "NOTIFY").await;
                        } else {
                            trace!("Ignoring NOTIFY for queue not in worker config");
                        }
                    }
                }
                // Handle idle notifications from worker threads - wake up immediately when a thread finishes a job
                _ = idle_notify.notified() => {
                    trace!("Worker thread idle, checking for new jobs");
                    self.process_available_jobs(worker_threads, &tx, &ctx, &thread_id, "IDLE").await;
                }
                _ = polling_interval.tick() => {
                    // Regular polling at configured interval (backup for reliability) - get fresh connection
                    self.process_available_jobs(worker_threads, &tx, &ctx, &thread_id, "POLLING").await;
                }
            }
        }
    }

    /// Extract job processing logic to avoid duplication
    async fn process_available_jobs(
        &self,
        worker_threads: u64,
        tx: &Arc<Mutex<Sender<Execution>>>,
        ctx: &Arc<AppContext>,
        thread_id: &str,
        source: &str,
    ) {
        // Mark a claim transaction in progress for the whole body (before the
        // quiet gate, through dispatch) so quiet_then_exit's should_drain_exit
        // cannot see an empty idle snapshot while a batch that passed the quiet
        // gate is still being claimed/dispatched.
        let _claim_guard = ClaimInProgressGuard::new(&ctx.claim_in_progress);

        // Sidekiq-style quiet mode: keep running but stop claiming new work
        // so in-flight jobs can drain. Used for seamless restarts.
        if ctx.quiet.is_cancelled() {
            trace!("[{}] quiet mode, skipping claim", source);
            return;
        }

        // Exclusive gate: a exclusive-flagged job has been claimed on this worker
        // and is either waiting for siblings to drain or executing. Stop
        // claiming new work until the owner clears `exclusive_owner` (success
        // path, emergency-cleanup path, Execution::Drop backstop, or any
        // abandonment helper for a exclusive sieved-but-never-executed). Zero
        // overhead when no exclusive is in flight: a single SeqCst load
        // compared against 0.
        if ctx
            .exclusive_owner
            .load(std::sync::atomic::Ordering::SeqCst)
            != 0
        {
            trace!("[{}] exclusive active, skipping claim", source);
            return;
        }

        // Only claim as many jobs as the channel can accept to prevent
        // claimed execution leaks when the channel is full.
        let available = tx.lock().await.capacity();
        if available == 0 {
            debug!("[{}] channel full, skipping claim", source);
            return;
        }

        // Also cap this process's claims at its thread count. The dispatch
        // channel alone gives no backpressure in Python queue mode, where the
        // bridge thread drains it quickly. Like Solid Queue's
        // `pool.available_capacity`, count in memory: a claimed row is
        // `Dispatched` in the ledger from the moment its claim commits until
        // `pick_job` makes it `InFlight`, and leaves the active count once it
        // finishes. Rows whose cleanup failed (`CleanupPending`) no longer
        // hold a thread, so, as in Solid Queue, they don't hold capacity.
        if self.process_id.lock().await.is_none() {
            debug!("[{}] process_id not initialized, skipping claim", source);
            return;
        }
        let in_flight = ctx.ledger_active_count() as u64;

        if in_flight >= worker_threads {
            debug!(
                "[{}] in-flight claimed jobs ({}) reached limit ({}), skipping claim",
                source, in_flight, worker_threads
            );
            return;
        }

        let remaining_slots = worker_threads - in_flight;
        let batch_size = std::cmp::min(available as u64, remaining_slots);
        if batch_size == 0 {
            debug!(
                "[{}] no remaining slots (available={}, in_flight={}, limit={})",
                source, available, in_flight, worker_threads
            );
            return;
        }
        debug!(
            "[{}] channel capacity={}, in_flight={}, limit={}, claiming up to {}",
            source, available, in_flight, worker_threads, batch_size
        );

        let claimed = self
            .claim_jobs(batch_size)
            .instrument(tracing::info_span!("polling", tid = thread_id))
            .await;

        if let Err(e) = claimed {
            debug!("[{}] no job found: {:?}", source, e);
            return;
        }

        let claimed = match claimed {
            Ok(c) => c,
            Err(_) => return,
        };
        if claimed.is_empty() {
            return;
        }

        async {
            debug!("found {} job(s) to process", claimed.len());
        }
        .instrument(tracing::info_span!(
            "polling",
            tid = thread_id,
            source = source
        ))
        .await;

        // Process claimed jobs without holding a long transaction
        // First collect all job data quickly, then create executions
        let job_ids: Vec<i64> = claimed.iter().map(|row| row.job_id).collect();
        let table_config = ctx.table_config.clone();
        let job_data = {
            let Ok(processing_db) = ctx.get_db().await.inspect_err(|e| {
                warn!("[{}] failed to get DB for processing jobs: {:?}", source, e);
            }) else {
                // claim_jobs already committed these rows (Dispatched in the
                // ledger). Returning without requeueing would leak them: the
                // rows stay claimed + Dispatched forever and the reconcile has
                // nothing to retry. Stash them so the maintenance tick requeues.
                self.stash_dispatch_retry(claimed.clone()).await;
                return;
            };
            // One SELECT, outside any transaction: a single statement already
            // reads one consistent snapshot, and it neither locks nor writes,
            // so BEGIN/COMMIT around it only cost two more round trips per
            // claimed batch.
            let jobs_result =
                query_builder::jobs::find_by_ids(processing_db.as_ref(), &table_config, job_ids)
                    .await;

            match jobs_result {
                Ok(jobs) => jobs,
                Err(e) => {
                    error!("Failed to fetch job data: {:?}", e);
                    // Release all claimed executions back to ready state to avoid
                    // leaving them permanently stuck in claimed_executions. Rows
                    // that fail to requeue (release itself errored) are stashed
                    // for the maintenance tick to retry.
                    let failed = Self::release_claimed_batch(ctx, &claimed).await;
                    self.stash_dispatch_retry(failed).await;
                    return;
                }
            }
        }; // processing_db is released here

        // Build a HashMap to match jobs by ID, since find_by_ids doesn't guarantee order
        let job_map: std::collections::HashMap<i64, quebec_jobs::Model> =
            job_data.into_iter().map(|job| (job.id, job)).collect();

        // Now create executions without holding any database connections
        for row in claimed.into_iter() {
            // Look up the job by ID from the HashMap
            let job = match job_map.get(&row.job_id) {
                Some(j) => j.clone(),
                None => {
                    error!("Job not found for claimed execution: job_id={}", row.job_id);
                    // Don't use fail_claimed_by_id here: the job record is gone, so
                    // inserting into failed_executions would violate the FK constraint
                    // and leave the claimed record leaked. Just delete the claim.
                    Self::delete_claimed_by_id(ctx, row.id).await;
                    continue;
                }
            };

            // Get runnable with proper GIL handling
            let runnable = Python::attach(|_py| self.ctx.get_runnable(&job.class_name));

            let runnable = match runnable {
                Ok(r) => r,
                Err(_) => {
                    error!("Job handler not found: {:?}", &job.class_name);
                    Self::fail_claimed_by_id(
                        ctx,
                        row.id,
                        row.job_id,
                        &format!("Job handler not found: {}", job.class_name),
                    )
                    .await;
                    continue;
                }
            };

            let execution = Execution::with_idle_notify(
                ctx.clone(),
                row,
                job,
                runnable,
                self.idle_notify.clone(),
            );

            // Send execution to worker thread using try_send to avoid blocking.
            // We pre-checked channel capacity, so this should succeed unless the
            // channel was closed.
            match tx.lock().await.try_send(execution) {
                Ok(()) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Full(leaked)) => {
                    warn!("Channel unexpectedly full, releasing claimed execution back to ready");
                    let failed =
                        Self::release_claimed_batch(ctx, std::slice::from_ref(&leaked.claimed))
                            .await;
                    self.stash_dispatch_retry(failed).await;
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(leaked)) => {
                    error!("Dispatch channel closed, releasing claimed execution");
                    let failed =
                        Self::release_claimed_batch(ctx, std::slice::from_ref(&leaked.claimed))
                            .await;
                    self.stash_dispatch_retry(failed).await;
                }
            }
        }
    }

    pub async fn pick_job(&self) -> Result<Execution> {
        let rx = self.dispatch_receiver.clone();
        let mut receiver = rx.lock().await;
        // Stop handing channel jobs to the Python side once graceful shutdown
        // begins. The shutdown release path runs concurrently; if we kept
        // picking here we could mark a job in-flight and enqueue it to Python
        // *after* release has snapshotted it as releasable, double-running it.
        // Cancelling the recv leaves the job in the channel so the release
        // returns it to ready (it never started). `biased` checks shutdown
        // first so a job is never pulled after cancellation.
        let execution = tokio::select! {
            biased;
            _ = self.ctx.graceful_shutdown.cancelled() => {
                return Err(QuebecError::runtime("shutting down"));
            }
            execution = receiver.recv() => execution,
        };
        let execution = execution.ok_or_else(|| QuebecError::runtime("No job found"))?;
        // Mark in-flight the moment a job leaves the dispatch channel for the
        // Python side, holding the same lock the shutdown release takes its
        // snapshot under and re-checking the shutdown token while held. The
        // `select!` above only blocks pulls observed *before* recv() returns;
        // shutdown can still begin between recv() and this insert, and a
        // concurrent release could snapshot the ledger without this id having
        // been promoted to InFlight. The recheck under the lock closes that
        // window: if shutdown has begun we bail out, leaving the entry as
        // Dispatched (set by claim_jobs) so release_all_claimed_executions
        // requeues it instead of us handing it to Python and double-running
        // it. Outside shutdown this is a single insert. The InFlightGuard in
        // Execution::invoke re-inserts (idempotent) and removes the id on
        // completion; Execution's Drop clears it too, so a picked job that
        // never reaches perform() cannot leak its entry.
        //
        // The insert and shutdown recheck must happen under the same lock the
        // release snapshots under, so this takes the ledger lock directly rather
        // than going through `ledger_set` (which would drop the lock between the
        // recheck and the insert, reopening the race).
        {
            // Recover from poisoning rather than failing open: returning Ok here
            // would bypass the shutdown recheck and hand a possibly-released job
            // to Python. The ledger stays consistent across a panic.
            let mut ledger = self
                .ctx
                .claim_ledger
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.ctx.graceful_shutdown.is_cancelled() {
                return Err(QuebecError::runtime("shutting down"));
            }
            ledger.insert(execution.claimed.id, crate::context::ClaimState::InFlight);
        }

        // Exclusive serialization: if this execution is an exclusive job, do not
        // hand it to the Python work queue until every OTHER claim on this
        // worker has drained. Siblings from earlier batches still in the
        // dispatch channel will be picked by other threads and run to
        // completion; new batches won't be claimed because
        // `process_available_jobs` short-circuits on `exclusive_owner`.
        //
        // CleanupPending entries don't count — the job already finished.
        // Dispatched and InFlight do — they are jobs still in flight or
        // about to be picked. Wait for them to clear.
        //
        // The drain wait is unbounded by design (see issue tracking a possible
        // timeout): a slow sibling holds the exclusive job until it finishes.
        // To keep that visible, log a warning once the wait crosses a threshold
        // and periodically thereafter — no behavioral change, observability only.
        //
        // Honour `graceful_shutdown` mid-wait so a SIGTERM during an exclusive
        // wait doesn't keep the worker pinned. The exclusive's claimed row
        // stays in `claimed_executions` as InFlight in the ledger; shutdown
        // release skips InFlight, and the orphan-sweep / restarting worker
        // reclaims it (same semantics any InFlight-during-shutdown row gets).
        if execution.runnable.exclusive {
            let self_id = execution.claimed.id;
            const WARN_EVERY: std::time::Duration = std::time::Duration::from_secs(30);
            let wait_started = std::time::Instant::now();
            let mut next_warn = WARN_EVERY;
            loop {
                let snapshot = self.ctx.ledger_snapshot();
                let others_active = snapshot
                    .iter()
                    .filter(|(id, state)| {
                        **id != self_id
                            && matches!(
                                state,
                                crate::context::ClaimState::Dispatched
                                    | crate::context::ClaimState::InFlight
                            )
                    })
                    .count();
                if others_active == 0 {
                    break;
                }
                if self.ctx.graceful_shutdown.is_cancelled() {
                    return Err(QuebecError::runtime("shutting down during exclusive wait"));
                }
                let waited = wait_started.elapsed();
                if waited >= next_warn {
                    warn!(
                        jid = %execution.job.active_job_id.clone().unwrap_or_default(),
                        class_name = %execution.runnable.class_name,
                        waited_secs = waited.as_secs(),
                        siblings = others_active,
                        "Exclusive job still waiting for sibling claims to drain"
                    );
                    next_warn += WARN_EVERY;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }

        Ok(execution)
    }

    pub async fn post_execution(&self) -> Result<()> {
        Ok(())
    }

    /// Notify the main loop that a worker thread has become idle.
    /// This triggers an immediate poll for new jobs instead of waiting for the polling interval.
    ///
    /// Uses notify_one() which stores a permit if no task is waiting, ensuring the notification
    /// isn't lost when the main loop is busy processing jobs.
    pub fn notify_idle(&self) {
        trace!("notify_idle called");
        self.idle_notify.notify_one();
        trace!("notify_idle completed");
    }
}

#[async_trait]
impl ProcessTrait for Worker {
    fn ctx(&self) -> &Arc<AppContext> {
        &self.ctx
    }

    fn process_info(&self) -> ProcessInfo {
        ProcessInfo::new("Worker", "worker")
    }

    fn runtime_metadata(&self) -> Option<String> {
        let rss_bytes = reported_worker_rss_bytes(
            &self.ctx.worker_last_rss_bytes,
            crate::memory::current_rss_bytes(),
        );
        // Sampled here rather than on the memory-recycle tick: that tick only
        // runs when worker_max_rss_mb is configured, while cgroup metrics are
        // readable everywhere (including read-only /sys/fs/cgroup) and are
        // only ever published at heartbeat time anyway.
        crate::process::build_runtime_metadata_full(
            self.ctx.quiet.is_cancelled(),
            self.ctx
                .worker_memory_recycle_requested
                .load(Ordering::Relaxed)
                .then_some("rss_limit"),
            rss_bytes,
            Some(crate::process::CgroupMetrics::sample()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{reported_worker_rss_bytes, Worker};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn notify_receiver_closed_waits_for_other_worker_events() {
        let (tx, rx) = mpsc::channel(1);
        let mut receiver = Some(rx);
        drop(tx);

        let result = tokio::time::timeout(
            Duration::from_millis(20),
            Worker::receive_notify(&mut receiver),
        )
        .await;
        assert!(
            result.is_err(),
            "closed receiver must not complete the select branch"
        );
        assert!(receiver.is_none());
    }

    #[tokio::test]
    async fn notify_receiver_drains_buffer_before_disabling() {
        let (tx, rx) = mpsc::channel(2);
        tx.try_send("first".to_string()).unwrap();
        tx.try_send("second".to_string()).unwrap();
        drop(tx);
        let mut receiver = Some(rx);

        assert_eq!(
            Worker::receive_notify(&mut receiver).await.as_deref(),
            Some("first")
        );
        assert_eq!(
            Worker::receive_notify(&mut receiver).await.as_deref(),
            Some("second")
        );
        let result = tokio::time::timeout(
            Duration::from_millis(20),
            Worker::receive_notify(&mut receiver),
        )
        .await;
        assert!(result.is_err());
        assert!(receiver.is_none());
    }

    #[tokio::test]
    async fn notify_receiver_idle_wait_can_be_cancelled_without_losing_messages() {
        let (tx, rx) = mpsc::channel(1);
        let mut receiver = Some(rx);
        assert!(tokio::time::timeout(
            Duration::from_millis(20),
            Worker::receive_notify(&mut receiver),
        )
        .await
        .is_err());
        assert!(receiver.is_some());
        tx.try_send("default".to_string()).unwrap();
        assert_eq!(
            Worker::receive_notify(&mut receiver).await.as_deref(),
            Some("default")
        );

        let mut unavailable = None;
        assert!(tokio::time::timeout(
            Duration::from_millis(20),
            Worker::receive_notify(&mut unavailable),
        )
        .await
        .is_err());
    }

    #[test]
    fn reported_worker_rss_updates_cache_from_current_sample() {
        let last = AtomicU64::new(0);

        assert_eq!(reported_worker_rss_bytes(&last, Some(123)), Some(123));
        assert_eq!(last.load(Ordering::Relaxed), 123);
    }

    #[test]
    fn reported_worker_rss_falls_back_to_cached_sample() {
        let last = AtomicU64::new(456);

        assert_eq!(reported_worker_rss_bytes(&last, None), Some(456));
    }

    #[test]
    fn reported_worker_rss_is_absent_without_current_or_cached_sample() {
        let last = AtomicU64::new(0);

        assert_eq!(reported_worker_rss_bytes(&last, None), None);
    }
}

#[cfg(test)]
mod argument_conversion_tests {
    use super::*;

    fn model() -> quebec_jobs::Model {
        let now = chrono::Utc::now().naive_utc();
        quebec_jobs::Model {
            id: 1,
            queue_name: "default".into(),
            class_name: "MetadataJob".into(),
            arguments: Some(r#"{"arguments":[7,{"region":"east","_quebec_kwargs":true}],"executions":0,"continuation":{},"resumptions":0}"#.into()),
            priority: 0,
            active_job_id: Some("metadata-1".into()),
            scheduled_at: Some(now),
            finished_at: None,
            concurrency_key: None,
            created_at: now,
            updated_at: now,
            batch_id: None,
        }
    }

    #[test]
    fn argument_conversion_preserves_nested_and_keyword_shapes() {
        Python::initialize();
        Python::attach(|py| {
            let flat = serde_json::json!({
                "arguments": [7, {"region": "east", "_quebec_kwargs": true}],
                "continuation": {"completed": []},
            });
            let flat_before = flat.clone();
            let (args, kwargs) = Runnable::parse_job_arguments_from_json(py, &flat).unwrap();
            assert_eq!(args.bind(py).len(), 1);
            assert_eq!(
                args.bind(py).get_item(0).unwrap().extract::<i64>().unwrap(),
                7
            );
            assert_eq!(
                kwargs
                    .bind(py)
                    .get_item("region")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "east"
            );
            assert_eq!(kwargs.bind(py).len(), 1);
            assert_eq!(flat, flat_before);

            let nested = serde_json::json!({
                "arguments": {"arguments": [9, {
                    "region": "west", "_aj_ruby2_keywords": ["region"],
                    "_aj_symbol_keys": ["region"]
                }]}
            });
            let (args, kwargs) = Runnable::parse_job_arguments_from_json(py, &nested).unwrap();
            assert_eq!(args.bind(py).len(), 1);
            assert_eq!(
                args.bind(py).get_item(0).unwrap().extract::<i64>().unwrap(),
                9
            );
            assert_eq!(
                kwargs
                    .bind(py)
                    .get_item("region")
                    .unwrap()
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "west"
            );
            assert_eq!(kwargs.bind(py).len(), 1);

            let positional_dict = serde_json::json!({"arguments": [{"plain": true}]});
            let (args, kwargs) =
                Runnable::parse_job_arguments_from_json(py, &positional_dict).unwrap();
            assert_eq!(args.bind(py).len(), 1);
            assert!(args
                .bind(py)
                .get_item(0)
                .unwrap()
                .cast::<PyDict>()
                .unwrap()
                .contains("plain")
                .unwrap());
            assert_eq!(kwargs.bind(py).len(), 0);

            let nested_list = serde_json::json!({
                "arguments": [[1, true, null, {"inner": [2, 3]}]]
            });
            let (args, kwargs) = Runnable::parse_job_arguments_from_json(py, &nested_list).unwrap();
            let outer_item = args.bind(py).get_item(0).unwrap();
            let outer = outer_item.cast::<PyList>().unwrap();
            assert_eq!(outer.len(), 4);
            assert_eq!(outer.get_item(0).unwrap().extract::<i64>().unwrap(), 1);
            assert!(outer.get_item(1).unwrap().extract::<bool>().unwrap());
            assert!(outer.get_item(2).unwrap().is_none());
            let dict_item = outer.get_item(3).unwrap();
            let dict = dict_item.cast::<PyDict>().unwrap();
            let inner_item = dict.get_item("inner").unwrap().unwrap();
            let inner = inner_item.cast::<PyList>().unwrap();
            assert_eq!(inner.len(), 2);
            assert_eq!(inner.get_item(0).unwrap().extract::<i64>().unwrap(), 2);
            assert_eq!(inner.get_item(1).unwrap().extract::<i64>().unwrap(), 3);
            assert_eq!(kwargs.bind(py).len(), 0);

            let missing_array = serde_json::json!({"arguments": {"unexpected": 1}});
            let (args, kwargs) =
                Runnable::parse_job_arguments_from_json(py, &missing_array).unwrap();
            assert_eq!(args.bind(py).len(), 0);
            assert_eq!(kwargs.bind(py).len(), 0);
        });
    }

    #[test]
    fn parsed_metadata_reaches_python_job() {
        Python::initialize();
        let (class, observed) = Python::attach(|py| {
            let class = py.eval(
                c"type('MetadataJob', (), {'seen': [], 'perform': lambda self, value, region=None: type(self).seen.append((self.executions, self._batch_id, self._callback_batch_id))})",
                None,
                None,
            )?;
            let observed = class.getattr("seen")?.unbind();
            Ok::<_, PyErr>((class.unbind(), observed))
        })
        .unwrap();
        let mut runnable = Runnable::new("MetadataJob".into(), class, "default".into(), 0);
        let mut job = model();
        job.batch_id = Some(17);

        job.arguments = Some(r#"{"arguments":[7,{"region":"east","_quebec_kwargs":true}],"executions":4,"callback_batch_id":23,"continuation":{},"resumptions":0}"#.into());
        runnable.invoke(&mut job, None).unwrap();

        job.arguments = Some(r#"{"arguments":{"arguments":[7,{"region":"east","_quebec_kwargs":true}],"callback_batch_id":31},"executions":2,"continuation":{},"resumptions":0}"#.into());
        runnable.invoke(&mut job, None).unwrap();

        job.arguments = Some(r#"{"arguments":{"arguments":[7,{"region":"east","_quebec_kwargs":true}],"callback_batch_id":31},"callback_batch_id":null,"executions":1,"continuation":{},"resumptions":0}"#.into());
        runnable.invoke(&mut job, None).unwrap();

        Python::attach(|py| {
            let observed = observed.bind(py).cast::<PyList>().unwrap();
            let values: Vec<(i32, Option<i64>, Option<i64>)> = observed
                .iter()
                .map(|item| item.extract().unwrap())
                .collect();
            assert_eq!(
                values,
                vec![
                    (4, Some(17), Some(23)),
                    (2, Some(17), Some(31)),
                    (1, Some(17), None),
                ]
            );
        });
    }

    #[test]
    fn rate_limit_key_preserves_argument_marker_shapes() {
        Python::initialize();
        let runnable = Python::attach(|py| {
            let class = py.eval(
                c"type('RateKeyShape', (), {'rate_limit_key': lambda self, *args, **kwargs: str(len(args)) + ':' + str(len(kwargs))})",
                None,
                None,
            )?;
            Ok::<_, PyErr>(Runnable::new(
                "RateKeyShape".into(), class.unbind(), "default".into(), 0,
            ))
        })
        .unwrap();
        let cases = [
            ("invalid json", "0:0"),
            (r#"{"arguments":[{"plain":true}]}"#, "1:0"),
            (r#"{"arguments":[{"_aj_ruby2_keywords":true}]}"#, "1:0"),
            (
                r#"{"arguments":[1,{"region":"east","_quebec_kwargs":true,"_aj_symbol_keys":["region"]}]}"#,
                "1:1",
            ),
            (
                r#"{"arguments":{"arguments":[1,{"region":"east","_quebec_kwargs":true}]}}"#,
                "1:1",
            ),
        ];
        for (arguments, expected) in cases {
            assert_eq!(
                runnable.compute_rate_limit_key(arguments).unwrap(),
                expected
            );
        }
    }
}

#[cfg(test)]
mod release_concurrency_slot_tests {
    use super::*;
    use sea_orm::{ConnectOptions, DbBackend, MockDatabase, MockExecResult};

    fn keyed_job() -> quebec_jobs::Model {
        let now = chrono::Utc::now().naive_utc();
        quebec_jobs::Model {
            id: 1,
            queue_name: "default".into(),
            class_name: "KeyedJob".into(),
            arguments: None,
            priority: 0,
            active_job_id: Some("keyed-1".into()),
            scheduled_at: Some(now),
            finished_at: None,
            concurrency_key: Some("KeyedJob/k".into()),
            created_at: now,
            updated_at: now,
            batch_id: None,
        }
    }

    fn context() -> Arc<AppContext> {
        Python::initialize();
        let url = "postgres://localhost/quebec_unblock_test";
        Arc::new(AppContext::new(
            crate::database_url::DatabaseUrl::parse(url).unwrap(),
            None,
            ConnectOptions::new(url),
            None,
        ))
    }

    #[tokio::test]
    async fn semaphore_release_error_propagates() {
        let ctx = context();
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_exec_errors([DbErr::Custom("deadlock".into())])
            .into_connection();
        let result = Worker::release_concurrency_slot(&ctx, &db, &keyed_job()).await;
        assert!(matches!(result, Err(DbErr::Custom(message)) if message == "deadlock"));
    }

    #[tokio::test]
    async fn giving_a_slot_back_leaves_the_blocked_rows_alone() {
        let ctx = context();
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_exec_results([MockExecResult {
                last_insert_id: 0,
                rows_affected: 1,
            }])
            .into_connection();
        let result = Worker::release_concurrency_slot(&ctx, &db, &keyed_job()).await;
        assert!(matches!(result, Ok(true)));

        // Locking a blocked row while this transaction holds the semaphore
        // row would invert qc.unblock's lock order (blocked row, then
        // semaphore). The caller releases the next blocked job afterwards.
        let log = format!("{:?}", db.into_transaction_log());
        assert!(!log.contains("blocked_executions"), "{log}");
    }
}

#[cfg(test)]
mod cleanup_retry_reconcile_tests {
    use super::*;
    use sea_orm::{ConnectOptions, Database};

    async fn setup_worker() -> (Arc<AppContext>, Arc<DatabaseConnection>, Worker) {
        Python::initialize();
        let mut opt = ConnectOptions::new("sqlite::memory:");
        opt.max_connections(1);
        let db = Arc::new(Database::connect(opt.clone()).await.unwrap());
        let ctx = Arc::new(AppContext::new(
            crate::database_url::DatabaseUrl::parse("sqlite::memory:").unwrap(),
            Some(db.clone()),
            opt,
            None,
        ));
        crate::schema_builder::setup_database(db.as_ref(), &ctx.table_config)
            .await
            .unwrap();
        let worker = Worker::new(ctx.clone());
        (ctx, db, worker)
    }

    async fn seed_claimed(
        db: &DatabaseConnection,
        tc: &TableConfig,
        proc_id: i64,
        tag: &str,
    ) -> (i64, i64) {
        let job_id = query_builder::jobs::insert(
            db,
            tc,
            "default",
            "TestJob",
            Some("[]"),
            0,
            Some(tag),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let now = chrono::Utc::now().naive_utc();
        let claimed_id =
            query_builder::claimed_executions::insert(db, tc, job_id, Some(proc_id), now)
                .await
                .unwrap();
        (job_id, claimed_id)
    }

    #[tokio::test]
    async fn shutdown_worker_process_flushes_cleanup_retries_before_deregister() {
        let (ctx, db, worker) = setup_worker().await;
        let tc = &ctx.table_config;

        let process = worker.on_start(db.as_ref()).await.unwrap();
        let (job_id, claimed_id) = seed_claimed(db.as_ref(), tc, process.id, "shutdown-1").await;
        ctx.ledger_set(claimed_id, crate::context::ClaimState::CleanupPending);
        ctx.record_cleanup_retry(job_id, claimed_id);

        worker
            .shutdown_worker_process(&process, std::time::Duration::from_secs(1))
            .await
            .unwrap();

        assert!(
            query_builder::processes::find_by_id(db.as_ref(), tc, process.id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job_id)
                .await
                .unwrap()
                .is_none(),
            "CleanupPending claim must be flushed before shutdown deregisters the process"
        );
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job_id)
                .await
                .unwrap()
                .is_some()
        );
        assert!(ctx.ledger_snapshot().get(&claimed_id).is_none());
    }

    #[tokio::test]
    async fn reconcile_cleanup_retry_respects_max_items_per_tick() {
        let (ctx, db, worker) = setup_worker().await;
        let tc = &ctx.table_config;

        let process = worker.on_start(db.as_ref()).await.unwrap();
        let (job1, claimed1) = seed_claimed(db.as_ref(), tc, process.id, "cap-1").await;
        let (job2, claimed2) = seed_claimed(db.as_ref(), tc, process.id, "cap-2").await;
        ctx.ledger_set(claimed1, crate::context::ClaimState::CleanupPending);
        ctx.ledger_set(claimed2, crate::context::ClaimState::CleanupPending);
        ctx.record_cleanup_retry(job1, claimed1);
        ctx.record_cleanup_retry(job2, claimed2);

        // First bounded tick handles only 1 residual and keeps the second queued.
        worker.reconcile_cleanup_retry(&ctx, Some(1), None).await;
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job1)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job2)
                .await
                .unwrap()
                .is_some()
        );

        // Second bounded tick drains the remaining residual.
        worker.reconcile_cleanup_retry(&ctx, Some(1), None).await;
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job2)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job2)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn reconcile_cleanup_retry_rotates_failures_to_prevent_starvation() {
        use sea_orm::{ConnectionTrait, DbBackend, Statement};

        let (ctx, db, worker) = setup_worker().await;
        let tc = &ctx.table_config;

        let process = worker.on_start(db.as_ref()).await.unwrap();
        let (bad_job, bad_claimed) = seed_claimed(db.as_ref(), tc, process.id, "bad-head").await;
        let (good_job, good_claimed) = seed_claimed(db.as_ref(), tc, process.id, "good-tail").await;
        ctx.ledger_set(bad_claimed, crate::context::ClaimState::CleanupPending);
        ctx.ledger_set(good_claimed, crate::context::ClaimState::CleanupPending);
        ctx.record_cleanup_retry(bad_job, bad_claimed);
        ctx.record_cleanup_retry(good_job, good_claimed);

        // Keep `bad_job` failing permanently while `good_job` is healthy.
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            format!(
                "CREATE TRIGGER fail_bad_job \
                 BEFORE INSERT ON {} \
                 WHEN NEW.job_id = {} \
                 BEGIN \
                   SELECT RAISE(ABORT, 'persistent error for bad_job'); \
                 END;",
                tc.failed_executions, bad_job
            ),
        ))
        .await
        .unwrap();

        // Tick 1 (cap=1): attempts `bad_job`, fails, and rotates it behind `good_job`.
        worker.reconcile_cleanup_retry(&ctx, Some(1), None).await;
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, bad_job)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, good_job)
                .await
                .unwrap()
                .is_some()
        );

        // Tick 2 (cap=1): must pick `good_job` first and reconcile it (no starvation).
        worker.reconcile_cleanup_retry(&ctx, Some(1), None).await;
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, good_job)
                .await
                .unwrap()
                .is_some(),
            "healthy tail item must not be starved by a permanently failing head item"
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, good_job)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, bad_job)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn reconcile_cleanup_retry_finishes_batch_even_when_budget_expires_post_commit() {
        use sea_orm::{ConnectionTrait, DbBackend, Statement};

        let (ctx, db, worker) = setup_worker().await;
        let tc = &ctx.table_config;

        let process = worker.on_start(db.as_ref()).await.unwrap();
        let batch_id = query_builder::batches::insert(
            db.as_ref(),
            tc,
            "batch-timeout-test",
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        .id;
        query_builder::batches::mark_enqueued(db.as_ref(), tc, batch_id)
            .await
            .unwrap();

        let now = chrono::Utc::now().naive_utc();
        let job1 = query_builder::jobs::insert(
            db.as_ref(),
            tc,
            "default",
            "TestJob",
            Some("[]"),
            0,
            Some("batched-slow-sem"),
            None,
            Some("TestJob/slow"),
            Some(batch_id),
        )
        .await
        .unwrap();
        crate::batch::track_jobs(
            db.as_ref(),
            &ctx,
            batch_id,
            &[(job1, 0, "batched-slow-sem")],
        )
        .await
        .unwrap();
        let claimed1 =
            query_builder::claimed_executions::insert(db.as_ref(), tc, job1, Some(process.id), now)
                .await
                .unwrap();

        // Seed semaphore row and slow its UPDATE via a SQLite trigger so the
        // post-commit `unblock_after_commit` exceeds the short time budget.
        let expires = now + chrono::Duration::seconds(60);
        db.execute_raw(Statement::from_sql_and_values(
            DbBackend::Sqlite,
            format!(
                "INSERT INTO {} (\"key\", value, expires_at, created_at, updated_at) VALUES (?, 0, ?, ?, ?)",
                tc.semaphores
            ),
            ["TestJob/slow".into(), expires.into(), now.into(), now.into()],
        ))
        .await
        .unwrap();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            format!(
                "CREATE TRIGGER slow_sem_update \
                 AFTER UPDATE ON {} \
                 BEGIN \
                   SELECT COUNT(*) FROM ( \
                     WITH RECURSIVE r(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM r WHERE x < 200000) \
                     SELECT x FROM r \
                   ); \
                 END;",
                tc.semaphores
            ),
        ))
        .await
        .unwrap();

        let (job2, claimed2) = seed_claimed(db.as_ref(), tc, process.id, "deferred-after").await;
        ctx.ledger_set(claimed1, crate::context::ClaimState::CleanupPending);
        ctx.ledger_set(claimed2, crate::context::ClaimState::CleanupPending);
        ctx.record_cleanup_retry(job1, claimed1);
        ctx.record_cleanup_retry(job2, claimed2);

        // Tiny budget (1ms): item 1 starts before the deadline and MUST NOT be
        // cancelled mid-flight during post-commit semaphore release, so its
        // batch still finishes; item 2 is deferred because the budget expired
        // before item 2 started.
        worker
            .reconcile_cleanup_retry(&ctx, None, Some(std::time::Duration::from_millis(1)))
            .await;

        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job1)
                .await
                .unwrap()
                .is_some()
        );
        let batch = query_builder::batches::find_by_id(db.as_ref(), tc, batch_id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            batch.finished_at.is_some(),
            "batch must finish even when time budget expires during post-commit unblock"
        );
        assert_eq!(batch.failed_jobs, 1);

        // Item 2 was deferred until a subsequent tick.
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job2)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn cleanup_retry_queue_does_not_starve_tail_under_concurrent_arrivals() {
        let mut q = crate::context::CleanupRetryQueue::default();
        for i in 1..=51i64 {
            q.push_back(i, i);
        }

        // Tick 1 pops ONLY the first 50, leaving item 51 at the front.
        let batch1 = q.pop_front_up_to(Some(50));
        assert_eq!(batch1.len(), 50);
        assert_eq!(batch1[0], (1, 1));
        assert_eq!(batch1[49], (50, 50));

        // While tick 1 is running, 50 new items arrive concurrently at the back.
        for i in 52..=101i64 {
            q.push_back(i, i);
        }
        // Even if all 50 items from tick 1 failed and rotate to the back,
        // item 51 MUST still be first on tick 2 (never starved by new arrivals).
        for (j, c) in batch1 {
            q.push_back(j, c);
        }

        let batch2 = q.pop_front_up_to(Some(50));
        assert_eq!(batch2[0], (51, 51));
    }
}
