use crate::context::{AppContext, TableConfig};
use crate::entities::quebec_claimed_executions;
use crate::entities::quebec_processes;
use crate::error::Result;
use crate::query_builder;
use async_trait::async_trait;
use sea_orm::{DatabaseConnection, DbErr, TransactionTrait};
use std::process::Command;
use std::sync::{Arc, OnceLock};

#[cfg(feature = "python")]
use pyo3::prelude::*;

#[cfg(feature = "python")]
use tracing::trace;
use tracing::{info, warn};

/// Short revision identifier of the process at the time the first call
/// landed. Currently probed once via `git rev-parse --short HEAD` and cached
/// for the lifetime of the process; returns ``None`` if git is unavailable,
/// the cwd is not a git repo, or the command fails. Surfaced in the worker's
/// heartbeat metadata so the control plane can show which revision each
/// process is running.
pub fn process_revision() -> Option<&'static str> {
    static CACHE: OnceLock<Option<String>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            let output = Command::new("git")
                .args(["rev-parse", "--short", "HEAD"])
                .output()
                .ok()?;
            if !output.status.success() {
                return None;
            }
            let sha = String::from_utf8(output.stdout).ok()?;
            let trimmed = sha.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        })
        .as_deref()
}

/// Build the JSON metadata blob written to the `processes.metadata` column
/// each heartbeat. Includes ``revision`` whenever :func:`process_revision`
/// returns a value, plus ``quiet:true`` when the caller passes ``quiet =
/// true``. Returns ``None`` when all fields would be absent so the column
/// stays untouched.
pub fn build_runtime_metadata(quiet: bool) -> Option<String> {
    build_runtime_metadata_with_memory(quiet, None, None)
}

pub fn build_runtime_metadata_with_memory(
    quiet: bool,
    recycle_reason: Option<&str>,
    rss_bytes: Option<u64>,
) -> Option<String> {
    build_runtime_metadata_full(quiet, recycle_reason, rss_bytes, None)
}

/// Read-only cgroup v2 counters attached to a heartbeat. Every field is
/// optional: a non-cgroup host reports none, an older kernel has no
/// `memory.peak`, and `nr_throttled` only appears once the cpu controller is
/// enabled for the cgroup.
#[derive(Debug, Clone, Default)]
pub struct CgroupMetrics {
    /// Which cgroup these counters describe. Reported so the control plane can
    /// tell "this worker used 1.6 GiB" apart from "this worker shares a cgroup
    /// that used 1.6 GiB" — the latter is what every process reports when the
    /// per-worker leaves were never created.
    pub path: Option<String>,
    pub current_bytes: Option<u64>,
    pub peak_bytes: Option<u64>,
    pub memory_max: Option<u64>,
    pub memory_high: Option<u64>,
    pub oom_kill: Option<u64>,
    pub high_events: Option<u64>,
    pub max_events: Option<u64>,
    pub cpu_usage_usec: Option<u64>,
    pub cpu_nr_throttled: Option<u64>,
}

impl CgroupMetrics {
    /// Sample this process's own cgroup: six small reads under `/sys/fs/cgroup`.
    ///
    /// The directory is resolved once and reused for all of them. Resolving it
    /// costs a full read of `/proc/mounts` — which grows with the host's mount
    /// count — so doing it per file would make a heartbeat far from cheap. It
    /// is still not *cached* across samples: a supervised child is migrated
    /// into its leaf right after fork, so a value held onto would be wrong.
    pub fn sample() -> Self {
        // Short-circuit off a cgroup v2 host so a heartbeat does not attempt
        // half a dozen reads that can only fail.
        let Some(dir) = crate::memory::cgroup_v2_self_path() else {
            return Self::default();
        };
        let events = crate::memory::cgroup_memory_events(&dir);
        let cpu = crate::memory::cgroup_cpu_stat(&dir);
        Self {
            path: Some(dir.to_string_lossy().into_owned()),
            current_bytes: crate::memory::cgroup_memory_current(&dir),
            peak_bytes: crate::memory::cgroup_memory_peak(&dir),
            memory_max: crate::memory::cgroup_memory_max(&dir),
            memory_high: crate::memory::cgroup_memory_high(&dir),
            oom_kill: events.map(|e| e.oom_kill),
            high_events: events.map(|e| e.high),
            max_events: events.map(|e| e.max),
            cpu_usage_usec: cpu.map(|c| c.usage_usec),
            cpu_nr_throttled: cpu.map(|c| c.nr_throttled),
        }
    }

    fn is_empty(&self) -> bool {
        self.current_bytes.is_none()
            && self.peak_bytes.is_none()
            && self.memory_max.is_none()
            && self.memory_high.is_none()
            && self.oom_kill.is_none()
            && self.cpu_usage_usec.is_none()
    }
}

pub fn build_runtime_metadata_full(
    quiet: bool,
    recycle_reason: Option<&str>,
    rss_bytes: Option<u64>,
    cgroup: Option<CgroupMetrics>,
) -> Option<String> {
    let revision = process_revision();
    let cgroup = cgroup.filter(|c| !c.is_empty());
    if !quiet
        && revision.is_none()
        && recycle_reason.is_none()
        && rss_bytes.is_none()
        && cgroup.is_none()
    {
        return None;
    }
    let mut obj = serde_json::Map::new();
    if quiet {
        obj.insert("quiet".to_string(), serde_json::Value::Bool(true));
    }
    if let Some(s) = revision {
        obj.insert(
            "revision".to_string(),
            serde_json::Value::String(s.to_string()),
        );
    }
    if let Some(reason) = recycle_reason {
        obj.insert(
            "recycle_reason".to_string(),
            serde_json::Value::String(reason.to_string()),
        );
    }
    if let Some(bytes) = rss_bytes {
        let mb = bytes.saturating_add(1024 * 1024 - 1) / (1024 * 1024);
        obj.insert("rss_bytes".to_string(), serde_json::Value::from(bytes));
        obj.insert("rss_mb".to_string(), serde_json::Value::from(mb));
    }
    if let Some(cgroup) = cgroup {
        let mut put = |key: &str, value: Option<u64>| {
            if let Some(value) = value {
                obj.insert(key.to_string(), serde_json::Value::from(value));
            }
        };
        put("cgroup_current_bytes", cgroup.current_bytes);
        put("cgroup_peak_bytes", cgroup.peak_bytes);
        put("cgroup_memory_max", cgroup.memory_max);
        put("cgroup_memory_high", cgroup.memory_high);
        put("cgroup_oom_kill", cgroup.oom_kill);
        put("cgroup_high_events", cgroup.high_events);
        put("cgroup_max_events", cgroup.max_events);
        put("cpu_usage_usec", cgroup.cpu_usage_usec);
        put("cpu_nr_throttled", cgroup.cpu_nr_throttled);
        if let Some(path) = cgroup.path {
            obj.insert("cgroup_path".to_string(), serde_json::Value::String(path));
        }
    }
    serde_json::to_string(&serde_json::Value::Object(obj)).ok()
}

#[cfg(feature = "python")]
pub fn is_running_in_pyo3() -> bool {
    let result = std::panic::catch_unwind(|| {
        Python::attach(|_py| {
            // If GIL can be acquired, assume running in PyO3 environment
            true
        })
    });
    result.unwrap_or(false) // Return false if panic occurs
}

/// Process information for registration
#[derive(Debug, Clone)]
pub struct ProcessInfo {
    /// Process kind (e.g., "Worker", "Dispatcher", "Scheduler")
    pub kind: String,
    /// Process name (e.g., "worker", "dispatcher", "scheduler")
    pub name: String,
}

impl ProcessInfo {
    pub fn new(kind: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            kind: kind.into(),
            name: name.into(),
        }
    }
}

/// Trait for background processes with lifecycle management
///
/// Implementors should provide:
/// - `ctx()`: Access to the application context
/// - `process_info()`: Process identification info
///
/// Default implementations are provided for:
/// - `on_start()`: Register process in database
/// - `heartbeat()`: Update process heartbeat
/// - `on_stop()`: Deregister process from database
/// Whether a heartbeat last persisted at `last` is past `threshold` at
/// `now`: the pruners' own test (`last_heartbeat_at < now - threshold`),
/// taken a little early, at the threshold itself, as Solid Queue's
/// `presumed_dead?` does.
fn heartbeat_expired(
    last: chrono::NaiveDateTime,
    threshold: std::time::Duration,
    now: chrono::NaiveDateTime,
) -> bool {
    chrono::Duration::from_std(threshold)
        .map(|threshold| last <= now - threshold)
        .unwrap_or(false)
}

#[async_trait]
pub trait ProcessTrait: Send + Sync {
    /// Get the application context
    fn ctx(&self) -> &Arc<AppContext>;

    /// Get process identification info
    fn process_info(&self) -> ProcessInfo;

    /// Called when process starts - registers in database
    async fn on_start(&self, db: &DatabaseConnection) -> Result<quebec_processes::Model> {
        let info = self.process_info();
        let ctx = self.ctx();
        let table_config = ctx.table_config.clone();

        let process = db
            .transaction::<_, quebec_processes::Model, DbErr>(|txn| {
                let hostname = Self::get_hostname();
                let pid = Self::get_pid();
                let metadata = Self::get_metadata();
                let kind = info.kind.clone();
                let name = info.name.clone();

                Box::pin(async move {
                    let process_id = query_builder::processes::insert(
                        txn,
                        &table_config,
                        &kind,
                        pid,
                        hostname.as_deref(),
                        metadata.as_deref(),
                        &name,
                    )
                    .await?;

                    let process =
                        query_builder::processes::find_by_id(txn, &table_config, process_id)
                            .await?
                            .ok_or_else(|| {
                                DbErr::Custom("Failed to find inserted process".to_string())
                            })?;

                    Ok(process)
                })
            })
            .await?;

        info!(
            "Process started: name={} pid={} hostname={:?}",
            process.name, process.pid, process.hostname
        );

        Ok(process)
    }

    fn get_hostname() -> Option<String> {
        hostname::get()
            .map(|h| h.to_string_lossy().to_string())
            .ok()
    }

    fn get_pid() -> i32 {
        std::process::id() as i32
    }

    fn get_tid() -> String {
        let tid = format!("{:?}", std::thread::current().id());

        #[cfg(feature = "python")]
        {
            if is_running_in_pyo3() {
                let mut thread_id: u64 = 0;
                Python::attach(|py| {
                    thread_id = PyModule::import(py, "threading")
                        .and_then(|threading| threading.getattr("get_ident"))
                        .and_then(|bound| bound.call0())
                        .and_then(|ident| ident.extract::<u64>())
                        .unwrap_or(0);
                });

                let py_tid = format!("{thread_id}");
                trace!("python thread_id: {:?}", py_tid);
                return py_tid;
            }
        }

        tid
    }

    // TODO: Will be used when Supervisor process management is implemented
    #[allow(dead_code)]
    fn get_supervisor_id() -> Option<i64> {
        None
    }

    fn get_metadata() -> Option<String> {
        None
    }

    /// Runtime metadata refreshed every heartbeat. Default surfaces the
    /// process's revision (see :func:`process_revision`) when one is
    /// available; override to merge in role-specific dynamic state — e.g.
    /// Worker also reports `quiet:true` while in quiet mode.
    fn runtime_metadata(&self) -> Option<String> {
        build_runtime_metadata(false)
    }

    /// Write the heartbeat. Like Solid Queue's `Registrable#heartbeat`, a
    /// process stops, to be replaced, when its registration is gone or, if
    /// the heartbeat keeps failing, once the pruners must consider it dead.
    async fn heartbeat(
        &self,
        db: &DatabaseConnection,
        process: &quebec_processes::Model,
    ) -> Result<()> {
        let ctx = self.ctx();
        let metadata = self.runtime_metadata();
        // Taken before the write, so it is never later than what was stored.
        let attempted_at = chrono::Utc::now().naive_utc();
        let rows = match query_builder::processes::update_heartbeat_with_metadata(
            db,
            &ctx.table_config,
            process.id,
            metadata.as_deref(),
        )
        .await
        {
            Ok(rows) => rows,
            Err(e) => {
                // A dropped connection keeps us from even finding out whether
                // the registration is still there. Once the last heartbeat that
                // got through is past the alive threshold, pruners consider
                // this process dead and may already have failed its claims.
                if self.presumed_dead(process) {
                    warn!(
                        "Process {} (pid={}) could not write a heartbeat within the alive threshold; \
                         stopping, as it is presumed dead",
                        process.id, process.pid
                    );
                    ctx.graceful_shutdown.cancel();
                }
                return Err(e.into());
            }
        };
        if rows == 0 {
            // Our registration is gone: pruned after a stale heartbeat, or
            // deregistered by an operator. Stop rather than claim under a
            // process that no longer exists, where the next orphan sweep would
            // fail the jobs; a supervised child is then replaced by its
            // supervisor, and a standalone process exits.
            warn!(
                "Process row {} (pid={}) no longer exists; initiating graceful shutdown",
                process.id, process.pid
            );
            ctx.graceful_shutdown.cancel();
        } else {
            ctx.record_persisted_heartbeat(process.id, attempted_at);
        }
        Ok(())
    }

    /// Whether the pruners must consider this process dead: its last
    /// heartbeat that reached the database is past `process_alive_threshold`,
    /// as Solid Queue's `presumed_dead?` checks.
    fn presumed_dead(&self, process: &quebec_processes::Model) -> bool {
        let ctx = self.ctx();
        let last = ctx
            .persisted_heartbeat(process.id)
            .unwrap_or(process.last_heartbeat_at);
        heartbeat_expired(
            last,
            ctx.process_alive_threshold,
            chrono::Utc::now().naive_utc(),
        )
    }

    async fn on_stop(
        &self,
        db: &DatabaseConnection,
        process: &quebec_processes::Model,
    ) -> Result<()> {
        let process_name = process.name.clone();
        let process_pid = process.pid;
        let process_hostname = process.hostname.clone();

        // Delete the process record
        let ctx = self.ctx();
        query_builder::processes::delete_by_id(db, &ctx.table_config, process.id).await?;
        ctx.forget_persisted_heartbeat(process.id);

        info!(
            "Process stopped: name={} pid={} hostname={:?}",
            process_name, process_pid, process_hostname
        );

        Ok(())
    }
}

/// Atomically delete `process_id` (optionally gated on `last_heartbeat_at <
/// stale_before`) and load its claimed executions in a single short
/// transaction. Returns `Ok(None)` if the row did not match (heartbeat
/// recovered or already pruned). If loading claims fails transiently, the
/// transaction rolls back the process delete so the next maintenance tick can
/// retry cleanly instead of stranding claims on standalone workers.
pub(crate) async fn prune_process_and_list_claims(
    db: &DatabaseConnection,
    table_config: &TableConfig,
    process_id: i64,
    stale_before: Option<chrono::NaiveDateTime>,
) -> std::result::Result<Option<Vec<quebec_claimed_executions::Model>>, DbErr> {
    let table_config = table_config.clone();
    db.transaction::<_, Option<Vec<quebec_claimed_executions::Model>>, DbErr>(|txn| {
        Box::pin(async move {
            let deleted = match stale_before {
                Some(threshold) => {
                    query_builder::processes::prune_if_stale(
                        txn,
                        &table_config,
                        process_id,
                        threshold,
                    )
                    .await?
                }
                None => query_builder::processes::prune(txn, &table_config, process_id).await?,
            };
            if deleted == 0 {
                return Ok(None);
            }
            let claimed = query_builder::claimed_executions::find_by_process_id(
                txn,
                &table_config,
                process_id,
            )
            .await?;
            Ok(Some(claimed))
        })
    })
    .await
    .map_err(crate::dispatcher::flatten_txn_err)
}

/// Fail all claimed executions belonging to a process row that has ALREADY
/// been deleted. Runs per-row best-effort so a single row's failure (e.g. an
/// experimental queue-slot release error) rolls back only that row and leaves
/// leftovers to the orphan-sweep (which matches claims whose process row no
/// longer exists).
pub(crate) async fn fail_claimed_for_pruned_process(
    ctx: &Arc<AppContext>,
    db: &DatabaseConnection,
    process_id: i64,
    process_pid: i32,
    process_hostname: Option<&str>,
    claimed: &[quebec_claimed_executions::Model],
    error_msg: &str,
) -> u64 {
    let mut failed = 0u64;
    for execution in claimed {
        let job_id = execution.job_id;
        let execution_id = execution.id;
        let result =
            crate::worker::Worker::fail_claimed(ctx, db, job_id, execution_id, error_msg).await;

        match result {
            Ok((true, released)) => {
                crate::core::finish_released_batches(ctx, db, released).await;
                failed += 1
            }
            Ok((false, _)) => {}
            Err(e) => warn!(
                "Failed to fail claimed execution {} (job {}) for process {}: {}; leaving it for the orphan-sweep",
                execution_id, job_id, process_id, e
            ),
        }
    }

    warn!(
        "Reaped process {} (pid={}, host={:?}), failed {} of {} claimed job(s)",
        process_id,
        process_pid,
        process_hostname,
        failed,
        claimed.len()
    );

    failed
}

#[cfg(test)]
mod heartbeat_expiry_tests {
    use super::heartbeat_expired;
    use std::time::Duration;

    fn at(secs: i64) -> chrono::NaiveDateTime {
        chrono::DateTime::from_timestamp(secs, 0)
            .unwrap()
            .naive_utc()
    }

    #[test]
    fn a_recent_heartbeat_is_alive() {
        assert!(!heartbeat_expired(
            at(1_000),
            Duration::from_secs(300),
            at(1_299)
        ));
    }

    #[test]
    fn a_heartbeat_at_the_threshold_is_presumed_dead() {
        assert!(heartbeat_expired(
            at(1_000),
            Duration::from_secs(300),
            at(1_300)
        ));
    }

    #[test]
    fn a_heartbeat_past_the_threshold_is_presumed_dead() {
        assert!(heartbeat_expired(
            at(1_000),
            Duration::from_secs(300),
            at(5_000)
        ));
    }

    #[test]
    fn an_unrepresentable_threshold_never_expires() {
        assert!(!heartbeat_expired(at(1_000), Duration::MAX, at(5_000)));
    }
}
