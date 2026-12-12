//! Supervisor: DB-layer operations for fork-based multi-process mode.
//!
//! Provides methods used by the Python-side Supervisor to:
//!   - register itself in the `processes` table
//!   - heartbeat
//!   - mark claimed executions of crashed children as failed
//!   - prune dead process rows

#![allow(dead_code)]

use crate::context::{AppContext, TableConfig};
use crate::entities::quebec_claimed_executions;
use crate::error::Result;
use crate::process::{ProcessInfo, ProcessTrait};
use crate::query_builder;
use crate::worker::Worker;
use async_trait::async_trait;
use sea_orm::{DatabaseConnection, DbErr, TransactionTrait};
use std::sync::Arc;

use tracing::{info, warn};

#[derive(Debug)]
pub struct Supervisor {
    pub ctx: Arc<AppContext>,
}

impl Supervisor {
    pub fn new(ctx: Arc<AppContext>) -> Self {
        Self { ctx }
    }

    /// Register the supervisor process in the `processes` table.
    /// Returns the new row id.
    pub async fn register(&self) -> Result<i64> {
        let db = self.ctx.get_db().await?;
        let process = self.on_start(db.as_ref()).await?;
        info!(
            "Supervisor registered: id={} pid={} hostname={:?}",
            process.id, process.pid, process.hostname
        );
        Ok(process.id)
    }

    /// Update heartbeat for a process row.
    pub async fn heartbeat_process(&self, process_id: i64) -> Result<()> {
        let db = self.ctx.get_db().await?;
        query_builder::processes::update_heartbeat(db.as_ref(), &self.ctx.table_config, process_id)
            .await?;
        Ok(())
    }

    /// Remove a process row.
    pub async fn deregister_process(&self, process_id: i64) -> Result<()> {
        let db = self.ctx.get_db().await?;
        query_builder::processes::delete_by_id(db.as_ref(), &self.ctx.table_config, process_id)
            .await?;
        Ok(())
    }

    /// Find the process row id for a given (pid, hostname), or None if not found.
    pub async fn lookup_process_id_by_pid(&self, pid: i32, hostname: &str) -> Result<Option<i64>> {
        let db = self.ctx.get_db().await?;
        let row = query_builder::processes::find_by_pid(
            db.as_ref(),
            &self.ctx.table_config,
            pid,
            hostname,
        )
        .await?;
        Ok(row.map(|m| m.id))
    }

    /// Mark all claimed executions for the given process row as failed, then prune the row.
    /// Returns number of claimed executions failed. `reason` overrides the
    /// generic "crashed" error text recorded on each failed execution.
    pub async fn fail_claimed_by_process_id(
        &self,
        process_id: i64,
        reason: Option<&str>,
    ) -> Result<u64> {
        let db = self.ctx.get_db().await?;
        let (failed, _) =
            fail_claimed_by_process_id_inner(&self.ctx, db.as_ref(), process_id, reason).await?;
        Ok(failed)
    }

    /// Convenience: look up by (pid, hostname) and fail. Returns 0 if no such row.
    pub async fn fail_claimed_by_pid(
        &self,
        pid: i32,
        hostname: &str,
        reason: Option<&str>,
    ) -> Result<u64> {
        let Some(process_id) = self.lookup_process_id_by_pid(pid, hostname).await? else {
            return Ok(0);
        };
        self.fail_claimed_by_process_id(process_id, reason).await
    }

    /// Periodic maintenance run by the supervisor itself. Mirrors Solid Queue's
    /// `Supervisor#launch_maintenance_task`: prune processes whose heartbeat has
    /// gone stale (failing their claimed executions) and then sweep any leftover
    /// orphaned claims whose process row is already gone.
    ///
    /// `exclude_process_id` is the supervisor's own row id, so it is not pruned.
    /// Returns (pruned_processes, orphaned_claims_failed).
    pub async fn run_maintenance(&self, exclude_process_id: Option<i64>) -> Result<(usize, usize)> {
        let db = self.ctx.get_db().await?;
        let table_config = self.ctx.table_config.clone();

        let threshold = chrono::Utc::now().naive_utc()
            - chrono::Duration::from_std(self.ctx.process_alive_threshold)
                .map_err(|e| crate::error::QuebecError::Other(e.into()))?;
        let stale = query_builder::processes::find_prunable(
            db.as_ref(),
            &table_config,
            threshold,
            exclude_process_id,
            self.ctx.use_skip_locked,
        )
        .await?;

        if !stale.is_empty() {
            info!(
                "Supervisor maintenance: checking {} stale process candidate(s) (no heartbeat since {})",
                stale.len(), threshold
            );
        }
        let mut pruned = 0usize;
        for p in stale {
            // Atomically delete the process row (only if still stale) AND list
            // its claimed executions in one short transaction:
            //   1. If the worker refreshed its heartbeat (or another pruner
            //      already deleted the row), `None` is returned and its claims
            //      are never touched.
            //   2. If listing `claimed_executions` fails transiently, the
            //      transaction rolls back the process delete so the stale row
            //      stays visible to the next maintenance tick.
            let claimed = match prune_process_and_list_claims(
                db.as_ref(),
                &table_config,
                p.id,
                Some(threshold),
            )
            .await
            {
                Ok(Some(claimed)) => claimed,
                Ok(None) => {
                    info!(
                        "Supervisor maintenance: skipped process {} (pid={}, host={:?}): heartbeat recovered or already pruned",
                        p.id, p.pid, p.hostname
                    );
                    continue;
                }
                Err(e) => {
                    warn!(
                        "Supervisor maintenance: failed to prune process {}: {}",
                        p.id, e
                    );
                    continue;
                }
            };
            pruned += 1;

            // Solid Queue's ProcessPrunedError: the row was reaped for a stale
            // heartbeat, not seen exiting, so say when it was last heard from.
            let reason = format!(
                "Process was found dead and pruned (last heartbeat at: {})",
                p.last_heartbeat_at
            );
            fail_claimed_for_pruned_process(
                &self.ctx,
                db.as_ref(),
                p.id,
                p.pid,
                p.hostname.as_deref(),
                &claimed,
                &reason,
            )
            .await;
        }

        // Any claimed row whose process is already gone is orphaned; fail it so
        // the job can be retried. Safety net for cases where process cleanup
        // raced or skipped releasing claims.
        let orphaned =
            query_builder::claimed_executions::find_orphaned(db.as_ref(), &table_config).await?;
        let found_orphaned = orphaned.len();
        if found_orphaned > 0 {
            info!(
                "Supervisor maintenance: failing {} orphaned claimed execution(s)",
                found_orphaned
            );
        }
        let mut orphaned_count = 0usize;
        for execution in orphaned {
            let job_id = execution.job_id;
            let exec_id = execution.id;
            // Per-row best-effort: a failing row (e.g. an experimental
            // queue-slot release error) must not abort the sweep of the
            // remaining orphaned rows. This is the crash-recovery safety net,
            // so one bad row is logged and skipped, left for the next
            // maintenance tick / another process to retry.
            let result = Worker::fail_claimed(
                &self.ctx,
                db.as_ref(),
                job_id,
                exec_id,
                "Process crashed or was killed before job completion",
            )
            .await;

            match result {
                Ok((true, released)) => {
                    crate::core::finish_released_batches(&self.ctx, db.as_ref(), released).await;
                    orphaned_count += 1
                }
                Ok((false, _)) => {}
                Err(e) => warn!(
                    "Supervisor maintenance: failed to reclaim orphaned execution {} (job {}): {}; leaving it for a later sweep",
                    exec_id, job_id, e
                ),
            }
        }

        Ok((pruned, orphaned_count))
    }
}

/// Error recorded on the claimed executions of a child that died without
/// a more specific reason. The hostname is optional on the process row.
fn crashed_message(process_id: i64, pid: i32, hostname: Option<&str>) -> String {
    let host = hostname.map(|h| format!(", host={h}")).unwrap_or_default();
    format!("Child process {process_id} (pid={pid}{host}) crashed")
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

async fn fail_claimed_by_process_id_inner(
    ctx: &Arc<AppContext>,
    db: &DatabaseConnection,
    process_id: i64,
    reason: Option<&str>,
) -> Result<(u64, u64)> {
    let table_config = ctx.table_config.clone();
    let process = query_builder::processes::find_by_id(db, &table_config, process_id).await?;
    let (process_pid, process_hostname) = match &process {
        Some(p) => (p.pid, p.hostname.clone()),
        None => {
            warn!(
                "Supervisor: process row {} not found, nothing to fail",
                process_id
            );
            return Ok((0, 0));
        }
    };

    // Unconditionally delete the process row and snapshot its claims in one
    // short transaction: this path is called when the OS confirmed the child
    // exited (so its heartbeat may still be recent), serializes against
    // concurrent pruners, and rolls back if listing claims fails transiently.
    let Some(claimed) = prune_process_and_list_claims(db, &table_config, process_id, None).await?
    else {
        warn!(
            "Supervisor: process row {} already pruned, skipping claim cleanup",
            process_id
        );
        return Ok((0, 0));
    };

    let error_msg = reason.map_or_else(
        || crashed_message(process_id, process_pid, process_hostname.as_deref()),
        str::to_string,
    );

    let failed = fail_claimed_for_pruned_process(
        ctx,
        db,
        process_id,
        process_pid,
        process_hostname.as_deref(),
        &claimed,
        &error_msg,
    )
    .await;

    Ok((failed, 1))
}

/// Fail all claimed executions belonging to a process row that has ALREADY
/// been deleted. Runs per-row best-effort so a single row's failure (e.g. an
/// experimental queue-slot release error) rolls back only that row and leaves
/// leftovers to the orphan-sweep (which matches claims whose process row no
/// longer exists).
async fn fail_claimed_for_pruned_process(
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
        let result = Worker::fail_claimed(ctx, db, job_id, execution_id, error_msg).await;

        match result {
            Ok((true, released)) => {
                crate::core::finish_released_batches(ctx, db, released).await;
                failed += 1
            }
            Ok((false, _)) => {}
            Err(e) => warn!(
                "Supervisor: failed to fail claimed execution {} (job {}) for process {}: {}; leaving it for the orphan-sweep",
                execution_id, job_id, process_id, e
            ),
        }
    }

    warn!(
        "Supervisor reaped process {} (pid={}, host={:?}), failed {} of {} claimed job(s)",
        process_id,
        process_pid,
        process_hostname,
        failed,
        claimed.len()
    );

    failed
}

#[async_trait]
impl ProcessTrait for Supervisor {
    fn ctx(&self) -> &Arc<AppContext> {
        &self.ctx
    }

    fn process_info(&self) -> ProcessInfo {
        ProcessInfo::new("Supervisor", "supervisor")
    }
}

#[cfg(test)]
mod tests {
    use super::{crashed_message, Supervisor};
    use crate::context::AppContext;
    use crate::{query_builder, schema_builder};
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DbBackend, Statement};
    use std::sync::Arc;

    async fn setup_sqlite_ctx() -> Arc<AppContext> {
        pyo3::Python::initialize();
        let mut opt = ConnectOptions::new("sqlite::memory:");
        opt.max_connections(1);
        let db = Arc::new(Database::connect(opt.clone()).await.unwrap());
        let ctx = Arc::new(AppContext::new(
            crate::database_url::DatabaseUrl::parse("sqlite::memory:").unwrap(),
            Some(db.clone()),
            opt,
            None,
        ));
        schema_builder::setup_database(db.as_ref(), &ctx.table_config)
            .await
            .unwrap();
        ctx
    }

    async fn seed_worker_with_claim(
        ctx: &AppContext,
        pid: i32,
        name: &str,
        stale: bool,
    ) -> (i64, i64) {
        let db = ctx.get_db().await.unwrap();
        let tc = &ctx.table_config;
        let proc_id = query_builder::processes::insert(
            db.as_ref(),
            tc,
            "Worker",
            pid,
            Some("test-host"),
            None,
            name,
        )
        .await
        .unwrap();
        if stale {
            db.execute_raw(Statement::from_string(
                DbBackend::Sqlite,
                format!(
                    "UPDATE {} SET last_heartbeat_at = '2000-01-01 00:00:00.000000' WHERE id = {}",
                    tc.processes, proc_id
                ),
            ))
            .await
            .unwrap();
        }
        let job_id = query_builder::jobs::insert(
            db.as_ref(),
            tc,
            "default",
            "TestJob",
            Some("[]"),
            0,
            Some(&format!("ajid-{name}")),
            None,
            None,
            None,
        )
        .await
        .unwrap();
        query_builder::claimed_executions::insert(
            db.as_ref(),
            tc,
            job_id,
            Some(proc_id),
            chrono::Utc::now().naive_utc(),
        )
        .await
        .unwrap();
        (proc_id, job_id)
    }

    #[test]
    fn crashed_message_prints_hostname_without_option_wrapper() {
        assert_eq!(
            crashed_message(7, 4242, Some("web-1")),
            "Child process 7 (pid=4242, host=web-1) crashed"
        );
        assert_eq!(
            crashed_message(7, 4242, None),
            "Child process 7 (pid=4242) crashed"
        );
    }

    #[tokio::test]
    async fn run_maintenance_skips_process_whose_heartbeat_recovers_mid_sweep() {
        let ctx = setup_sqlite_ctx().await;
        let db = ctx.get_db().await.unwrap();
        let tc = &ctx.table_config;

        let (proc_a, job_a) = seed_worker_with_claim(&ctx, 1001, "worker-a", true).await;
        let (proc_b, job_b) = seed_worker_with_claim(&ctx, 1002, "worker-b", true).await;

        // Simulate Worker B refreshing its heartbeat while Supervisor is
        // pruning Worker A (after both were returned by `find_prunable`).
        let fresh_ts = chrono::Utc::now()
            .naive_utc()
            .format("%Y-%m-%d %H:%M:%S%.6f")
            .to_string();
        db.execute_raw(Statement::from_string(
            DbBackend::Sqlite,
            format!(
                "CREATE TRIGGER recover_b_on_a_prune \
                 AFTER DELETE ON {table} \
                 WHEN OLD.id = {proc_a} \
                 BEGIN \
                   UPDATE {table} SET last_heartbeat_at = '{fresh_ts}' WHERE id = {proc_b}; \
                 END;",
                table = tc.processes
            ),
        ))
        .await
        .unwrap();

        let sup = Supervisor::new(ctx.clone());
        let (pruned, orphaned) = sup.run_maintenance(None).await.unwrap();
        assert_eq!((pruned, orphaned), (1, 0));

        // Worker A: pruned and its claimed job moved to failed_executions.
        assert!(
            query_builder::processes::find_by_id(db.as_ref(), tc, proc_a)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job_a)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job_a)
                .await
                .unwrap()
                .is_some()
        );

        // Worker B: heartbeat recovered before its turn, so both its process
        // row and its claimed execution must remain untouched.
        assert!(
            query_builder::processes::find_by_id(db.as_ref(), tc, proc_b)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job_b)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job_b)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn fail_claimed_by_process_id_reaps_crashed_child_with_fresh_heartbeat() {
        let ctx = setup_sqlite_ctx().await;
        let db = ctx.get_db().await.unwrap();
        let tc = &ctx.table_config;

        let (proc_id, job_id) = seed_worker_with_claim(&ctx, 2001, "worker-fresh", false).await;

        let sup = Supervisor::new(ctx.clone());
        let failed = sup
            .fail_claimed_by_process_id(proc_id, Some("Child killed by SIGKILL"))
            .await
            .unwrap();
        assert_eq!(failed, 1);

        assert!(
            query_builder::processes::find_by_id(db.as_ref(), tc, proc_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::claimed_executions::find_by_job_id(db.as_ref(), tc, job_id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            query_builder::failed_executions::find_by_job_id(db.as_ref(), tc, job_id)
                .await
                .unwrap()
                .is_some()
        );
    }
}
