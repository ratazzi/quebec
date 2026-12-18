//! Supervisor: DB-layer operations for fork-based multi-process mode.
//!
//! Provides methods used by the Python-side Supervisor to:
//!   - register itself in the `processes` table
//!   - heartbeat
//!   - mark claimed executions of crashed children as failed
//!   - prune dead process rows

#![allow(dead_code)]

use crate::context::AppContext;
use crate::error::{QuebecError, Result};
use crate::mysql_session::mysql_error_number;
use crate::process::{
    fail_claimed_for_pruned_process, prune_process_and_list_claims, ProcessInfo, ProcessTrait,
};
use crate::query_builder;
use crate::worker::Worker;
use async_trait::async_trait;
use sea_orm::sqlx::mysql::{MySqlConnectOptions, MySqlConnection};
use sea_orm::sqlx::postgres::{PgConnectOptions, PgConnection};
use sea_orm::sqlx::{self, Connection};
use sea_orm::{DatabaseConnection, DbBackend};
use std::sync::Arc;

use tracing::{debug, info, warn};

/// Pooled connections each process of a supervised fleet may hold.
#[derive(Debug, Default)]
pub struct FleetShape {
    /// One entry per worker process.
    pub workers: Vec<u32>,
    /// One entry per dispatcher or scheduler process.
    pub control: Vec<u32>,
}

impl FleetShape {
    /// Database connections the fleet may hold at once under load. A worker
    /// that listens for NOTIFY keeps one connection outside its pool, and
    /// the supervisor itself holds one.
    pub fn peak_connections(&self, listen: bool) -> i64 {
        let pooled: i64 = self
            .workers
            .iter()
            .chain(&self.control)
            .map(|&n| i64::from(n))
            .sum();
        let listeners = if listen { self.workers.len() as i64 } else { 0 };
        pooled + listeners + 1
    }
}

/// The server's connection limit, the slots it keeps for superusers, and
/// how many client connections are open now.
#[derive(Debug, PartialEq)]
pub struct ServerConnections {
    pub max: i64,
    pub reserved: i64,
    pub in_use: i64,
}

impl ServerConnections {
    /// Slots left for this fleet, not counting `own` connections the
    /// caller already holds (they are part of the fleet's estimate).
    pub fn free_for_fleet(&self, own: i64) -> i64 {
        self.max - self.reserved - (self.in_use - own).max(0)
    }
}

/// Longest the advisory connection budget check may hold up startup.
const BUDGET_CHECK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Read the server's connection limits; `None` on SQLite, which has none.
///
/// Asks over a connection of its own, dropped when the caller gives up. A
/// pooled one would keep its slot until the server answered, and so starve a
/// small pool for as long as the server is blocked.
async fn server_connections(
    db: &DatabaseConnection,
) -> std::result::Result<Option<ServerConnections>, sqlx::Error> {
    match db.get_database_backend() {
        DbBackend::Postgres => {
            let options = db.get_postgres_connection_pool().connect_options();
            postgres_connections(&options).await.map(Some)
        }
        DbBackend::MySql => {
            let options = db.get_mysql_connection_pool().connect_options();
            mysql_connections(&options).await.map(Some)
        }
        _ => Ok(None),
    }
}

/// Whether the server turned a new connection away because a connection
/// limit is reached, be it the server's, the database's or the user's.
fn is_out_of_connections(e: &sqlx::Error) -> bool {
    let Some(db) = e.as_database_error() else {
        return false;
    };
    match mysql_error_number(e) {
        // ER_CON_COUNT_ERROR, ER_TOO_MANY_USER_CONNECTIONS
        Some(1040 | 1203) => true,
        // ER_USER_LIMIT_REACHED covers an account's hourly quotas as well; the
        // message names the resource.
        Some(1226) => db.message().contains("max_user_connections"),
        Some(_) => false,
        // PostgreSQL's too_many_connections
        None => db.code().as_deref() == Some("53300"),
    }
}

/// PostgreSQL hides `backend_type` of other users' sessions from an ordinary
/// role, so a session on a database with no visible type counts as a client.
async fn postgres_connections(
    options: &PgConnectOptions,
) -> std::result::Result<ServerConnections, sqlx::Error> {
    let mut conn = PgConnection::connect_with(options).await?;
    let mut tx = conn.begin().await?;
    // Ends the query on the server too if it blocks. LOCAL, so that behind a
    // transaction pooler it doesn't outlive this transaction.
    let limit = format!(
        "SET LOCAL statement_timeout = {}",
        BUDGET_CHECK_TIMEOUT.as_millis()
    );
    sqlx::query(sqlx::AssertSqlSafe(limit))
        .execute(&mut *tx)
        .await?;
    let (max, reserved, in_use) = sqlx::query_as(
        "SELECT current_setting('max_connections')::bigint, \
                current_setting('superuser_reserved_connections')::bigint \
                  + COALESCE(current_setting('reserved_connections', true)::bigint, 0), \
                (SELECT count(*) FROM pg_stat_activity \
                  WHERE datid IS NOT NULL \
                    AND COALESCE(backend_type, 'client backend') = 'client backend')",
    )
    .fetch_one(&mut *tx)
    .await?;
    tx.rollback().await?;
    conn.close().await?;
    Ok(ServerConnections {
        max,
        reserved,
        in_use,
    })
}

async fn mysql_connections(
    options: &MySqlConnectOptions,
) -> std::result::Result<ServerConnections, sqlx::Error> {
    let mut conn = MySqlConnection::connect_with(options).await?;
    let (max,): (i64,) = sqlx::query_as("SELECT CAST(@@max_connections AS SIGNED)")
        .fetch_one(&mut conn)
        .await?;
    // Global status, unlike PROCESSLIST, counts every client's threads
    // without the PROCESS privilege, and needs no performance_schema.
    let (_, threads): (String, String) =
        sqlx::query_as("SHOW GLOBAL STATUS LIKE 'Threads_connected'")
            .fetch_one(&mut conn)
            .await?;
    let in_use = threads
        .parse()
        .map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
    conn.close().await?;
    Ok(ServerConnections {
        max,
        reserved: 0,
        in_use,
    })
}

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

    /// Warn when `fleet` may need more database connections than the server
    /// has free. Advisory: the fleet still starts, but once the server runs
    /// out, processes wait on connection acquire timeouts under load.
    /// Returns the estimate and the free connections (0 if the server refuses
    /// new ones); `None` on SQLite. A server that doesn't answer within
    /// `BUDGET_CHECK_TIMEOUT` is an error.
    pub async fn check_connection_budget(&self, fleet: &FleetShape) -> Result<Option<(i64, i64)>> {
        let db = self.ctx.get_db().await?;
        let listen = self.ctx.use_listen_notify && self.ctx.dsn.is_postgres();
        let estimate = fleet.peak_connections(listen);
        let summary = format!(
            "{} worker, {} dispatcher/scheduler process(es) and the supervisor",
            fleet.workers.len(),
            fleet.control.len(),
        );
        let limits = tokio::time::timeout(BUDGET_CHECK_TIMEOUT, server_connections(db.as_ref()))
            .await
            .map_err(|_| QuebecError::Timeout("reading the server's connection limits".into()))?;
        let server = match limits {
            Ok(Some(server)) => server,
            Ok(None) => return Ok(None),
            Err(e) if is_out_of_connections(&e) => {
                warn!(
                    "Connection budget: this fleet ({summary}) may hold up to {estimate} \
                     database connections under load, but the server is already refusing new \
                     ones: {e}. Raise its connection limit or free some connections; \
                     otherwise processes may fail to connect."
                );
                return Ok(Some((estimate, 0)));
            }
            Err(e) => {
                return Err(QuebecError::runtime(format!(
                    "reading the server's connection limits: {e}"
                )))
            }
        };
        // `in_use` already has the supervisor's own connection and the probe's.
        let free = server.free_for_fleet(2);
        if estimate > free {
            warn!(
                "Connection budget: this fleet ({summary}) may hold up to {estimate} database \
                 connections under load, but the server has about {free} free \
                 (max_connections={}, {} reserved, {} in use). Raise max_connections, or run \
                 fewer worker processes or threads; otherwise processes may time out \
                 acquiring connections under load.",
                server.max, server.reserved, server.in_use,
            );
        } else {
            debug!(
                "Connection budget: this fleet ({summary}) may hold up to {estimate} \
                 connections; the server has about {free} free"
            );
        }
        Ok(Some((estimate, free)))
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
    use super::{crashed_message, FleetShape, ServerConnections};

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

    #[test]
    fn peak_counts_pools_listeners_and_the_supervisor() {
        // Eight 10-thread workers and a dispatcher.
        let fleet = FleetShape {
            workers: vec![12; 8],
            control: vec![5],
        };
        assert_eq!(fleet.peak_connections(true), 8 * (12 + 1) + 5 + 1);
        assert_eq!(fleet.peak_connections(false), 8 * 12 + 5 + 1);
    }

    #[test]
    fn free_slots_exclude_reserved_and_other_clients() {
        let server = ServerConnections {
            max: 100,
            reserved: 3,
            in_use: 6,
        };
        // The supervisor's own connection is not another client's.
        assert_eq!(server.free_for_fleet(1), 92);
        assert_eq!(server.free_for_fleet(10), 97);
    }
}
