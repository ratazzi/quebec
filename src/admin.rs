//! Administrative operations shared by the Python API (`PyQuebec`) and the
//! control plane. Each function owns the transaction and the post-commit
//! batch completion check, so both front-ends only translate arguments and
//! results.

use chrono::NaiveDateTime;
use sea_orm::{ConnectionTrait, DbErr, Statement, TransactionTrait, Value};
use std::sync::Arc;
use tracing::{info, warn};

use crate::context::{AppContext, ScheduledEntry};
use crate::dialect::Dialect;
use crate::entities::quebec_failed_executions::{Discardable, Entity as FailedExecutionEntity};
use crate::error::{QuebecError, Result};
use crate::query_builder;

/// Which column identifies an execution row: its own `id` (control plane
/// URLs) or the `job_id` it belongs to (Python API).
#[derive(Debug, Clone, Copy)]
pub enum ExecutionKey {
    Id(i64),
    JobId(i64),
}

/// Optional AND-combined filters for bulk failed-job operations.
#[derive(Debug, Clone, Default)]
pub struct FailedFilter {
    pub class_name: Option<String>,
    pub queue_name: Option<String>,
    pub since: Option<NaiveDateTime>,
    pub until: Option<NaiveDateTime>,
    pub error_like: Option<String>,
}

/// Retry a single failed job. Returns false when no failed execution exists.
pub async fn retry_failed(ctx: &Arc<AppContext>, job_id: i64) -> Result<bool> {
    let db = ctx.get_db().await?;
    let txn_ctx = ctx.clone();
    let (retried, released) = db
        .transaction::<_, (bool, Option<i64>), DbErr>(|txn| {
            Box::pin(async move {
                let table_config = &txn_ctx.table_config;
                match query_builder::failed_executions::find_by_job_id(txn, table_config, job_id)
                    .await?
                {
                    Some(model) => {
                        model
                            .retry_releasing_batch(txn, table_config, &txn_ctx)
                            .await
                    }
                    None => Ok((false, None)),
                }
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(retried)
}

/// Discard a single failed job. Returns false when no failed execution exists.
pub async fn discard_failed(ctx: &Arc<AppContext>, job_id: i64) -> Result<bool> {
    let db = ctx.get_db().await?;
    let table_config = ctx.table_config.clone();
    let (discarded, released) = db
        .transaction::<_, (bool, Option<i64>), DbErr>(|txn| {
            Box::pin(async move {
                let Some(model) =
                    query_builder::failed_executions::find_by_job_id(txn, &table_config, job_id)
                        .await?
                else {
                    return Ok((false, None));
                };
                model.discard(txn, &table_config).await
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(discarded)
}

/// Retry every failed job matching `filter`; returns the number retried.
pub async fn retry_all_failed(ctx: &Arc<AppContext>, filter: FailedFilter) -> Result<u64> {
    let db = ctx.get_db().await?;
    let txn_ctx = ctx.clone();
    let (count, released) = db
        .transaction::<_, (u64, Vec<i64>), DbErr>(|txn| {
            Box::pin(async move {
                FailedExecutionEntity
                    .retry_all_releasing_batches(
                        txn,
                        &txn_ctx.table_config,
                        &txn_ctx,
                        filter.class_name.as_deref(),
                        filter.queue_name.as_deref(),
                        filter.since,
                        filter.until,
                        filter.error_like.as_deref(),
                    )
                    .await
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(count)
}

/// Discard every failed job matching `filter`; returns the number discarded.
pub async fn discard_all_failed(ctx: &Arc<AppContext>, filter: FailedFilter) -> Result<u64> {
    let db = ctx.get_db().await?;
    let table_config = ctx.table_config.clone();
    let (count, released) = db
        .transaction::<_, (u64, Vec<i64>), DbErr>(|txn| {
            Box::pin(async move {
                FailedExecutionEntity
                    .discard_all(
                        txn,
                        &table_config,
                        filter.class_name.as_deref(),
                        filter.queue_name.as_deref(),
                        filter.since,
                        filter.until,
                        filter.error_like.as_deref(),
                    )
                    .await
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(count)
}

/// Pause a queue. Idempotent; returns true if a new pause row was inserted.
pub async fn pause_queue(ctx: &AppContext, queue_name: &str) -> Result<bool> {
    let db = ctx.get_db().await?;
    let inserted_id = query_builder::pauses::insert(
        db.as_ref(),
        &ctx.table_config,
        queue_name,
        chrono::Utc::now().naive_utc(),
    )
    .await?;
    Ok(inserted_id != 0)
}

/// Resume a queue; returns true if a pause row was removed.
pub async fn resume_queue(ctx: &AppContext, queue_name: &str) -> Result<bool> {
    let db = ctx.get_db().await?;
    let deleted =
        query_builder::pauses::delete_by_queue_name(db.as_ref(), &ctx.table_config, queue_name)
            .await?;
    Ok(deleted > 0)
}

/// Pause every queue that has at least one job; returns how many were newly
/// paused. Reads the queue set straight from the jobs table so a queue
/// created moments ago is not missed.
pub async fn pause_all(ctx: &AppContext) -> Result<u64> {
    let db = ctx.get_db().await?;
    let table_config = &ctx.table_config;
    let queue_names = query_builder::jobs::get_queue_names(db.as_ref(), table_config).await?;
    let already_paused =
        query_builder::pauses::find_all_queue_names(db.as_ref(), table_config).await?;
    let now = chrono::Utc::now().naive_utc();
    let mut paused: u64 = 0;
    // Each insert commits on its own, so queues before a failing one stay
    // paused; name the failing queue so the caller knows where it stopped.
    for name in queue_names.iter().filter(|n| !already_paused.contains(n)) {
        let inserted = query_builder::pauses::insert(db.as_ref(), table_config, name, now)
            .await
            .map_err(|e| QuebecError::runtime(format!("Failed to pause queue {name}: {e}")))?;
        if inserted != 0 {
            paused += 1;
        }
    }
    Ok(paused)
}

/// Resume every paused queue; returns the number of pause rows deleted.
pub async fn resume_all(ctx: &AppContext) -> Result<u64> {
    let db = ctx.get_db().await?;
    Ok(query_builder::pauses::delete_all(db.as_ref(), &ctx.table_config).await?)
}

/// Cancel a blocked job: drop the blocked execution and the job row.
/// Returns false when no matching blocked execution exists.
pub async fn cancel_blocked(ctx: &Arc<AppContext>, key: ExecutionKey) -> Result<bool> {
    let db = ctx.get_db().await?;
    let ctx_txn = ctx.clone();
    let (cancelled, released) = db
        .transaction::<_, (bool, Option<i64>), DbErr>(|txn| {
            Box::pin(async move {
                let table_config = &ctx_txn.table_config;
                let (job_id, rows) = match key {
                    ExecutionKey::Id(id) => {
                        let Some(blocked) =
                            query_builder::blocked_executions::find_by_id(txn, table_config, id)
                                .await?
                        else {
                            return Ok((false, None));
                        };
                        let rows =
                            query_builder::blocked_executions::delete_by_id(txn, table_config, id)
                                .await?;
                        (blocked.job_id, rows)
                    }
                    ExecutionKey::JobId(job_id) => {
                        let rows = query_builder::blocked_executions::delete_by_job_id(
                            txn,
                            table_config,
                            job_id,
                        )
                        .await?;
                        (job_id, rows)
                    }
                };
                if rows == 0 {
                    return Ok((false, None));
                }
                // Release before the delete: the FK cascade would drop the
                // tracking row without telling us which batch to re-check.
                let released = crate::batch::release_job(&ctx_txn, txn, job_id).await?;
                query_builder::jobs::delete_by_id(txn, table_config, job_id).await?;
                Ok((true, released))
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(cancelled)
}

/// Cancel a scheduled job: mark it finished and drop the scheduled
/// execution. Returns false when no matching scheduled execution exists.
pub async fn cancel_scheduled(ctx: &Arc<AppContext>, key: ExecutionKey) -> Result<bool> {
    let db = ctx.get_db().await?;
    let ctx_txn = ctx.clone();
    let (cancelled, released) = db
        .transaction::<_, (bool, Option<i64>), DbErr>(|txn| {
            Box::pin(async move {
                let table_config = &ctx_txn.table_config;
                let (job_id, rows) = match key {
                    ExecutionKey::Id(id) => {
                        let Some(scheduled) =
                            query_builder::scheduled_executions::find_by_id(txn, table_config, id)
                                .await?
                        else {
                            return Ok((false, None));
                        };
                        let rows = query_builder::scheduled_executions::delete_by_id(
                            txn,
                            table_config,
                            id,
                        )
                        .await?;
                        (scheduled.job_id, rows)
                    }
                    ExecutionKey::JobId(job_id) => {
                        let rows = query_builder::scheduled_executions::delete_by_job_id(
                            txn,
                            table_config,
                            job_id,
                        )
                        .await?;
                        (job_id, rows)
                    }
                };
                if rows == 0 {
                    return Ok((false, None));
                }
                query_builder::jobs::mark_finished(txn, table_config, job_id).await?;
                let released = crate::batch::release_job(&ctx_txn, txn, job_id).await?;
                Ok((true, released))
            })
        })
        .await?;
    crate::core::finish_released_batches(ctx, &db, released).await;
    Ok(cancelled)
}

/// How a recurring task is addressed: control plane uses the row id, the
/// Python API the schedule key.
#[derive(Debug, Clone)]
pub enum RecurringKey {
    Id(i64),
    Key(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunRecurringOutcome {
    NotFound,
    /// `enqueue_job` declined to enqueue: skipped by an enqueue hook,
    /// discarded by its concurrency policy, or the `(task_key, scheduled_at)`
    /// slot was already claimed by another scheduler.
    Skipped,
    Enqueued,
}

/// Enqueue a recurring task immediately, bypassing its cron schedule. Uses
/// `now()` as the run's `scheduled_at`, so back-to-back calls each enqueue
/// a fresh job.
pub async fn run_recurring_now(
    ctx: &Arc<AppContext>,
    key: RecurringKey,
) -> Result<RunRecurringOutcome> {
    let db = ctx.get_db().await?;
    let db = db.as_ref();
    let backend = db.get_database_backend();
    let p1 = match Dialect::from(backend) {
        Dialect::Postgres => "$1",
        Dialect::MySql | Dialect::Sqlite => "?",
    };
    // `key` is a reserved word in MySQL, so quote it for every backend.
    let key_col = query_builder::quote_identifier(backend, "key");
    let (where_col, value) = match key {
        RecurringKey::Id(id) => ("id".to_string(), Value::from(id)),
        RecurringKey::Key(key) => (key_col.clone(), Value::from(key)),
    };
    let sql = format!(
        "SELECT {key_col}, class_name, queue_name, priority, arguments FROM {} WHERE {where_col} = {p1}",
        ctx.table_config.recurring_tasks
    );
    let Some(row) = db
        .query_one_raw(Statement::from_sql_and_values(backend, &sql, [value]))
        .await?
    else {
        return Ok(RunRecurringOutcome::NotFound);
    };

    let key: String = row.try_get("", "key").unwrap_or_default();
    let class_name: String = row.try_get("", "class_name").unwrap_or_default();
    let queue_name: Option<String> = row.try_get("", "queue_name").ok();
    let priority: Option<i32> = row.try_get("", "priority").ok();
    let arguments: Option<String> = row.try_get("", "arguments").ok();

    let args = arguments
        .as_ref()
        .and_then(|s| serde_json::from_str::<Vec<serde_json::Value>>(s).ok())
        .map(|v| {
            v.into_iter()
                .map(|j| serde_yaml::to_value(&j).unwrap_or(serde_yaml::Value::Null))
                .collect()
        });

    let entry = ScheduledEntry {
        key: Some(key.clone()),
        class: class_name.clone(),
        queue: queue_name,
        priority,
        args,
        schedule: String::new(),
    };

    // enqueue_job opens its own transaction around just the DB writes; its
    // enqueue hooks stay outside that transaction (M5).
    let now = chrono::Utc::now().naive_utc();
    let Some(queue) = crate::scheduler::enqueue_job(ctx, db, entry, now).await? else {
        info!("Recurring task {key} ({class_name}) was not enqueued");
        return Ok(RunRecurringOutcome::Skipped);
    };

    if crate::notify::should_send_notify(ctx, &queue) {
        crate::notify::NotifyManager::send_notify(&ctx.name, db, &queue)
            .await
            .inspect_err(|e| warn!("Failed to send NOTIFY: {}", e))
            .ok();
    }
    info!("Manually triggered recurring job: {key} ({class_name}) -> queue: {queue}");
    Ok(RunRecurringOutcome::Enqueued)
}
