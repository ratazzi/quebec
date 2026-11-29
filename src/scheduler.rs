use crate::context::{AppContext, ScheduledEntry};
use crate::dialect::Dialect;
use crate::error::Result;
use crate::notify::NotifyManager;
use crate::process::{ProcessInfo, ProcessTrait};
use crate::query_builder;
use async_trait::async_trait;
use chrono::NaiveDateTime;
use sea_orm::{
    ConnectionTrait, DbErr, ExecResult, Statement, TransactionError, TransactionTrait, Value,
};
use serde_json::json;
use serde_yaml;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

#[cfg(feature = "python")]
use pyo3::prelude::*;
use tracing::{error, info, trace, warn};

/// Upsert a recurring task into the database.
/// Supports PostgreSQL, SQLite, and MySQL with database-specific syntax.
/// Uses NULL-safe comparison (IS NOT DISTINCT FROM / <=> / IS) to correctly handle nullable columns.
pub async fn upsert_task<C>(
    db: &C,
    table_config: &crate::context::TableConfig,
    entry: ScheduledEntry,
) -> std::result::Result<ExecResult, DbErr>
where
    C: ConnectionTrait,
{
    let backend = db.get_database_backend();
    let table = &table_config.recurring_tasks;

    // Prepare values
    // Use NULL for optional fields (command, description) - scheduled tasks use class, not command
    let values = vec![
        Value::from(entry.key.clone()),
        Value::from(entry.schedule.clone()),
        Value::from(None::<String>), // command - NULL for scheduled tasks
        Value::from(entry.class.clone()),
        // Use empty array if args is None, to avoid "arguments is not an array" error
        Value::from(json!(entry.args.as_ref().unwrap_or(&vec![]))),
        Value::from(entry.queue.clone()), // queue - NULL if not specified
        Value::from(entry.priority.unwrap_or(0)),
        Value::from(true),
        Value::from(None::<String>), // description - NULL
    ];

    let sql = match Dialect::from(backend) {
        Dialect::Postgres => {
            // PostgreSQL: ON CONFLICT DO UPDATE with IS NOT DISTINCT FROM for NULL-safe comparison
            format!(
                r#"INSERT INTO "{table}" (
                    "key", "schedule", "command", "class_name", "arguments",
                    "queue_name", "priority", "static", "description",
                    "created_at", "updated_at"
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT ("key") DO UPDATE SET
                    "updated_at" = CASE
                        WHEN "{table}"."schedule" IS NOT DISTINCT FROM excluded."schedule"
                            AND "{table}"."command" IS NOT DISTINCT FROM excluded."command"
                            AND "{table}"."class_name" IS NOT DISTINCT FROM excluded."class_name"
                            AND "{table}"."arguments" IS NOT DISTINCT FROM excluded."arguments"
                            AND "{table}"."queue_name" IS NOT DISTINCT FROM excluded."queue_name"
                            AND "{table}"."priority" IS NOT DISTINCT FROM excluded."priority"
                            AND "{table}"."static" IS NOT DISTINCT FROM excluded."static"
                            AND "{table}"."description" IS NOT DISTINCT FROM excluded."description"
                        THEN "{table}"."updated_at"
                        ELSE CURRENT_TIMESTAMP
                    END,
                    "schedule" = excluded."schedule",
                    "command" = excluded."command",
                    "class_name" = excluded."class_name",
                    "arguments" = excluded."arguments",
                    "queue_name" = excluded."queue_name",
                    "priority" = excluded."priority",
                    "static" = excluded."static",
                    "description" = excluded."description""#
            )
        }
        Dialect::Sqlite => {
            // SQLite: ON CONFLICT DO UPDATE with IS for NULL-safe comparison
            format!(
                r#"INSERT INTO "{table}" (
                    "key", "schedule", "command", "class_name", "arguments",
                    "queue_name", "priority", "static", "description",
                    "created_at", "updated_at"
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT ("key") DO UPDATE SET
                    "updated_at" = CASE
                        WHEN "{table}"."schedule" IS excluded."schedule"
                            AND "{table}"."command" IS excluded."command"
                            AND "{table}"."class_name" IS excluded."class_name"
                            AND "{table}"."arguments" IS excluded."arguments"
                            AND "{table}"."queue_name" IS excluded."queue_name"
                            AND "{table}"."priority" IS excluded."priority"
                            AND "{table}"."static" IS excluded."static"
                            AND "{table}"."description" IS excluded."description"
                        THEN "{table}"."updated_at"
                        ELSE CURRENT_TIMESTAMP
                    END,
                    "schedule" = excluded."schedule",
                    "command" = excluded."command",
                    "class_name" = excluded."class_name",
                    "arguments" = excluded."arguments",
                    "queue_name" = excluded."queue_name",
                    "priority" = excluded."priority",
                    "static" = excluded."static",
                    "description" = excluded."description""#
            )
        }
        Dialect::MySql => {
            // MySQL 8.0.20+: Use alias syntax instead of deprecated VALUES()
            // https://dev.mysql.com/doc/refman/8.0/en/insert-on-duplicate.html
            format!(
                r#"INSERT INTO `{table}` (
                    `key`, `schedule`, `command`, `class_name`, `arguments`,
                    `queue_name`, `priority`, `static`, `description`,
                    `created_at`, `updated_at`
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                AS new_vals
                ON DUPLICATE KEY UPDATE
                    `updated_at` = CASE
                        WHEN `{table}`.`schedule` <=> new_vals.`schedule`
                            AND `{table}`.`command` <=> new_vals.`command`
                            AND `{table}`.`class_name` <=> new_vals.`class_name`
                            AND `{table}`.`arguments` <=> new_vals.`arguments`
                            AND `{table}`.`queue_name` <=> new_vals.`queue_name`
                            AND `{table}`.`priority` <=> new_vals.`priority`
                            AND `{table}`.`static` <=> new_vals.`static`
                            AND `{table}`.`description` <=> new_vals.`description`
                        THEN `{table}`.`updated_at`
                        ELSE CURRENT_TIMESTAMP
                    END,
                    `schedule` = new_vals.`schedule`,
                    `command` = new_vals.`command`,
                    `class_name` = new_vals.`class_name`,
                    `arguments` = new_vals.`arguments`,
                    `queue_name` = new_vals.`queue_name`,
                    `priority` = new_vals.`priority`,
                    `static` = new_vals.`static`,
                    `description` = new_vals.`description`"#
            )
        }
    };

    let cleaned_sql = sql.lines().map(str::trim).collect::<Vec<&str>>().join(" ");

    let ret = db
        .execute_raw(Statement::from_sql_and_values(backend, cleaned_sql, values))
        .await?;

    trace!("upsert_task: {:?}", ret);

    Ok(ret)
}

/// Enqueue a job for execution. Returns Some(queue_name) for NOTIFY, or None if skipped.
/// Uses optimistic locking to handle concurrent schedulers:
/// 1. Create the job first
/// 2. Try to insert recurring_execution with ON CONFLICT DO NOTHING
/// 3. If already exists (another scheduler won), delete the job and return None
/// IMPORTANT: Caller should send NOTIFY after transaction commits, not inside.
pub async fn enqueue_job<C>(
    ctx: &Arc<AppContext>,
    db: &C,
    entry: ScheduledEntry,
    scheduled_at: NaiveDateTime,
) -> std::result::Result<Option<String>, DbErr>
where
    C: ConnectionTrait + TransactionTrait,
{
    let task_key = entry
        .key
        .clone()
        .ok_or_else(|| DbErr::Custom("Task key is missing".to_string()))?;

    // Step 1: Create the job first
    // Queue/priority precedence: YAML entry > class attribute > default.
    // The original queue name is what we serialize into the `arguments`
    // payload (audit trail); `routed_queue_name` below applies
    // QUEBEC_FORCE_OVERRIDE_QUEUE for the persisted column and NOTIFY,
    // matching the single/bulk enqueue paths.
    let defaults = ctx.get_runnable_defaults(&entry.class);
    let queue_name = entry
        .queue
        .clone()
        .or_else(|| defaults.as_ref().map(|d| d.queue_as.clone()))
        .unwrap_or_else(|| "default".to_string());
    let queue_name = queue_name.as_str();
    let priority = entry
        .priority
        .or_else(|| defaults.as_ref().map(|d| d.priority))
        .unwrap_or(0);

    let now = chrono::Utc::now().naive_utc();

    // Convert YAML args to JSON (all values are positional arguments)
    let args = match &entry.args {
        Some(a) => serde_json::to_value(a).map_err(|e| {
            DbErr::Custom(format!(
                "Failed to serialize args for task '{task_key}': {e}"
            ))
        })?,
        None => serde_json::Value::Array(vec![]),
    };

    let active_job_id = crate::utils::generate_job_id();

    let params = crate::utils::build_job_params(serde_json::json!({
        "job_class": entry.class,
        "job_id": entry.key,
        "provider_job_id": active_job_id,
        "queue_name": queue_name,
        "priority": priority,
        "arguments": args,
        "scheduled_at": scheduled_at,
        "enqueued_at": now,
        "continuation": {},
        "resumptions": 0
    }));

    // Get concurrency constraint using runnable
    // Use normalized args (consistent with what's stored in the job)
    let args_is_empty = matches!(&args, serde_json::Value::Array(arr) if arr.is_empty());
    #[cfg(feature = "python")]
    let concurrency_constraint = if ctx.has_concurrency_control(&entry.class) {
        let runnable = ctx.get_runnable(&entry.class).map_err(|e| {
            DbErr::Custom(format!(
                "Failed to resolve concurrency handler for recurring task '{task_key}': {e}"
            ))
        })?;
        let args_ref = if args_is_empty { None } else { Some(&args) };
        runnable
            .get_concurrency_constraint(args_ref, None::<&serde_yaml::Value>)
            .map_err(|e| {
                DbErr::Custom(format!(
                    "Failed to resolve concurrency constraint for recurring task '{task_key}': {e}"
                ))
            })?
    } else {
        None
    };
    #[cfg(not(feature = "python"))]
    let concurrency_constraint: Option<crate::context::ConcurrencyConstraint> = None;

    // QUEBEC_FORCE_OVERRIDE_QUEUE — applied after the `arguments` JSON was
    // built so the payload keeps the original queue_name (audit trail) while
    // the DB column / NOTIFY / enqueue hooks see the overridden value. Matches
    // single/bulk; hooks must observe the value that will actually be routed.
    let routed_queue_name = ctx.force_override_queue.as_deref().unwrap_or(queue_name);

    // Call enqueue hooks if overridden (before/around/after)
    #[cfg(feature = "python")]
    let hooks = ctx.get_hook_flags(&entry.class);

    // Hold the around_enqueue generator across GIL boundaries
    #[cfg(feature = "python")]
    let mut around_gen: Option<pyo3::Py<pyo3::PyAny>> = None;
    #[cfg(feature = "python")]
    let mut hook_instance: Option<pyo3::Py<pyo3::PyAny>> = None;

    #[cfg(feature = "python")]
    {
        let any_enqueue_hook = hooks.before_enqueue || hooks.around_enqueue || hooks.after_enqueue;
        if any_enqueue_hook {
            let skip_reason =
                pyo3::Python::attach(|py| -> std::result::Result<Option<&str>, DbErr> {
                    let runnable = ctx
                        .get_runnable(&entry.class)
                        .map_err(|e| DbErr::Custom(format!("Failed to get runnable: {e}")))?;
                    let bound = runnable.handler.bind(py);
                    let instance = bound
                        .call0()
                        .map_err(|e| DbErr::Custom(format!("Failed to create instance: {e}")))?;
                    if let Ok(cell) = instance.cast::<crate::types::ActiveJob>() {
                        let mut inner = cell.borrow_mut();
                        inner.queue_name = routed_queue_name.to_string();
                        inner.arguments = params.to_string();
                        // Same unique id persisted as `jobs.active_job_id` /
                        // `provider_job_id`. The recurring task key stays in
                        // the arguments envelope as `job_id` for Solid Queue
                        // compatibility — do not leak it onto the instance.
                        inner.active_job_id = active_job_id.clone();
                        inner.priority = priority;
                    }

                    // before_enqueue — raise AbortEnqueue to skip
                    if hooks.before_enqueue {
                        match instance.call_method0("before_enqueue") {
                            Ok(_) => {}
                            Err(e) if e.is_instance_of::<crate::context::AbortEnqueue>(py) => {
                                return Ok(Some("before_enqueue"));
                            }
                            Err(e) => {
                                return Err(DbErr::Custom(format!(
                                    "before_enqueue hook error: {e}"
                                )));
                            }
                        }
                    }

                    // around_enqueue: advance generator to yield, unbind to keep alive
                    if hooks.around_enqueue {
                        let gen = instance.call_method0("around_enqueue").map_err(|e| {
                            DbErr::Custom(format!("around_enqueue hook error: {e}"))
                        })?;
                        let builtins = py.import("builtins").map_err(|e| {
                            DbErr::Custom(format!("Failed to import builtins: {e}"))
                        })?;
                        let first_next = builtins
                            .getattr("next")
                            .and_then(|next_fn| next_fn.call1((&gen,)));
                        match first_next {
                            Err(ref e)
                                if e.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) =>
                            {
                                // Generator returned without yielding — skip enqueue
                                return Ok(Some("around_enqueue"));
                            }
                            Err(e) => {
                                return Err(DbErr::Custom(format!(
                                    "around_enqueue before-yield error: {e}"
                                )));
                            }
                            Ok(_) => {}
                        }
                        around_gen = Some(gen.unbind());
                    }

                    // Keep instance alive for post-enqueue hooks (around resume + after)
                    hook_instance = Some(instance.unbind());

                    Ok(None) // don't skip
                })?;
            if let Some(hook) = skip_reason {
                tracing::info!("Job `{}' skipped by {} hook", task_key, hook);
                return Ok(None);
            }
        }
    }

    // Run the actual DB enqueue inside its OWN transaction. The enqueue hooks
    // above (before/around up to yield) and below (around-resume/after) run
    // OUTSIDE this transaction on purpose: they execute arbitrary user Python
    // under the GIL, and holding a DB transaction across them deadlocks SQLite
    // (the transaction already holds the global write lock, so a hook that
    // writes the DB self-deadlocks / hits SQLITE_BUSY) and needlessly widens
    // row-lock contention on Postgres. Only the DB writes are transactional.
    let db_result: std::result::Result<(crate::entities::quebec_jobs::Model, bool), DbErr> = {
        let txn_ctx = ctx.clone();
        let class = entry.class.clone();
        let routed = routed_queue_name.to_string();
        let params_str = params.to_string();
        let active_job_id = active_job_id.clone();
        let task_key = task_key.clone();
        let constraint = concurrency_constraint;
        db.transaction::<_, (crate::entities::quebec_jobs::Model, bool), DbErr>(move |txn| {
            Box::pin(async move {
                let concurrency_key_str = constraint.as_ref().map(|c| c.key.as_str());
                let job = query_builder::jobs::insert_returning(
                    txn,
                    &txn_ctx.table_config,
                    &routed,
                    &class,
                    Some(params_str.as_str()),
                    priority,
                    Some(active_job_id.as_str()),
                    Some(scheduled_at),
                    concurrency_key_str,
                    // Recurring tasks are never batch members.
                    None,
                )
                .await?;

                let claimed = query_builder::recurring_executions::try_insert(
                    txn,
                    &txn_ctx.table_config,
                    job.id,
                    &task_key,
                    scheduled_at,
                )
                .await?;

                if !claimed {
                    query_builder::jobs::delete_by_id(txn, &txn_ctx.table_config, job.id).await?;
                    trace!(
                        "Skipping job {} at {} - already claimed by another scheduler",
                        task_key,
                        scheduled_at
                    );
                    return Ok((job, false)); // not claimed
                }

                let blocked_by = if let Some(constraint) = &constraint {
                    use crate::semaphore::acquire_semaphore_with_constraint;
                    if let Some(semaphore_id) = acquire_semaphore_with_constraint(
                        txn,
                        &txn_ctx.table_config,
                        constraint,
                        txn_ctx.concurrency_period(None),
                    )
                    .await?
                    {
                        crate::concurrency_lock::record(
                            txn,
                            &txn_ctx.table_config,
                            &job,
                            semaphore_id,
                            constraint.limit,
                        )
                        .await?;
                        info!("Scheduler: Semaphore acquired for key: {}", constraint.key);
                        None
                    } else {
                        warn!(
                            "Scheduler: Failed to acquire semaphore for key: {}",
                            constraint.key
                        );
                        Some(constraint)
                    }
                } else {
                    None
                };

                if let Some(constraint) = blocked_by {
                    match constraint.on_conflict {
                        crate::context::ConcurrencyConflict::Discard => {
                            warn!(
                                job_id = job.id,
                                "Job `{}' discarded due to: {{key={:?}, limit={}, duration={}s}}",
                                job.class_name,
                                constraint.key,
                                constraint.limit,
                                constraint.duration.map_or(0, |d| d.num_seconds())
                            );
                            query_builder::jobs::mark_finished(txn, &txn_ctx.table_config, job.id)
                                .await?;
                            return Ok((job, false)); // discarded
                        }
                        crate::context::ConcurrencyConflict::Block => {
                            let block_now = chrono::Utc::now().naive_utc();
                            let expires_at =
                                block_now + txn_ctx.concurrency_period(constraint.duration);
                            query_builder::blocked_executions::insert(
                                txn,
                                &txn_ctx.table_config,
                                job.id,
                                &job.queue_name,
                                job.priority,
                                &constraint.key,
                                expires_at,
                            )
                            .await?;
                        }
                    }
                } else {
                    query_builder::ready_executions::insert(
                        txn,
                        &txn_ctx.table_config,
                        job.id,
                        &job.queue_name,
                        job.priority,
                    )
                    .await?;
                }

                Ok((job, true)) // success
            })
        })
        .await
        .map_err(|e| match e {
            TransactionError::Connection(e) => e,
            TransactionError::Transaction(e) => e,
        })
    };

    // On any DB error or early exit, throw into generator before propagating
    let (job, enqueued) = match db_result {
        Ok(result) => result,
        Err(ref e) => {
            #[cfg(feature = "python")]
            if let Some(gen) = around_gen.take() {
                pyo3::Python::attach(|py| {
                    let err_msg = format!("{e}");
                    let exc = pyo3::exceptions::PyRuntimeError::new_err(err_msg);
                    gen.bind(py)
                        .call_method1("throw", (exc.get_type(py), exc.value(py)))
                        .ok();
                });
            }
            return db_result.map(|_| None);
        }
    };

    if !enqueued {
        #[cfg(feature = "python")]
        if let Some(gen) = around_gen.take() {
            pyo3::Python::attach(|py| {
                gen.bind(py).call_method0("close").ok();
            });
        }
        return Ok(None);
    }

    // Resume around_enqueue generator (after yield) + call after_enqueue
    #[cfg(feature = "python")]
    {
        let needs_post_hooks = around_gen.is_some() || hooks.after_enqueue;
        if needs_post_hooks {
            pyo3::Python::attach(|py| {
                // Update instance id now that job is inserted
                if let Some(ref inst) = hook_instance {
                    if let Ok(cell) = inst.bind(py).cast::<crate::types::ActiveJob>() {
                        let mut inner = cell.borrow_mut();
                        inner.id = Some(job.id);
                        inner.active_job_id = job.active_job_id.clone().unwrap_or_default();
                    }
                }

                // Resume around_enqueue generator (code after yield)
                if let Some(gen) = around_gen.take() {
                    if let Ok(builtins) = py.import("builtins") {
                        if let Err(e) = builtins
                            .getattr("next")
                            .and_then(|n| n.call1((gen.bind(py),)))
                        {
                            if !e.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) {
                                tracing::error!("around_enqueue after-yield error: {:?}", e);
                            }
                        }
                    }
                }

                // after_enqueue — reuse saved instance if available, otherwise create fresh
                if hooks.after_enqueue {
                    let instance = if let Some(ref inst) = hook_instance {
                        Some(inst.bind(py).clone())
                    } else if let Ok(runnable) = ctx.get_runnable(&entry.class) {
                        let bound = runnable.handler.bind(py);
                        bound.call0().ok().inspect(|inst| {
                            if let Ok(cell) = inst.cast::<crate::types::ActiveJob>() {
                                let mut inner = cell.borrow_mut();
                                inner.id = Some(job.id);
                                inner.queue_name = job.queue_name.clone();
                                inner.arguments = job.arguments.clone().unwrap_or_default();
                                inner.active_job_id = job.active_job_id.clone().unwrap_or_default();
                                inner.priority = job.priority;
                            }
                        })
                    } else {
                        None
                    };
                    if let Some(inst) = instance {
                        if let Err(e) = inst.call_method0("after_enqueue") {
                            tracing::error!("after_enqueue hook error: {:?}", e);
                        }
                    }
                }
            });
        }
    }

    // Return queue name so caller can send NOTIFY after transaction commits
    Ok(Some(job.queue_name))
}

#[derive(Debug)]
pub struct Scheduler {
    pub ctx: Arc<AppContext>,
    pub schedule: Vec<HashMap<String, ScheduledEntry>>,
    /// Process ID for this scheduler (set after on_start)
    process_id: Arc<tokio::sync::Mutex<Option<i64>>>,
}

impl Scheduler {
    pub fn new(ctx: Arc<AppContext>) -> Self {
        Self {
            ctx,
            schedule: Vec::new(),
            process_id: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    pub fn process_id_handle(&self) -> Arc<tokio::sync::Mutex<Option<i64>>> {
        self.process_id.clone()
    }

    /// Find schedule file with priority:
    /// 1. SOLID_QUEUE_RECURRING_SCHEDULE env var (for Solid Queue compatibility)
    /// 2. QUEBEC_RECURRING_SCHEDULE env var
    /// 3. recurring.yml (current directory)
    /// 4. config/recurring.yml (Solid Queue compatible)
    pub(crate) fn find_schedule_path() -> Option<String> {
        std::env::var("SOLID_QUEUE_RECURRING_SCHEDULE")
            .or_else(|_| std::env::var("QUEBEC_RECURRING_SCHEDULE"))
            .ok()
            .or_else(|| {
                if std::path::Path::new("recurring.yml").exists() {
                    Some("recurring.yml".to_string())
                } else if std::path::Path::new("config/recurring.yml").exists() {
                    Some("config/recurring.yml".to_string())
                } else {
                    None
                }
            })
    }

    /// Whether a recurring schedule is configured (env var or YAML file).
    /// Used by the supervisor plan builder to decide whether to fork a
    /// dedicated scheduler child.
    pub(crate) fn has_recurring_schedule() -> bool {
        Self::find_schedule_path().is_some()
    }

    pub(crate) fn parse_schedule_file(
        contents: &str,
        env: Option<&str>,
    ) -> Result<Vec<HashMap<String, ScheduledEntry>>> {
        // Parse as multi-environment config (Solid Queue format)
        // Format: { development: { task1: {...}, task2: {...} }, production: {...} }
        //
        // Two-step parse via serde_yaml::Value so we can call apply_merge() and
        // expand YAML merge keys (`<<: *anchor`). serde_yaml only honors merge
        // keys when explicitly asked; a direct from_str into the strongly typed
        // map would leave a literal `<<` task name behind and fail with
        // "missing field `class`".
        let mut value: serde_yaml::Value = serde_yaml::from_str(contents)
            .inspect_err(|e| error!("Failed to parse schedule file: {}", e))?;
        value
            .apply_merge()
            .inspect_err(|e| error!("Failed to apply YAML merge keys in schedule file: {}", e))?;
        let env_config: HashMap<String, HashMap<String, ScheduledEntry>> =
            serde_yaml::from_value(value)
                .inspect_err(|e| error!("Failed to parse schedule file: {}", e))?;

        // Use strict environment parser — refuse to fall back to wrong environment,
        // because stale-row deletion would wipe the correct environment's tasks.
        let tasks = crate::utils::parse_env_config_strict(env_config, env)?;
        info!("Loaded {} scheduled tasks", tasks.len());
        Ok(vec![tasks])
    }

    /// Load schedule from file path, returns None if no path provided
    fn load_schedule(
        path: Option<String>,
        env: Option<&str>,
    ) -> Result<Option<Vec<HashMap<String, ScheduledEntry>>>> {
        let Some(path) = path else {
            info!("No schedule file found, running without scheduled tasks");
            return Ok(None);
        };

        info!("Loading schedule from: {}", path);
        let contents = std::fs::read_to_string(&path)
            .inspect_err(|e| error!("Failed to read schedule file {}: {}", path, e))?;

        Self::parse_schedule_file(&contents, env).map(Some)
    }

    /// Sync scheduled tasks to database (upsert recurring_tasks table)
    async fn sync_tasks_to_db<C: ConnectionTrait + TransactionTrait>(
        db: &C,
        table_config: &crate::context::TableConfig,
        schedule: Vec<HashMap<String, ScheduledEntry>>,
    ) -> Result<Vec<ScheduledEntry>> {
        let mut scheduled = Vec::new();

        for entry in schedule {
            for (key, mut value) in entry {
                value.key = Some(key);

                // The UPSERT is one atomic statement. A separate transaction
                // for every task adds two database round trips during startup.
                let ret = upsert_task(db, table_config, value.clone()).await?;

                trace!("Upsert task: {:?}", ret);
                scheduled.push(value);
            }
        }

        // Delete tasks that exist in DB but no longer in the config
        let synced_keys: Vec<String> = scheduled.iter().filter_map(|e| e.key.clone()).collect();

        {
            let backend = db.get_database_backend();
            let table = &table_config.recurring_tasks;

            let (sql, values): (String, Vec<Value>) = if synced_keys.is_empty() {
                // All tasks removed from config — delete all static rows
                let sql = match Dialect::from(backend) {
                    Dialect::Postgres => {
                        format!(r#"DELETE FROM "{table}" WHERE "static" = TRUE"#)
                    }
                    Dialect::MySql => {
                        format!(r#"DELETE FROM `{table}` WHERE `static` = 1"#)
                    }
                    Dialect::Sqlite => {
                        format!(r#"DELETE FROM "{table}" WHERE "static" = 1"#)
                    }
                };
                (sql, vec![])
            } else {
                let placeholders: String = match backend {
                    sea_orm::DbBackend::Postgres => synced_keys
                        .iter()
                        .enumerate()
                        .map(|(i, _)| format!("${}", i + 1))
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => synced_keys
                        .iter()
                        .map(|_| "?")
                        .collect::<Vec<_>>()
                        .join(", "),
                };

                let sql = match Dialect::from(backend) {
                    Dialect::Postgres => format!(
                        r#"DELETE FROM "{table}" WHERE "static" = TRUE AND "key" NOT IN ({placeholders})"#,
                    ),
                    Dialect::MySql => format!(
                        r#"DELETE FROM `{table}` WHERE `static` = 1 AND `key` NOT IN ({placeholders})"#,
                    ),
                    Dialect::Sqlite => format!(
                        r#"DELETE FROM "{table}" WHERE "static" = 1 AND "key" NOT IN ({placeholders})"#,
                    ),
                };

                let values: Vec<Value> =
                    synced_keys.iter().map(|k| Value::from(k.clone())).collect();
                (sql, values)
            };

            let stmt = sea_orm::Statement::from_sql_and_values(backend, &sql, values);

            let deleted = db.execute_raw(stmt).await?;
            if deleted.rows_affected() > 0 {
                info!(
                    "Removed {} stale recurring task(s) from database",
                    deleted.rows_affected()
                );
            }
        }

        trace!("Scheduled: {:?}", scheduled);
        Ok(scheduled)
    }

    /// Run the cron loop for a single scheduled task
    async fn run_task_loop(
        ctx: Arc<AppContext>,
        db: Arc<sea_orm::DatabaseConnection>,
        entry: ScheduledEntry,
        task_key: String,
        graceful_shutdown: tokio_util::sync::CancellationToken,
    ) {
        let cron = match entry.as_cron() {
            Ok(c) => c,
            Err(e) => {
                error!(
                    "Failed to parse cron expression for task {}: {}",
                    task_key, e
                );
                return;
            }
        };

        info!("Starting scheduled task: {}", task_key);

        // Track consecutive time errors for exponential backoff
        let mut time_error_count: u32 = 0;
        let mut last_planned: Option<chrono::DateTime<chrono::Local>> = None;

        loop {
            if graceful_shutdown.is_cancelled() {
                info!(
                    "Scheduler task for {} exiting due to shutdown signal",
                    task_key
                );
                break;
            }

            // Capture both time domains: wall clock for cron and monotonic for sleeping
            let now_monotonic = tokio::time::Instant::now();
            let now_wall = chrono::Local::now();

            // Ensure we don't repeatedly return the same occurrence (can happen around time jumps).
            // Search from a time strictly after the last planned occurrence to avoid duplicate enqueues.
            let mut search_from = now_wall;
            if let Some(last) = last_planned {
                if last >= search_from {
                    search_from = last + chrono::Duration::milliseconds(1);
                }
            }

            let next_wall = match cron.find_next_occurrence(&search_from, false) {
                Ok(n) => n,
                Err(e) => {
                    warn!("No next occurrence found for task {}: {}", task_key, e);
                    break;
                }
            };

            trace!("next_wall: {:?}", next_wall);

            // Compute a fixed deadline on the monotonic clock to avoid drift
            let delay = match (next_wall - now_wall).to_std() {
                Ok(d) => {
                    // Reset error count on successful time calculation
                    time_error_count = 0;

                    // Detect large time jumps (> 24 hours) and log warning
                    if d.as_secs() > 86400 {
                        warn!(
                            "Large time jump detected for task {}: next execution in {:.1} hours. \
                             This may indicate a system time issue or very sparse schedule.",
                            task_key,
                            d.as_secs() as f64 / 3600.0
                        );
                    }
                    d
                }
                Err(_) => {
                    // Exponential backoff: 2, 4, 8, 16, 32, 60, 60, 60... seconds
                    time_error_count = time_error_count.saturating_add(1);
                    let backoff_secs = std::cmp::min(2u64.saturating_pow(time_error_count), 60);
                    let backoff = std::time::Duration::from_secs(backoff_secs);
                    warn!(
                        "Could not convert negative duration for task {} (attempt {}). \
                         This can happen due to system time changes (e.g., NTP sync, DST). \
                         Using exponential backoff: {} seconds and retrying time calculation.",
                        task_key, time_error_count, backoff_secs
                    );

                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => { }
                        _ = graceful_shutdown.cancelled() => {
                            info!("Scheduler task for {} cancelled during backoff", task_key);
                            return;
                        }
                    }
                    continue;
                }
            };
            // Only an occurrence we actually wait for counts as planned: the
            // backoff above retries the same search, so recording it there
            // would skip this run.
            last_planned = Some(next_wall);
            let scheduled_at = next_wall.naive_utc();
            let deadline = now_monotonic + delay;

            trace!("Job({:?}) next tick at: {:?}", &task_key, next_wall);

            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => { }
                _ = graceful_shutdown.cancelled() => {
                    info!("Scheduler task for {} cancelled during sleep", task_key);
                    return;
                }
            }

            if graceful_shutdown.is_cancelled() {
                info!("Scheduler task for {} exiting before transaction", task_key);
                break;
            }

            let start_time = Instant::now();

            // `recurring_pause`: a paused task skips this occurrence and moves
            // on to the next one — nothing is enqueued and no
            // recurring_execution is recorded, so resuming never catches up
            // on missed runs. Checked at fire time rather than cached so a
            // pause from any process takes effect on the very next tick.
            // `ensure` rather than a flag so a column that appeared after a
            // failed startup probe is picked up too (throttled, see there).
            if ctx.ensure_recurring_pause(db.as_ref()).await {
                match query_builder::recurring_tasks::find_paused_at(
                    db.as_ref(),
                    &ctx.table_config,
                    &task_key,
                )
                .await
                {
                    Ok(Some(Some(paused_at))) => {
                        info!(
                            "Recurring task `{}' is paused since {}, skipping occurrence at {}",
                            task_key, paused_at, scheduled_at
                        );
                        continue;
                    }
                    Ok(_) => {}
                    // Fail open: a lookup error must not silently stop the schedule.
                    Err(e) => warn!(
                        "Could not read pause state for recurring task `{}', enqueueing anyway: {}",
                        task_key, e
                    ),
                }
            }

            // enqueue_job opens its own transaction around just the DB writes;
            // the enqueue hooks it runs stay outside that transaction (see M5).
            let result = enqueue_job(&ctx, db.as_ref(), entry.clone(), scheduled_at)
                .await
                .inspect_err(|e| error!("Failed to enqueue scheduled job {}: {}", task_key, e));
            if let Ok(Some(_)) = &result {
                trace!("Job({:?}) enqueued", task_key);
            }

            // Send NOTIFY after transaction commits (only if job was actually created).
            // `should_send_notify` enforces backend + use_listen_notify + per-queue throttle.
            if let Ok(Some(queue_name)) = result {
                if crate::notify::should_send_notify(&ctx, &queue_name) {
                    NotifyManager::send_notify(&ctx.name, db.as_ref(), &queue_name)
                        .await
                        .inspect_err(|e| warn!("Failed to send NOTIFY: {}", e))
                        .ok();
                }
            }

            trace!("Task({:?}) ticked: {:?}", &task_key, start_time.elapsed());
        }

        info!("Scheduler task for {} completed", task_key);
    }

    /// Main loop: heartbeat + graceful shutdown handling
    async fn run_main_loop(
        &self,
        db: &sea_orm::DatabaseConnection,
        process: &crate::entities::quebec_processes::Model,
        mut heartbeat_interval: tokio::time::Interval,
        mut interval: tokio::time::Interval,
        task_handles: Vec<tokio::task::JoinHandle<()>>,
    ) -> Result<()> {
        let graceful_shutdown = self.ctx.graceful_shutdown.clone();
        // Orphan check: detect supervisor death via ppid change (Solid Queue parity).
        // Only armed when running as a supervisor-managed child.
        let supervised = self
            .ctx
            .supervisor_pid
            .load(std::sync::atomic::Ordering::Relaxed)
            != 0;
        let mut parent_check_interval = tokio::time::interval(std::time::Duration::from_secs(1));

        loop {
            tokio::select! {
                _ = heartbeat_interval.tick() => {
                    // Like the dispatcher, a failed heartbeat is retried on
                    // the next tick: returning here would leave the task
                    // loops running and the process row behind.
                    match self.heartbeat(db, process).await {
                        Ok(()) => trace!("Scheduler heartbeat"),
                        Err(e) => warn!("Failed to flush scheduler heartbeat: {}", e),
                    }
                }
                // Detect supervisor death: if our ppid changed we were reparented.
                _ = parent_check_interval.tick(), if supervised => {
                    if self.ctx.is_orphaned() {
                        warn!("Supervisor went away (ppid changed), initiating graceful shutdown");
                        self.ctx.graceful_shutdown.cancel();
                    }
                }
                _ = graceful_shutdown.cancelled() => {
                    info!("Scheduler stopping - waiting for {} tasks to complete", task_handles.len());

                    self.on_stop(db, process).await?;

                    let shutdown_timeout = tokio::time::Duration::from_secs(5);
                    match tokio::time::timeout(shutdown_timeout, futures::future::join_all(task_handles)).await {
                        Ok(_) => info!("All scheduler tasks completed gracefully"),
                        Err(_) => warn!("Some scheduler tasks did not complete within timeout"),
                    }

                    info!("Scheduler stopped");
                    return Ok(());
                }
                _ = interval.tick() => {
                    trace!("Scheduler interval tick");
                }
            }
        }
    }

    pub async fn run(&self) -> Result<()> {
        let db = self.ctx.get_db().await?;
        let interval = crate::utils::ticker(self.ctx.dispatcher_polling_interval);
        let heartbeat_interval = crate::utils::ticker(self.ctx.process_heartbeat_interval);

        let _delta = chrono::Duration::seconds(
            self.ctx
                .dispatcher_polling_interval
                .as_secs()
                .try_into()
                .unwrap_or(1),
        );

        let env = self.ctx.config_env();
        let schedule = Self::load_schedule(Self::find_schedule_path(), env.as_deref())?;
        trace!("Schedule: {:?}", schedule);

        // Match Solid Queue: when recurring_tasks is empty, don't start Scheduler.
        let Some(schedule) = schedule.filter(|s| s.iter().any(|m| !m.is_empty())) else {
            info!("No recurring tasks found, skipping scheduler");
            return Ok(());
        };

        let process = self.on_start(&db).await?;
        info!(">> Process started: {:?}", process);
        *self.process_id.lock().await = Some(process.id);

        // Adds `recurring_tasks.paused_at` when `recurring_pause` is on and
        // nobody ran `create_tables()` with it yet. Outside `sync_tasks_to_db`'s
        // transaction on purpose: the column probe fails by design when the
        // column is missing, which would poison a PostgreSQL transaction.
        self.ctx.ensure_recurring_pause(&*db).await;

        let scheduled = Self::sync_tasks_to_db(&*db, &self.ctx.table_config, schedule).await?;

        let mut task_handles = Vec::new();

        for (i, entry) in scheduled.into_iter().enumerate() {
            let db = self.ctx.get_db().await?;
            let graceful_shutdown = self.ctx.graceful_shutdown.clone();
            let ctx = self.ctx.clone();
            let task_key = entry.key.clone().unwrap_or_else(|| format!("task_{i}"));

            let handle = tokio::spawn(Self::run_task_loop(
                ctx,
                db,
                entry,
                task_key,
                graceful_shutdown,
            ));
            task_handles.push(handle);
        }

        info!("Started {} scheduled tasks", task_handles.len());

        self.run_main_loop(&db, &process, heartbeat_interval, interval, task_handles)
            .await
    }
}

#[async_trait]
impl ProcessTrait for Scheduler {
    fn ctx(&self) -> &Arc<AppContext> {
        &self.ctx
    }

    fn process_info(&self) -> ProcessInfo {
        ProcessInfo::new("Scheduler", "scheduler")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::DbBackend;

    #[tokio::test]
    async fn mysql_upsert_qualifies_existing_recurring_columns() {
        use sea_orm::{MockDatabase, MockExecResult};

        let db = MockDatabase::new(DbBackend::MySql)
            .append_exec_results([MockExecResult {
                last_insert_id: 1,
                rows_affected: 1,
            }])
            .into_connection();
        let entry = ScheduledEntry {
            class: "Work".to_string(),
            schedule: "every second".to_string(),
            args: None,
            key: Some("tick".to_string()),
            queue: Some("perf".to_string()),
            priority: None,
        };
        upsert_task(
            &db,
            &crate::context::TableConfig::with_prefix("test"),
            entry,
        )
        .await
        .unwrap();
        let statements = db.into_transaction_log();
        let sql = &statements[0].statements()[0].sql;
        assert!(sql.contains("`test_recurring_tasks`.`schedule` <=> new_vals.`schedule`"));
        assert!(sql.contains("THEN `test_recurring_tasks`.`updated_at`"));
        assert!(sql.contains("ON DUPLICATE KEY UPDATE"));
    }

    fn run_with_env<F: FnOnce() -> R, R>(value: &str, f: F) -> R {
        // QUEBEC_ENV is read inside parse_env_config_strict; pin it for the
        // duration of the test so tasks land under the expected environment.
        let prev = std::env::var("QUEBEC_ENV").ok();
        unsafe {
            std::env::set_var("QUEBEC_ENV", value);
        }
        let result = f();
        unsafe {
            match prev {
                Some(v) => std::env::set_var("QUEBEC_ENV", v),
                None => std::env::remove_var("QUEBEC_ENV"),
            }
        }
        result
    }

    #[test]
    fn parses_yaml_merge_keys_in_schedule_file() {
        let yaml = r#"
default: &default
  a_periodic_job:
    class: FakeJob
    args: [911, 3466, {"foo":"bar"}]
    schedule: "every 10 seconds"
    queue: low
  a_periodic_job2:
    class: Fake1Job
    args: [911, 3466, {"foo":"bar"}]
    schedule: "every 10 seconds"
    queue: low

development:
  <<: *default
"#;
        let result = run_with_env("development", || {
            Scheduler::parse_schedule_file(yaml, None).expect("merge key expansion must succeed")
        });
        assert_eq!(result.len(), 1);
        let tasks = &result[0];
        assert!(tasks.contains_key("a_periodic_job"));
        assert!(tasks.contains_key("a_periodic_job2"));
        assert_eq!(tasks["a_periodic_job"].class, "FakeJob");
        assert_eq!(tasks["a_periodic_job2"].class, "Fake1Job");
        assert_eq!(tasks["a_periodic_job"].queue.as_deref(), Some("low"));
    }

    #[test]
    fn rejects_schedule_without_merge_key_support_was_a_regression() {
        // Sanity check: a flat schedule (no anchors) should still parse the
        // same way after the merge-key plumbing was added.
        let yaml = r#"
development:
  flat_job:
    class: FakeJob
    args: []
    schedule: "every 1 minute"
"#;
        let result = run_with_env("development", || {
            Scheduler::parse_schedule_file(yaml, None).expect("flat schedule must still parse")
        });
        assert!(result[0].contains_key("flat_job"));
    }
}
