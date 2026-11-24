use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{Html, Response},
};
use sea_orm::{ConnectionTrait, Statement};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, info, warn};

use crate::admin;
use crate::control_plane::{models::RecurringTaskInfo, utils::clean_sql, ControlPlane};

impl ControlPlane {
    pub async fn recurring_jobs(
        State(state): State<Arc<ControlPlane>>,
    ) -> Result<Html<String>, (StatusCode, String)> {
        let start = Instant::now();
        let db = state
            .ctx
            .get_db()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let db = db.as_ref();

        let table_config = &state.ctx.table_config;
        let backend = db.get_database_backend();

        // `paused_at` only exists once `recurring_pause` added it; selecting
        // it unconditionally would break the page on a plain Solid Queue schema.
        let pausable = state.ctx.ensure_recurring_pause(db).await;
        let paused_column = if pausable { ", rt.paused_at" } else { "" };

        // Get all recurring tasks (times are loaded separately via /recurring-jobs/times)
        let sql = clean_sql(&format!(
            "SELECT
                rt.id,
                rt.key,
                rt.class_name,
                rt.schedule,
                rt.queue_name,
                rt.priority,
                rt.description{}
            FROM {} rt
            ORDER BY rt.key ASC",
            paused_column, table_config.recurring_tasks
        ));

        let result = db
            .query_all_raw(Statement::from_sql_and_values(backend, &sql, []))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let mut tasks = Vec::with_capacity(result.len());
        for row in result {
            let id: i64 = row.try_get("", "id").unwrap_or_default();
            let key: String = row.try_get("", "key").unwrap_or_default();
            let class_name: String = row.try_get("", "class_name").unwrap_or_default();
            let schedule: String = row.try_get("", "schedule").unwrap_or_default();
            let queue_name: String = row
                .try_get("", "queue_name")
                .unwrap_or_else(|_| "default".to_string());
            let priority: i32 = row.try_get("", "priority").unwrap_or(0);
            let description: Option<String> = row.try_get("", "description").ok();
            let paused_at = pausable
                .then(|| {
                    row.try_get::<Option<chrono::NaiveDateTime>>("", "paused_at")
                        .ok()
                        .flatten()
                })
                .flatten()
                .map(Self::format_naive_datetime);

            tasks.push(RecurringTaskInfo {
                id,
                key,
                class_name,
                schedule,
                queue_name,
                priority,
                description,
                paused_at,
                last_run_at: None,
                next_run_at: None,
            });
        }

        debug!("Fetched recurring tasks in {:?}", start.elapsed());

        let mut context = tera::Context::new();
        context.insert("recurring_tasks", &tasks);
        context.insert("recurring_pause", &pausable);
        context.insert("active_page", "recurring-jobs");

        let html = state
            .render_template("recurring-jobs.html", &mut context)
            .await?;

        Ok(Html(html))
    }

    pub async fn pause_recurring_job(
        State(state): State<Arc<ControlPlane>>,
        Path(id): Path<i64>,
    ) -> Response {
        Self::set_recurring_job_paused(&state, id, true).await;
        state.redirect_to("/recurring-jobs")
    }

    pub async fn resume_recurring_job(
        State(state): State<Arc<ControlPlane>>,
        Path(id): Path<i64>,
    ) -> Response {
        Self::set_recurring_job_paused(&state, id, false).await;
        state.redirect_to("/recurring-jobs")
    }

    /// Both actions are idempotent, so a stale page posting the same state
    /// twice is harmless; without `recurring_pause` the buttons are not
    /// rendered and a direct POST is ignored.
    async fn set_recurring_job_paused(state: &Arc<ControlPlane>, id: i64, paused: bool) {
        let Ok(db) = state.ctx.get_db().await else {
            error!("Failed to get database connection");
            return;
        };
        if !state.ctx.reapply_recurring_pause(db.as_ref()).await {
            warn!("Ignoring pause/resume for recurring task {id}: recurring_pause is not enabled");
            return;
        }
        let paused_at = paused.then(|| chrono::Utc::now().naive_utc());
        match crate::query_builder::recurring_tasks::set_paused_at_by_id(
            db.as_ref(),
            &state.ctx.table_config,
            id,
            paused_at,
        )
        .await
        {
            Ok(changed) => info!(
                "Recurring task {id} {}{}",
                if paused { "paused" } else { "resumed" },
                if changed == 0 { " (no change)" } else { "" }
            ),
            Err(e) => error!("Failed to update pause state of recurring task {id}: {e}"),
        }
    }

    pub async fn run_recurring_job_now(
        State(state): State<Arc<ControlPlane>>,
        Path(id): Path<i64>,
    ) -> Response {
        match admin::run_recurring_now(&state.ctx, admin::RecurringKey::Id(id)).await {
            Ok(admin::RunRecurringOutcome::NotFound) => {
                error!("Failed to run recurring job {}: not found", id)
            }
            Ok(_) => {}
            Err(e) => error!("Failed to run recurring job {}: {}", id, e),
        }
        state.redirect_to("/recurring-jobs")
    }

    /// Returns turbo-stream updates for recurring job schedule (last_run, next_run)
    pub async fn recurring_jobs_schedule(
        State(state): State<Arc<ControlPlane>>,
    ) -> Result<Html<String>, (StatusCode, String)> {
        let db = state
            .ctx
            .get_db()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let db = db.as_ref();
        let table_config = &state.ctx.table_config;
        let backend = db.get_database_backend();

        let pausable = state.ctx.ensure_recurring_pause(db).await;
        let paused_column = if pausable { ", rt.paused_at" } else { "" };

        let sql = clean_sql(&format!(
            "SELECT
                rt.id,
                rt.schedule{},
                (SELECT MAX(re.run_at) FROM {} re WHERE re.task_key = rt.key) as last_run_at
            FROM {} rt
            ORDER BY rt.key ASC",
            paused_column, table_config.recurring_executions, table_config.recurring_tasks
        ));

        let result = db
            .query_all_raw(Statement::from_sql_and_values(backend, &sql, []))
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let mut times = Vec::with_capacity(result.len());
        for row in result {
            let id: i64 = row.try_get("", "id").unwrap_or_default();
            let schedule: String = row.try_get("", "schedule").unwrap_or_default();
            let last_run_at = row
                .try_get::<chrono::NaiveDateTime>("", "last_run_at")
                .ok()
                .map(|dt| Self::format_naive_datetime(dt));
            let paused_at = pausable
                .then(|| {
                    row.try_get::<Option<chrono::NaiveDateTime>>("", "paused_at")
                        .ok()
                        .flatten()
                })
                .flatten()
                .map(Self::format_naive_datetime);
            // A paused task has no next run to count down to.
            let next_run_at = paused_at
                .is_none()
                .then(|| Self::calculate_next_run(&schedule))
                .flatten();

            times.push(serde_json::json!({
                "id": id,
                "last_run_at": last_run_at,
                "next_run_at": next_run_at,
                "paused": paused_at.is_some(),
                "paused_at": paused_at,
            }));
        }

        let mut context = tera::Context::new();
        context.insert("times", &times);
        // The refresh redraws the badge and Pause/Resume button too, so it
        // needs the same inputs as the page.
        context.insert("recurring_pause", &pausable);

        let html = state
            .render_template("recurring-jobs-schedule.html", &mut context)
            .await?;

        Ok(Html(html))
    }

    fn calculate_next_run(schedule: &str) -> Option<String> {
        let cron = crate::context::parse_schedule(schedule).ok()?;

        // Walk the schedule in local time, as the scheduler does
        // (`scheduler.rs`), so "0 3 * * *" shows the same 03:00 it runs at.
        let now = chrono::Local::now();
        let next = cron.find_next_occurrence(&now, false).ok()?;

        // If next occurrence is in the past (just executed), find the one after
        let next = if next <= now {
            cron.find_next_occurrence(&(now + chrono::Duration::seconds(1)), false)
                .ok()?
        } else {
            next
        };

        Some(Self::format_naive_datetime(next.naive_utc()))
    }
}
