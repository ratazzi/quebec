use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, error, info, instrument};

use crate::admin;
use crate::control_plane::{
    models::{FailedJobInfo, FilterOptions, Pagination},
    ControlPlane,
};
use crate::query_builder;

impl ControlPlane {
    pub async fn failed_jobs(
        State(state): State<Arc<ControlPlane>>,
        Query(pagination): Query<Pagination>,
    ) -> Result<Response, (StatusCode, String)> {
        let start = Instant::now();
        let db = state
            .ctx
            .get_db()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let db = db.as_ref();
        let table_config = &state.ctx.table_config;
        debug!("Database connection obtained in {:?}", start.elapsed());

        let start = Instant::now();

        // Calculate pagination offset
        let page_size = state.page_size;
        let offset = (pagination.page - 1) * page_size;

        // Get failed execution records using query_builder (with SQL-level filtering)
        let failed_executions = query_builder::failed_executions::find_paginated(
            db,
            table_config,
            offset,
            page_size,
            pagination.class_name.as_deref(),
            pagination.queue_name.as_deref(),
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        // Create a vector to store failed job information
        let mut failed_jobs: Vec<FailedJobInfo> = Vec::with_capacity(failed_executions.len());

        // Batch-fetch the jobs for this page instead of one query per row.
        let job_ids: Vec<i64> = failed_executions.iter().map(|e| e.job_id).collect();
        let job_map: std::collections::HashMap<i64, _> =
            query_builder::jobs::find_by_ids(db, table_config, job_ids)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
                .into_iter()
                .map(|job| (job.id, job))
                .collect();

        // Get job information for each failed execution
        for execution in failed_executions {
            if let Some(job) = job_map.get(&execution.job_id) {
                failed_jobs.push(FailedJobInfo {
                    id: job.id,
                    queue_name: job.queue_name.clone(),
                    class_name: job.class_name.clone(),
                    priority: job.priority,
                    error: execution.error.unwrap_or_default(),
                    failed_at: Self::format_naive_datetime(execution.created_at),
                });
            }
        }

        // Get global filter options
        let class_names = state
            .get_job_classes()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let queue_names = state
            .get_queue_names()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let filter_options = FilterOptions {
            class_names,
            queue_names,
        };

        debug!("Fetched failed jobs in {:?}", start.elapsed());
        info!("Found {} failed jobs", failed_jobs.len());

        // Get total count of failed jobs for pagination calculation
        let start = Instant::now();

        // Execute count query using query_builder (with same filters).
        // The since/until/error_like filters are only used by the bulk
        // retry/discard endpoints — the list view ignores them.
        let total_count: u64 = query_builder::failed_executions::count_all(
            db,
            table_config,
            pagination.class_name.as_deref(),
            pagination.queue_name.as_deref(),
            None,
            None,
            None,
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        info!("Total failed jobs count: {}", total_count);

        let total_pages = ((total_count as f64) / (page_size as f64)).ceil() as u64;
        let total_pages = total_pages.max(1);

        // Clamp out-of-range page to the last valid page (preserving filters) so
        // actions taken on the final row don't bounce users onto a dead page.
        if pagination.page > total_pages {
            let mut ser = url::form_urlencoded::Serializer::new(String::new());
            ser.append_pair("page", &total_pages.to_string());
            if let Some(cn) = pagination.class_name.as_deref() {
                ser.append_pair("class_name", cn);
            }
            if let Some(qn) = pagination.queue_name.as_deref() {
                ser.append_pair("queue_name", qn);
            }
            let target = format!("{}/failed-jobs?{}", state.base_path, ser.finish());
            return Ok(Self::redirect_back(&target));
        }
        debug!("Fetched count in {:?}", start.elapsed());

        let start = Instant::now();
        let mut context = tera::Context::new();
        context.insert("failed_jobs", &failed_jobs);
        context.insert("filter_options", &filter_options);
        context.insert("current_page_num", &pagination.page);
        context.insert("total_pages", &total_pages);
        context.insert("active_page", "failed-jobs");
        context.insert("filter_class_name", &pagination.class_name);
        context.insert("filter_queue_name", &pagination.queue_name);

        // Use helper method to render template
        let html = state
            .render_template("failed-jobs.html", &mut context)
            .await?;

        debug!("Template rendering completed in {:?}", start.elapsed());

        Ok(Html(html).into_response())
    }

    #[instrument(skip(state), fields(path = "/failed-jobs/{id}/retry"))]
    pub async fn retry_failed_job(
        State(state): State<Arc<ControlPlane>>,
        headers: HeaderMap,
        Path(id): Path<i64>,
    ) -> Response {
        let redirect = state.referer_or(&headers, "/failed-jobs");

        match admin::retry_failed(&state.ctx, id).await {
            Ok(true) => {
                info!("Retried failed job {}", id);
                Self::redirect_back(&redirect)
            }
            Ok(false) => {
                info!("Failed job {} already gone", id);
                Self::not_found_response()
            }
            Err(e) => {
                error!("Failed to retry job {}: {}", id, e);
                Self::error_response()
            }
        }
    }

    #[instrument(skip(state), fields(path = "/failed-jobs/{id}/delete"))]
    pub async fn delete_failed_job(
        State(state): State<Arc<ControlPlane>>,
        headers: HeaderMap,
        Path(id): Path<i64>,
    ) -> Response {
        let redirect = state.referer_or(&headers, "/failed-jobs");

        match admin::discard_failed(&state.ctx, id).await {
            Ok(true) => {
                info!("Deleted failed job {}", id);
                Self::redirect_back(&redirect)
            }
            Ok(false) => {
                info!("Failed job {} already gone", id);
                Self::not_found_response()
            }
            Err(e) => {
                error!("Failed to delete job {}: {}", id, e);
                Self::error_response()
            }
        }
    }

    #[instrument(skip(state), fields(path = "/failed-jobs/all/retry"))]
    pub async fn retry_all_failed_jobs(
        State(state): State<Arc<ControlPlane>>,
        Query(pagination): Query<Pagination>,
        headers: HeaderMap,
    ) -> Response {
        let (since, until) = match parse_time_bounds(&pagination) {
            Ok(v) => v,
            Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
        };

        let redirect = state.referer_without_page_or(&headers, "/failed-jobs");
        let filter = failed_filter(&pagination, since, until);

        match admin::retry_all_failed(&state.ctx, filter).await {
            Ok(count) => {
                info!("Retried all {} failed jobs", count);
                Self::redirect_back(&redirect)
            }
            Err(e) => {
                error!("Failed to retry all jobs: {}", e);
                Self::error_response()
            }
        }
    }

    #[instrument(skip(state), fields(path = "/failed-jobs/all/delete"))]
    pub async fn discard_all_failed_jobs(
        State(state): State<Arc<ControlPlane>>,
        Query(pagination): Query<Pagination>,
        headers: HeaderMap,
    ) -> Response {
        let (since, until) = match parse_time_bounds(&pagination) {
            Ok(v) => v,
            Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
        };

        let redirect = state.referer_without_page_or(&headers, "/failed-jobs");
        let filter = failed_filter(&pagination, since, until);

        match admin::discard_all_failed(&state.ctx, filter).await {
            Ok(count) => {
                info!("Discarded all {} failed jobs", count);
                Self::redirect_back(&redirect)
            }
            Err(e) => {
                error!("Failed to discard all jobs: {}", e);
                Self::error_response()
            }
        }
    }
}

fn failed_filter(
    pagination: &Pagination,
    since: Option<chrono::NaiveDateTime>,
    until: Option<chrono::NaiveDateTime>,
) -> admin::FailedFilter {
    admin::FailedFilter {
        class_name: pagination.class_name.clone(),
        queue_name: pagination.queue_name.clone(),
        since,
        until,
        error_like: pagination.error_like.clone(),
    }
}

/// Parse the optional `since` / `until` query strings into `NaiveDateTime`.
/// Accepted formats: RFC 3339 with timezone (`2026-05-17T12:00:00Z`),
/// naive ISO (`2026-05-17T12:00:00`), or `YYYY-MM-DD HH:MM:SS`. RFC 3339
/// values are normalized to UTC before being stripped of the offset, matching
/// how `created_at` is stored in the DB.
fn parse_time_bounds(
    pagination: &Pagination,
) -> Result<(Option<chrono::NaiveDateTime>, Option<chrono::NaiveDateTime>), String> {
    let parse = |raw: &str| -> Result<chrono::NaiveDateTime, String> {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
            return Ok(dt.naive_utc());
        }
        chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S")
            .or_else(|_| chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S"))
            .map_err(|e| format!("invalid timestamp '{raw}': {e}"))
    };

    let since = pagination
        .since
        .as_deref()
        .map(parse)
        .transpose()
        .map_err(|e| format!("since: {e}"))?;
    let until = pagination
        .until
        .as_deref()
        .map(parse)
        .transpose()
        .map_err(|e| format!("until: {e}"))?;
    Ok((since, until))
}
