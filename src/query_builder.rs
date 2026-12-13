//! Dynamic query builder for supporting configurable table names.
//!
//! This module provides functions to build and execute SQL queries using sea-query,
//! allowing table names to be dynamically set at runtime via TableConfig.

use sea_orm::sea_query::{
    Alias, Asterisk, Cond, DeleteStatement, Expr, InsertStatement, LockBehavior, LockType,
    MysqlQueryBuilder, Order, PostgresQueryBuilder, Query, Returning, SelectStatement,
    SqliteQueryBuilder, UpdateStatement,
};
use sea_orm::{
    ConnectionTrait, DbBackend, DbErr, ExprTrait, FromQueryResult, SqlErr, Statement, Value,
};

use crate::context::TableConfig;
use crate::dialect::Dialect;

/// Quote an SQL identifier with the delimiter required by the database backend.
pub(crate) fn quote_identifier(backend: DbBackend, identifier: &str) -> String {
    match Dialect::from(backend) {
        Dialect::MySql => format!("`{}`", identifier.replace('`', "``")),
        Dialect::Postgres | Dialect::Sqlite => {
            format!("\"{}\"", identifier.replace('"', "\"\""))
        }
    }
}

/// Keep generated MySQL index identifiers within its 64-character limit.
/// Short names retain their historical spelling; long names use a stable
/// suffix so distinct indexes on one table do not collide when truncated.
pub(crate) fn index_name(backend: DbBackend, name: &str) -> String {
    if backend != DbBackend::MySql || name.chars().count() <= 64 {
        return name.to_owned();
    }
    let mut hash = 0xcbf29ce484222325u64;
    for byte in name.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{}_{hash:016x}", name.chars().take(47).collect::<String>())
}

#[cfg(test)]
mod identifier_tests {
    use super::*;

    #[test]
    fn quotes_identifiers_for_each_backend() {
        assert_eq!(quote_identifier(DbBackend::Postgres, "key"), "\"key\"");
        assert_eq!(quote_identifier(DbBackend::Sqlite, "key"), "\"key\"");
        assert_eq!(quote_identifier(DbBackend::MySql, "key"), "`key`");
    }

    #[test]
    fn escapes_identifier_delimiters() {
        assert_eq!(
            quote_identifier(DbBackend::Postgres, "quoted\"name"),
            "\"quoted\"\"name\""
        );
        assert_eq!(
            quote_identifier(DbBackend::MySql, "quoted`name"),
            "`quoted``name`"
        );
    }

    #[test]
    fn mysql_generated_index_name_is_stable_and_bounded() {
        let short = "idx_solid_queue_ready_executions_priority_job";
        assert_eq!(index_name(DbBackend::MySql, short), short);
        let long = "idx_mbu_expired_16_2_1_7b484e_blocked_executions_key_priority_job";
        let shortened = index_name(DbBackend::MySql, long);
        assert_eq!(shortened.chars().count(), 64);
        assert_eq!(shortened, index_name(DbBackend::MySql, long));
        assert_ne!(
            shortened,
            index_name(
                DbBackend::MySql,
                "idx_mbu_expired_16_2_1_7b484e_blocked_executions_expires_at_key"
            )
        );
        assert_eq!(index_name(DbBackend::Postgres, long), long);
    }
}

/// Build SQL string from a SelectStatement based on database backend
pub fn build_select_sql(backend: DbBackend, query: &SelectStatement) -> (String, Vec<Value>) {
    let (sql, values) = match Dialect::from(backend) {
        Dialect::Postgres => query.build(PostgresQueryBuilder),
        Dialect::Sqlite => query.build(SqliteQueryBuilder),
        Dialect::MySql => query.build(MysqlQueryBuilder),
    };
    (sql, values.into_iter().collect())
}

/// Build SQL string from an InsertStatement based on database backend
pub fn build_insert_sql(backend: DbBackend, query: &InsertStatement) -> (String, Vec<Value>) {
    let (sql, values) = match Dialect::from(backend) {
        Dialect::Postgres => query.build(PostgresQueryBuilder),
        Dialect::Sqlite => query.build(SqliteQueryBuilder),
        Dialect::MySql => query.build(MysqlQueryBuilder),
    };
    (sql, values.into_iter().collect())
}

/// Build SQL string from an UpdateStatement based on database backend
pub fn build_update_sql(backend: DbBackend, query: &UpdateStatement) -> (String, Vec<Value>) {
    let (sql, values) = match Dialect::from(backend) {
        Dialect::Postgres => query.build(PostgresQueryBuilder),
        Dialect::Sqlite => query.build(SqliteQueryBuilder),
        Dialect::MySql => query.build(MysqlQueryBuilder),
    };
    (sql, values.into_iter().collect())
}

/// Build SQL string from a DeleteStatement based on database backend
pub fn build_delete_sql(backend: DbBackend, query: &DeleteStatement) -> (String, Vec<Value>) {
    let (sql, values) = match Dialect::from(backend) {
        Dialect::Postgres => query.build(PostgresQueryBuilder),
        Dialect::Sqlite => query.build(SqliteQueryBuilder),
        Dialect::MySql => query.build(MysqlQueryBuilder),
    };
    (sql, values.into_iter().collect())
}

/// Row lock for rows a process is about to take over, like Solid Queue's
/// `non_blocking_lock`: `FOR UPDATE SKIP LOCKED`, or plain `FOR UPDATE` when
/// `use_skip_locked` is off (for databases without SKIP LOCKED, e.g. MySQL
/// 5.7). Turning SKIP LOCKED off must never drop the lock itself, or
/// concurrent dispatchers and workers would take the same rows. SQLite has no
/// row locks (writes are serialised), so it gets no clause.
fn lock_clause(backend: DbBackend, use_skip_locked: bool) -> &'static str {
    match (backend, use_skip_locked) {
        (DbBackend::Sqlite, _) => "",
        (_, true) => "FOR UPDATE SKIP LOCKED",
        (_, false) => "FOR UPDATE",
    }
}

/// [`lock_clause`] for a sea-query SELECT. The SQLite builder leaves the lock
/// out by itself.
fn non_blocking_lock(query: &mut SelectStatement, use_skip_locked: bool) {
    if use_skip_locked {
        query.lock_with_behavior(LockType::Update, LockBehavior::SkipLocked);
    } else {
        query.lock(LockType::Update);
    }
}

/// Execute a SELECT query and return multiple results
pub async fn execute_select<T, C>(db: &C, query: SelectStatement) -> Result<Vec<T>, DbErr>
where
    T: FromQueryResult,
    C: ConnectionTrait,
{
    let (sql, values) = build_select_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
    T::find_by_statement(stmt).all(db).await
}

/// Execute a SELECT query and return a single result
/// Adds LIMIT 1 to the query for efficiency
pub async fn execute_select_one<T, C>(
    db: &C,
    mut query: SelectStatement,
) -> Result<Option<T>, DbErr>
where
    T: FromQueryResult,
    C: ConnectionTrait,
{
    // Add LIMIT 1 to avoid fetching unnecessary rows
    query.limit(1);
    let (sql, values) = build_select_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
    T::find_by_statement(stmt).one(db).await
}

/// Execute an INSERT query and return the last insert ID
pub async fn execute_insert<C>(db: &C, query: InsertStatement) -> Result<i64, DbErr>
where
    C: ConnectionTrait,
{
    let (sql, values) = build_insert_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);

    // For PostgreSQL with RETURNING clause, we need to query the result
    // For SQLite and MySQL, use last_insert_id()
    match Dialect::from(db.get_database_backend()) {
        Dialect::Postgres => {
            // PostgreSQL returns the ID via RETURNING clause as a query result
            let row = db.query_one_raw(stmt).await?;
            row.map(|r| r.try_get::<i64>("", "id"))
                .transpose()?
                .ok_or_else(|| DbErr::Custom("Insert did not return an ID".to_string()))
        }
        Dialect::Sqlite | Dialect::MySql => {
            let result = db.execute_raw(stmt).await?;
            Ok(result.last_insert_id() as i64)
        }
    }
}

/// Execute an INSERT query with RETURNING * and return the full model
/// For PostgreSQL/SQLite: uses RETURNING * to get all columns in one query
/// For MySQL: falls back to insert + select (MySQL doesn't support RETURNING)
pub async fn execute_insert_returning<T, C>(
    db: &C,
    mut query: InsertStatement,
    fallback_select: impl FnOnce(i64) -> SelectStatement,
) -> Result<T, DbErr>
where
    T: FromQueryResult,
    C: ConnectionTrait,
{
    match Dialect::from(db.get_database_backend()) {
        Dialect::Postgres | Dialect::Sqlite => {
            // Add RETURNING * for Postgres/SQLite
            query.returning(Returning::new().all());
            let (sql, values) = build_insert_sql(db.get_database_backend(), &query);
            let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
            T::find_by_statement(stmt).one(db).await?.ok_or_else(|| {
                DbErr::Custom("Insert with RETURNING did not return a row".to_string())
            })
        }
        Dialect::MySql => {
            // MySQL doesn't support RETURNING, fall back to insert + select
            query.returning_col(col("id"));
            let (sql, values) = build_insert_sql(db.get_database_backend(), &query);
            let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
            let result = db.execute_raw(stmt).await?;
            let id = result.last_insert_id() as i64;

            // Use the provided fallback select query
            let select_query = fallback_select(id);
            execute_select_one(db, select_query)
                .await?
                .ok_or_else(|| DbErr::Custom("Failed to find inserted row".to_string()))
        }
    }
}

/// Execute an UPDATE query and return the number of affected rows
pub async fn execute_update<C>(db: &C, query: UpdateStatement) -> Result<u64, DbErr>
where
    C: ConnectionTrait,
{
    let (sql, values) = build_update_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
    let result = db.execute_raw(stmt).await?;
    Ok(result.rows_affected())
}

/// Execute a DELETE query and return the number of affected rows
pub async fn execute_delete<C>(db: &C, query: DeleteStatement) -> Result<u64, DbErr>
where
    C: ConnectionTrait,
{
    let (sql, values) = build_delete_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
    let result = db.execute_raw(stmt).await?;
    Ok(result.rows_affected())
}

/// Execute a SELECT COUNT query and return the count
pub async fn execute_count<C>(db: &C, query: SelectStatement) -> Result<u64, DbErr>
where
    C: ConnectionTrait,
{
    let (sql, values) = build_select_sql(db.get_database_backend(), &query);
    let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
    let row = db.query_one_raw(stmt).await?;
    match row {
        Some(row) => {
            let count: i64 = row.try_get_by_index(0)?;
            Ok(count as u64)
        }
        None => Ok(0),
    }
}

/// Helper to create a column alias
pub fn col(name: &str) -> Alias {
    Alias::new(name)
}

/// Build the SQL returning the sorted distinct values of an indexed,
/// NOT NULL column.
///
/// Postgres has no automatic skip scan, so a plain `SELECT DISTINCT col`
/// scans every row even with an index on `col`. Emulate a loose index
/// scan with a recursive CTE: each step does a single index seek for the
/// next larger value, making the query cost O(distinct values) instead of
/// O(rows). MySQL 8.0+ already performs a loose index scan for this, and
/// SQLite is only used for small test databases, so both keep the plain
/// DISTINCT. The terminating NULL row (produced when no larger value
/// remains) is filtered out at the end.
fn distinct_column_sql(backend: DbBackend, table_name: &str, column: &str) -> String {
    let q = match backend {
        DbBackend::MySql => '`',
        _ => '"',
    };

    match backend {
        DbBackend::Postgres => format!(
            "WITH RECURSIVE t AS (\n    \
             (SELECT {q}{column}{q} FROM {q}{table_name}{q} ORDER BY {q}{column}{q} ASC LIMIT 1)\n    \
             UNION ALL\n    \
             SELECT (SELECT {q}{column}{q} FROM {q}{table_name}{q} \
             WHERE {q}{column}{q} > t.{q}{column}{q} ORDER BY {q}{column}{q} ASC LIMIT 1)\n    \
             FROM t WHERE t.{q}{column}{q} IS NOT NULL\n\
             )\n\
             SELECT {q}{column}{q} FROM t WHERE {q}{column}{q} IS NOT NULL \
             ORDER BY {q}{column}{q} ASC"
        ),
        _ => format!(
            r#"SELECT DISTINCT {q}{column}{q} FROM {q}{table_name}{q} ORDER BY {q}{column}{q} ASC"#
        ),
    }
}

/// Fetch the sorted distinct values of an indexed column via a backend
/// query plan that avoids a full-table scan on Postgres.
async fn distinct_indexed_column<C>(
    db: &C,
    table_name: &str,
    column: &'static str,
) -> Result<Vec<String>, DbErr>
where
    C: ConnectionTrait,
{
    let backend = db.get_database_backend();
    let sql = distinct_column_sql(backend, table_name, column);
    let stmt = Statement::from_string(backend, sql);
    let rows = db.query_all_raw(stmt).await?;

    rows.into_iter()
        .map(|row| row.try_get("", column))
        .collect()
}

// =============================================================================
// Jobs table queries
// =============================================================================

pub mod jobs {
    use super::*;
    use crate::entities::quebec_jobs;
    use chrono::SubsecRound;

    /// Find a job by ID
    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Find jobs by IDs
    pub async fn find_by_ids<C>(
        db: &C,
        table_config: &TableConfig,
        ids: Vec<i64>,
    ) -> Result<Vec<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        if ids.is_empty() {
            return Ok(vec![]);
        }

        let chunk_size = match db.get_database_backend() {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };

        let mut results = Vec::with_capacity(ids.len());
        for chunk in ids.chunks(chunk_size) {
            let table = Alias::new(&table_config.jobs);
            let query = Query::select()
                .column(Asterisk)
                .from(table)
                .and_where(Expr::col(col("id")).is_in(chunk.iter().copied()))
                .to_owned();
            results.extend(execute_select::<quebec_jobs::Model, _>(db, query).await?);
        }
        Ok(results)
    }

    /// Column list and values for one jobs row. `batch_id` is only named when
    /// present so a Solid Queue database that predates the batches migration
    /// keeps accepting non-batched jobs.
    #[allow(clippy::too_many_arguments)]
    fn job_columns_and_values(
        queue_name: &str,
        class_name: &str,
        arguments: Option<&str>,
        priority: i32,
        active_job_id: Option<&str>,
        scheduled_at: Option<chrono::NaiveDateTime>,
        concurrency_key: Option<&str>,
        batch_id: Option<i64>,
        now: chrono::NaiveDateTime,
    ) -> (Vec<Alias>, Vec<sea_orm::sea_query::SimpleExpr>) {
        let mut columns = vec![
            col("queue_name"),
            col("class_name"),
            col("arguments"),
            col("priority"),
            col("active_job_id"),
            col("scheduled_at"),
            col("concurrency_key"),
            col("created_at"),
            col("updated_at"),
        ];
        let mut values: Vec<sea_orm::sea_query::SimpleExpr> = vec![
            queue_name.into(),
            class_name.into(),
            arguments.into(),
            priority.into(),
            active_job_id.into(),
            scheduled_at.into(),
            concurrency_key.into(),
            now.into(),
            now.into(),
        ];
        if let Some(batch_id) = batch_id {
            columns.push(col("batch_id"));
            values.push(batch_id.into());
        }
        (columns, values)
    }

    /// Insert a new job and return its ID
    #[allow(clippy::too_many_arguments)]
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        class_name: &str,
        arguments: Option<&str>,
        priority: i32,
        active_job_id: Option<&str>,
        scheduled_at: Option<chrono::NaiveDateTime>,
        concurrency_key: Option<&str>,
        batch_id: Option<i64>,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let now = chrono::Utc::now().naive_utc();

        let (columns, values) = job_columns_and_values(
            queue_name,
            class_name,
            arguments,
            priority,
            active_job_id,
            scheduled_at,
            concurrency_key,
            batch_id,
            now,
        );
        let mut query = Query::insert()
            .into_table(table)
            .columns(columns)
            .values_panic(values)
            .to_owned();

        // For PostgreSQL, add RETURNING clause
        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Insert a new job and return the full model (optimized with RETURNING * for Postgres/SQLite)
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_returning<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        class_name: &str,
        arguments: Option<&str>,
        priority: i32,
        active_job_id: Option<&str>,
        scheduled_at: Option<chrono::NaiveDateTime>,
        concurrency_key: Option<&str>,
        batch_id: Option<i64>,
    ) -> Result<quebec_jobs::Model, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = table_config.jobs.clone();
        let table = Alias::new(&table_name);
        let now = chrono::Utc::now().naive_utc();

        let (columns, values) = job_columns_and_values(
            queue_name,
            class_name,
            arguments,
            priority,
            active_job_id,
            scheduled_at,
            concurrency_key,
            batch_id,
            now,
        );
        let query = Query::insert()
            .into_table(table)
            .columns(columns)
            .values_panic(values)
            .to_owned();

        // Use execute_insert_returning which handles RETURNING * for Postgres/SQLite
        // and falls back to insert + select for MySQL
        execute_insert_returning(db, query, |id| {
            Query::select()
                .column(Asterisk)
                .from(Alias::new(&table_name))
                .and_where(Expr::col(col("id")).eq(id))
                .to_owned()
        })
        .await
    }

    /// Update a job's finished_at timestamp
    pub async fn mark_finished<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let now = chrono::Utc::now().naive_utc();

        let query = Query::update()
            .table(table)
            .values([
                (col("finished_at"), now.into()),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_update(db, query).await
    }

    /// Update arguments JSON for a job
    pub async fn update_arguments<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        arguments: &str,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let now = chrono::Utc::now().naive_utc();

        let query = Query::update()
            .table(table)
            .values([
                (col("arguments"), arguments.into()),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_update(db, query).await
    }

    /// Delete a job by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Mark multiple jobs as finished by their IDs
    pub async fn mark_finished_by_ids<C>(
        db: &C,
        table_config: &TableConfig,
        ids: Vec<i64>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        if ids.is_empty() {
            return Ok(0);
        }
        let table = Alias::new(&table_config.jobs);
        let now = chrono::Utc::now().naive_utc();

        let query = Query::update()
            .table(table)
            .values([
                (col("finished_at"), now.into()),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).is_in(ids))
            .to_owned();

        execute_update(db, query).await
    }

    /// Count all jobs
    pub async fn count_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .to_owned();

        execute_count(db, query).await
    }

    /// Count finished jobs in a time range
    pub async fn count_finished_in_range<C>(
        db: &C,
        table_config: &TableConfig,
        start: chrono::NaiveDateTime,
        end: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let mut query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("finished_at")).is_not_null())
            .and_where(Expr::col(col("finished_at")).gte(start))
            .to_owned();

        if let Some(end_time) = end {
            query = query
                .and_where(Expr::col(col("finished_at")).lt(end_time))
                .to_owned();
        }

        execute_count(db, query).await
    }

    /// Count jobs created in a time range
    pub async fn count_created_in_range<C>(
        db: &C,
        table_config: &TableConfig,
        start: chrono::NaiveDateTime,
        end: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let mut query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("created_at")).gte(start))
            .to_owned();

        if let Some(end_time) = end {
            query = query
                .and_where(Expr::col(col("created_at")).lt(end_time))
                .to_owned();
        }

        execute_count(db, query).await
    }

    /// Find finished jobs with pagination
    pub async fn find_finished_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        offset: u64,
        limit: u64,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<Vec<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let mut query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("finished_at")).is_not_null())
            .order_by(col("finished_at"), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        if let Some(cn) = class_name {
            query.and_where(Expr::col(col("class_name")).eq(cn));
        }
        if let Some(qn) = queue_name {
            query.and_where(Expr::col(col("queue_name")).eq(qn));
        }

        execute_select(db, query).await
    }

    /// Find jobs by queue with pagination
    pub async fn find_by_queue_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Vec<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .order_by(col("created_at"), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Count jobs by queue name
    pub async fn count_by_queue<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .to_owned();

        execute_count(db, query).await
    }

    /// Count unfinished jobs by queue name
    pub async fn count_by_queue_unfinished<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .and_where(Expr::col(col("finished_at")).is_null())
            .to_owned();

        execute_count(db, query).await
    }

    /// Find unfinished jobs by queue with pagination
    pub async fn find_by_queue_unfinished_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Vec<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .and_where(Expr::col(col("finished_at")).is_null())
            .order_by(col("created_at"), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Get distinct queue names
    pub async fn get_queue_names<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        distinct_indexed_column(db, &table_config.jobs, "queue_name").await
    }

    /// Get distinct class names
    pub async fn get_class_names<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        distinct_indexed_column(db, &table_config.jobs, "class_name").await
    }

    /// Data needed to bulk-insert a single job row.
    pub struct BulkJobRow {
        pub queue_name: String,
        pub class_name: String,
        pub arguments: Option<String>,
        pub priority: i32,
        pub active_job_id: String,
        pub scheduled_at: Option<chrono::NaiveDateTime>,
        pub concurrency_key: Option<String>,
        pub batch_id: Option<i64>,
    }

    /// Map `RETURNING id, active_job_id` rows back onto the input rows.
    /// PostgreSQL and SQLite return rows in VALUES order in practice, but SQL
    /// does not promise it, so the order is checked against active_job_id and
    /// a lookup is used when it differs.
    fn ids_in_input_order(
        rows: &[BulkJobRow],
        returned: &[(i64, Option<String>)],
    ) -> Result<Vec<i64>, DbErr> {
        if returned.len() != rows.len() {
            return Err(DbErr::Custom(format!(
                "bulk insert returned {} rows for {} jobs",
                returned.len(),
                rows.len()
            )));
        }
        let in_order = rows
            .iter()
            .zip(returned)
            .all(|(row, (_, aj))| aj.as_deref() == Some(row.active_job_id.as_str()));
        if in_order {
            return Ok(returned.iter().map(|(id, _)| *id).collect());
        }
        let by_active_job_id: std::collections::HashMap<&str, i64> = returned
            .iter()
            .filter_map(|(id, aj)| aj.as_deref().map(|aj| (aj, *id)))
            .collect();
        if by_active_job_id.len() != rows.len() {
            return Err(DbErr::Custom(
                "bulk insert returned rows out of order with non-unique active_job_id".into(),
            ));
        }
        rows.iter()
            .map(|row| {
                by_active_job_id
                    .get(row.active_job_id.as_str())
                    .copied()
                    .ok_or_else(|| {
                        DbErr::Custom(format!(
                            "bulk insert returned no id for active_job_id {}",
                            row.active_job_id
                        ))
                    })
            })
            .collect()
    }

    /// Bytes one MySQL bulk job INSERT carries at most, however large the
    /// server's `max_allowed_packet`: past this, a bigger statement no longer
    /// saves a noticeable share of round trips.
    const MYSQL_INSERT_MAX_BYTES: usize = 16 * 1024 * 1024;

    /// Budget used when `@@max_allowed_packet` can't be read: the smallest
    /// default a supported server ships with (4 MiB, MySQL 5.7 / MariaDB < 10.2).
    const MYSQL_PACKET_FALLBACK: usize = 4 * 1024 * 1024;

    /// What a row adds to the INSERT besides its strings: the integer and
    /// timestamp values, their type and null markers, and the placeholders.
    const BULK_ROW_OVERHEAD: usize = 128;

    /// Bytes `row` adds to a bulk INSERT, roughly but not under.
    fn row_bytes(row: &BulkJobRow) -> usize {
        BULK_ROW_OVERHEAD
            + row.queue_name.len()
            + row.class_name.len()
            + row.arguments.as_ref().map_or(0, String::len)
            + row.active_job_id.len()
            + row.concurrency_key.as_ref().map_or(0, String::len)
    }

    /// The byte budget for one MySQL bulk INSERT: half the server's
    /// `max_allowed_packet`, leaving room for the statement around the
    /// values, and at most `MYSQL_INSERT_MAX_BYTES`.
    async fn mysql_insert_budget<C>(db: &C) -> usize
    where
        C: ConnectionTrait,
    {
        let stmt = Statement::from_string(DbBackend::MySql, "SELECT @@max_allowed_packet");
        let packet = match db.query_one_raw(stmt).await {
            // A system variable reads back as BIGINT UNSIGNED.
            Ok(Some(row)) => row
                .try_get_by_index::<u64>(0)
                .ok()
                .and_then(|bytes| usize::try_from(bytes).ok()),
            Ok(None) => None,
            Err(e) => {
                tracing::warn!("Could not read max_allowed_packet, assuming 4 MiB: {}", e);
                None
            }
        };
        (packet.unwrap_or(MYSQL_PACKET_FALLBACK) / 2).min(MYSQL_INSERT_MAX_BYTES)
    }

    /// Consecutive runs of `rows`, each at most `max_rows` long and, past its
    /// first row, at most `max_bytes` (as `row_bytes` counts them).
    fn chunks_within(
        rows: &[BulkJobRow],
        max_rows: usize,
        max_bytes: usize,
    ) -> impl Iterator<Item = &[BulkJobRow]> {
        let mut rest = rows;
        std::iter::from_fn(move || {
            if rest.is_empty() {
                return None;
            }
            let mut bytes = 0usize;
            let len = rest
                .iter()
                .take(max_rows)
                .position(|row| {
                    bytes = bytes.saturating_add(row_bytes(row));
                    bytes > max_bytes
                })
                .map_or(rest.len().min(max_rows), |over| over.max(1));
            let (chunk, tail) = rest.split_at(len);
            rest = tail;
            Some(chunk)
        })
    }

    /// Bulk insert jobs and return inserted models.
    /// PostgreSQL/SQLite: uses RETURNING id, active_job_id; other columns come from `rows`.
    /// MySQL: one multi-row INSERT, then one SELECT of the new ids.
    /// SQLite: auto-chunks at 111 rows (9 cols * 111 = 999).
    pub async fn insert_all_returning<C>(
        db: &C,
        table_config: &TableConfig,
        rows: &[BulkJobRow],
        now: chrono::NaiveDateTime,
    ) -> Result<Vec<quebec_jobs::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        if rows.is_empty() {
            return Ok(vec![]);
        }

        let backend = db.get_database_backend();
        // Name `batch_id` only when some row carries one (see job_columns_and_values).
        let with_batch = rows.iter().any(|r| r.batch_id.is_some());
        let cols_per_row: usize = if with_batch { 10 } else { 9 };
        // SQLite: 999 bind vars → 111 rows; PostgreSQL: 65535 bind vars → 7281 rows
        let max_params = match backend {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };
        let chunk_size = max_params / cols_per_row;

        let mut all_models: Vec<quebec_jobs::Model> = Vec::with_capacity(rows.len());

        // MySQL also caps a statement's size (`max_allowed_packet`), so its
        // chunks stop at a byte budget too.
        let byte_budget = match Dialect::from(backend) {
            Dialect::MySql => mysql_insert_budget(db).await,
            Dialect::Postgres | Dialect::Sqlite => usize::MAX,
        };

        for chunk in chunks_within(rows, chunk_size, byte_budget) {
            let table = Alias::new(&table_config.jobs);
            let mut columns = vec![
                col("queue_name"),
                col("class_name"),
                col("arguments"),
                col("priority"),
                col("active_job_id"),
                col("scheduled_at"),
                col("concurrency_key"),
                col("created_at"),
                col("updated_at"),
            ];
            if with_batch {
                columns.push(col("batch_id"));
            }
            let mut query = Query::insert()
                .into_table(table)
                .columns(columns)
                .to_owned();

            for row in chunk {
                let mut values: Vec<sea_orm::sea_query::SimpleExpr> = vec![
                    row.queue_name.as_str().into(),
                    row.class_name.as_str().into(),
                    row.arguments.as_deref().into(),
                    row.priority.into(),
                    row.active_job_id.as_str().into(),
                    row.scheduled_at.into(),
                    row.concurrency_key.as_deref().into(),
                    now.into(),
                    now.into(),
                ];
                if with_batch {
                    values.push(row.batch_id.into());
                }
                query.values_panic(values);
            }

            let returned = match Dialect::from(backend) {
                Dialect::Postgres | Dialect::Sqlite => {
                    // The database generates only `id`; every other column is
                    // a value sent in this statement. Returning `id,
                    // active_job_id` instead of `*` keeps `arguments` off the
                    // wire and lets rows be matched by active_job_id.
                    query.returning(Returning::new().columns([col("id"), col("active_job_id")]));
                    let (sql, values) = build_insert_sql(backend, &query);
                    let stmt = Statement::from_sql_and_values(backend, &sql, values);
                    db.query_all_raw(stmt).await?
                }
                Dialect::MySql => {
                    // No RETURNING on MySQL. As Solid Queue's `insert_all`
                    // then `where(active_job_id:)`: one multi-row INSERT, then
                    // one SELECT for the ids. LAST_INSERT_ID() is the id of the
                    // statement's first row and every row it inserted has an id
                    // at or above it, so the lookup walks the primary key from
                    // there: only the newest rows, with no index on
                    // active_job_id needed.
                    let (sql, values) = build_insert_sql(backend, &query);
                    let first_id = db
                        .execute_raw(Statement::from_sql_and_values(backend, &sql, values))
                        .await?
                        .last_insert_id();
                    let mut select = Query::select();
                    select
                        .columns([col("id"), col("active_job_id")])
                        .from(Alias::new(&table_config.jobs))
                        .and_where(Expr::col(col("id")).gte(first_id))
                        .and_where(
                            Expr::col(col("active_job_id"))
                                .is_in(chunk.iter().map(|r| r.active_job_id.as_str())),
                        )
                        .order_by(col("id"), Order::Asc);
                    let (sql, values) = build_select_sql(backend, &select);
                    db.query_all_raw(Statement::from_sql_and_values(backend, &sql, values))
                        .await?
                }
            }
            .iter()
            .map(|r| {
                Ok((
                    r.try_get::<i64>("", "id")?,
                    r.try_get::<Option<String>>("", "active_job_id")?,
                ))
            })
            .collect::<Result<Vec<_>, DbErr>>()?;
            let ids = ids_in_input_order(chunk, &returned)?;
            // PostgreSQL and MySQL `datetime(6)` store timestamps at
            // microsecond precision (sqlx truncates on encode); mirror that so
            // the models equal what reading the rows back would return.
            let stored = |t: chrono::NaiveDateTime| match Dialect::from(backend) {
                Dialect::Postgres | Dialect::MySql => t.trunc_subsecs(6),
                Dialect::Sqlite => t,
            };
            all_models.extend(chunk.iter().zip(ids).map(|(row, id)| quebec_jobs::Model {
                id,
                queue_name: row.queue_name.clone(),
                class_name: row.class_name.clone(),
                arguments: row.arguments.clone(),
                priority: row.priority,
                active_job_id: Some(row.active_job_id.clone()),
                scheduled_at: row.scheduled_at.map(stored),
                finished_at: None,
                concurrency_key: row.concurrency_key.clone(),
                created_at: stored(now),
                updated_at: stored(now),
                batch_id: row.batch_id,
            }));
        }

        Ok(all_models)
    }

    /// Delete finished jobs older than the specified timestamp in batches.
    /// Uses subquery DELETE pattern to avoid SQLite's 999 bind variable limit.
    /// Returns the number of deleted rows.
    pub async fn delete_finished_before<C>(
        db: &C,
        table_config: &TableConfig,
        finished_before: chrono::NaiveDateTime,
        batch_size: u64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.jobs;
        let backend = db.get_database_backend();

        // Use raw SQL with subquery to avoid SQLite's 999 bind variable limit
        // This pattern: DELETE FROM table WHERE id IN (SELECT id FROM table WHERE ... LIMIT ?)
        let sql = match Dialect::from(backend) {
            Dialect::Postgres => format!(
                r#"DELETE FROM "{table_name}" WHERE "id" IN (SELECT "id" FROM "{table_name}" WHERE "finished_at" IS NOT NULL AND "finished_at" < $1 LIMIT $2)"#
            ),
            Dialect::MySql => format!(
                r#"DELETE FROM `{table_name}` WHERE `id` IN (SELECT `id` FROM (SELECT `id` FROM `{table_name}` WHERE `finished_at` IS NOT NULL AND `finished_at` < ? LIMIT ?) AS tmp)"#
            ),
            Dialect::Sqlite => format!(
                r#"DELETE FROM "{table_name}" WHERE "id" IN (SELECT "id" FROM "{table_name}" WHERE "finished_at" IS NOT NULL AND "finished_at" < ? LIMIT ?)"#
            ),
        };

        let stmt = Statement::from_sql_and_values(
            backend,
            sql,
            [finished_before.into(), (batch_size as i64).into()],
        );

        let result = db.execute_raw(stmt).await?;
        Ok(result.rows_affected())
    }

    /// Count finished jobs older than the specified timestamp.
    /// Used to check how many jobs are clearable.
    pub async fn count_finished_before<C>(
        db: &C,
        table_config: &TableConfig,
        finished_before: chrono::NaiveDateTime,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.jobs);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("finished_at")).is_not_null())
            .and_where(Expr::col(col("finished_at")).lt(finished_before))
            .to_owned();

        execute_count(db, query).await
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn sqlite_uses_plain_distinct() {
            let sql = distinct_column_sql(DbBackend::Sqlite, "solid_queue_jobs", "class_name");
            assert_eq!(
                sql,
                r#"SELECT DISTINCT "class_name" FROM "solid_queue_jobs" ORDER BY "class_name" ASC"#
            );
        }

        #[test]
        fn mysql_uses_backtick_quoting() {
            let sql = distinct_column_sql(DbBackend::MySql, "solid_queue_jobs", "queue_name");
            assert_eq!(
                sql,
                "SELECT DISTINCT `queue_name` FROM `solid_queue_jobs` ORDER BY `queue_name` ASC"
            );
        }

        #[test]
        fn postgres_emulates_loose_index_scan() {
            let sql = distinct_column_sql(DbBackend::Postgres, "solid_queue_jobs", "class_name");
            assert!(sql.starts_with("WITH RECURSIVE t AS ("));
            assert!(sql.contains(r#"WHERE "class_name" > t."class_name""#));
            assert!(sql.trim_end().ends_with(
                r#"SELECT "class_name" FROM t WHERE "class_name" IS NOT NULL ORDER BY "class_name" ASC"#
            ));
        }

        fn row_with_arguments(bytes: usize) -> BulkJobRow {
            BulkJobRow {
                queue_name: "default".into(),
                class_name: "Job".into(),
                arguments: Some("x".repeat(bytes)),
                priority: 0,
                active_job_id: "aj".into(),
                scheduled_at: None,
                concurrency_key: None,
                batch_id: None,
            }
        }

        fn chunk_lengths(rows: &[BulkJobRow], max_rows: usize, max_bytes: usize) -> Vec<usize> {
            chunks_within(rows, max_rows, max_bytes)
                .map(<[BulkJobRow]>::len)
                .collect()
        }

        #[test]
        fn chunks_stop_at_the_row_limit_without_a_byte_budget() {
            let rows: Vec<_> = (0..7).map(|_| row_with_arguments(10)).collect();
            assert_eq!(chunk_lengths(&rows, 3, usize::MAX), [3, 3, 1]);
        }

        #[test]
        fn chunks_stop_before_the_row_that_crosses_the_byte_budget() {
            let rows: Vec<_> = (0..5).map(|_| row_with_arguments(40)).collect();
            let budget = 2 * row_bytes(&rows[0]) + 1;
            assert_eq!(chunk_lengths(&rows, 100, budget), [2, 2, 1]);
        }

        #[test]
        fn a_row_over_the_byte_budget_goes_alone() {
            let rows = vec![
                row_with_arguments(10),
                row_with_arguments(500),
                row_with_arguments(10),
            ];
            let budget = row_bytes(&rows[0]) + 100;
            assert_eq!(chunk_lengths(&rows, 100, budget), [1, 1, 1]);
        }

        #[test]
        fn the_byte_budget_counts_every_string_column() {
            let mut row = row_with_arguments(0);
            let bare = row_bytes(&row);
            row.queue_name = "q".repeat(100);
            row.class_name = "c".repeat(100);
            row.active_job_id = "a".repeat(100);
            row.concurrency_key = Some("k".repeat(100));
            row.arguments = Some("x".repeat(100));
            let stored = "default".len() + "Job".len() + "aj".len();
            assert_eq!(row_bytes(&row), bare - stored + 500);
        }

        #[test]
        fn no_rows_make_no_chunks() {
            assert!(chunk_lengths(&[], 10, 10).is_empty());
        }
    }
}

// =============================================================================
// Ready executions table queries
// =============================================================================

pub mod ready_executions {
    use super::*;

    /// PostgreSQL only: claim up to `limit` ready executions in one
    /// autocommitted statement — lock them (`FOR UPDATE SKIP LOCKED`), delete
    /// them from ready and insert their claims — and return the claims in
    /// `(priority, job_id)` order.
    ///
    /// The same rows, locks and order as the transactional claim's
    /// `find_many_for_update` + `insert_all_returning` + `delete_by_ids` for
    /// one poll over all queues (`queue_name = None`) or one queue, without
    /// the BEGIN/COMMIT and per-step round trips. Paused queues keep their
    /// own path: when any pause applies, this claims nothing, so the caller
    /// falls back to the per-queue polls rather than filtering here.
    ///
    /// Returns the claims and whether an all-queue poll was held back by a
    /// pause. Only then can the per-queue polls find something this did not:
    /// an empty result otherwise means nothing is ready, and a one-queue poll
    /// has already applied that queue's pause. The flag comes back as an
    /// extra row from the same statement, so an idle poll stays one round
    /// trip.
    pub async fn claim_postgres<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: Option<&str>,
        process_id: Option<i64>,
        limit: u64,
        now: chrono::NaiveDateTime,
    ) -> Result<(Vec<crate::entities::quebec_claimed_executions::Model>, bool), DbErr>
    where
        C: ConnectionTrait,
    {
        use sea_orm::FromQueryResult;

        let ready = &table_config.ready_executions;
        let claimed = &table_config.claimed_executions;
        let pauses = &table_config.pauses;

        let mut values: Vec<Value> = vec![
            i64::try_from(limit).unwrap_or(i64::MAX).into(),
            process_id.into(),
            now.into(),
        ];
        let (filter, pause_marker) = match queue_name {
            Some(queue) => {
                values.push(queue.into());
                (
                    format!(
                        "queue_name = $4 AND NOT EXISTS (SELECT 1 FROM {pauses} WHERE queue_name = $4)"
                    ),
                    String::new(),
                )
            }
            None => (
                format!("NOT EXISTS (SELECT 1 FROM {pauses})"),
                format!(
                    " UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, true \
                     WHERE EXISTS (SELECT 1 FROM {pauses})"
                ),
            ),
        };
        let sql = format!(
            "WITH picked AS ( \
               SELECT id, job_id, priority FROM {ready} WHERE {filter} \
               ORDER BY priority ASC, job_id ASC LIMIT $1 FOR UPDATE SKIP LOCKED \
             ), taken AS ( \
               DELETE FROM {ready} r WHERE r.id = ANY (ARRAY(SELECT id FROM picked)) \
               RETURNING r.job_id, r.priority \
             ), claims AS ( \
               INSERT INTO {claimed} (job_id, process_id, created_at) \
               SELECT job_id, $2, $3 FROM taken \
               RETURNING id, job_id, process_id, created_at \
             ) \
             SELECT c.id, c.job_id, c.process_id, c.created_at, t.priority, \
                    false AS pause_marker \
             FROM claims c JOIN taken t ON t.job_id = c.job_id\
             {pause_marker} \
             ORDER BY pause_marker, priority ASC, job_id ASC"
        );
        let rows = db
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                values,
            ))
            .await?;
        let mut paused = false;
        let mut claims = Vec::with_capacity(rows.len());
        for row in rows {
            if row.try_get::<bool>("", "pause_marker")? {
                paused = true;
            } else {
                claims.push(
                    crate::entities::quebec_claimed_executions::Model::from_query_result(&row, "")?,
                );
            }
        }
        Ok((claims, paused))
    }
    use crate::entities::quebec_ready_executions;

    /// Insert a ready execution record
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        queue_name: &str,
        priority: i32,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let now = chrono::Utc::now().naive_utc();

        let mut query = Query::insert()
            .into_table(table)
            .columns([
                col("job_id"),
                col("queue_name"),
                col("priority"),
                col("created_at"),
            ])
            .values_panic([
                job_id.into(),
                queue_name.into(),
                priority.into(),
                now.into(),
            ])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Bulk insert ready execution records.
    /// data: &[(job_id, queue_name, priority)]
    /// SQLite: auto-chunks at 249 rows (4 cols * 249 = 996).
    pub async fn insert_all<C>(
        db: &C,
        table_config: &TableConfig,
        data: &[(i64, &str, i32)],
    ) -> Result<(), DbErr>
    where
        C: ConnectionTrait,
    {
        if data.is_empty() {
            return Ok(());
        }

        let now = chrono::Utc::now().naive_utc();
        let rows: Vec<_> = data
            .iter()
            .map(|&(job_id, queue_name, priority)| (job_id, queue_name, priority, now))
            .collect();
        insert_all_with_created_at(db, table_config, &rows).await
    }

    /// Bulk insert while preserving the time each job became ready.
    /// Concurrency decisions may take substantial time before the final INSERT.
    pub async fn insert_all_with_created_at<C>(
        db: &C,
        table_config: &TableConfig,
        data: &[(i64, &str, i32, chrono::NaiveDateTime)],
    ) -> Result<(), DbErr>
    where
        C: ConnectionTrait,
    {
        if data.is_empty() {
            return Ok(());
        }

        let backend = db.get_database_backend();
        let cols_per_row: usize = 4;
        let max_params = match backend {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };
        let chunk_size = max_params / cols_per_row;
        for chunk in data.chunks(chunk_size) {
            let table = Alias::new(&table_config.ready_executions);
            let mut query = Query::insert()
                .into_table(table)
                .columns([
                    col("job_id"),
                    col("queue_name"),
                    col("priority"),
                    col("created_at"),
                ])
                .to_owned();

            for &(job_id, queue_name, priority, created_at) in chunk {
                query.values_panic([
                    job_id.into(),
                    queue_name.into(),
                    priority.into(),
                    created_at.into(),
                ]);
            }

            let (sql, values) = build_insert_sql(backend, &query);
            let stmt = Statement::from_sql_and_values(backend, &sql, values);
            db.execute_raw(stmt).await?;
        }

        Ok(())
    }

    /// Find ready executions for a queue, ordered by priority
    pub async fn find_by_queue<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        limit: u64,
    ) -> Result<Vec<quebec_ready_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .order_by(col("priority"), Order::Asc)
            .order_by(col("job_id"), Order::Asc)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Delete a ready execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete a ready execution by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Batch delete ready executions by IDs
    pub async fn delete_by_ids<C>(
        db: &C,
        table_config: &TableConfig,
        ids: &[i64],
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        if ids.is_empty() {
            return Ok(0);
        }

        let chunk_size = match db.get_database_backend() {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };

        let mut total = 0u64;
        for chunk in ids.chunks(chunk_size) {
            let table = Alias::new(&table_config.ready_executions);
            let query = Query::delete()
                .from_table(table)
                .and_where(Expr::col(col("id")).is_in(chunk.iter().copied()))
                .to_owned();
            total += execute_delete(db, query).await?;
        }
        Ok(total)
    }

    /// Find one ready execution with FOR UPDATE SKIP LOCKED (for job claiming)
    /// Returns None if no execution found or all are locked
    pub async fn find_one_for_update<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: Option<&str>,
        use_skip_locked: bool,
    ) -> Result<Option<quebec_ready_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.ready_executions;
        let backend = db.get_database_backend();
        let mut params: Vec<sea_orm::Value> = Vec::new();

        // Helper to generate placeholder based on backend
        let placeholder = |idx: usize| -> String {
            match Dialect::from(backend) {
                Dialect::Postgres => format!("${idx}"),
                Dialect::MySql | Dialect::Sqlite => "?".to_string(),
            }
        };

        // Helper for column quoting
        let (q, tq) = match Dialect::from(backend) {
            Dialect::Postgres | Dialect::Sqlite => ('"', '"'),
            Dialect::MySql => ('`', '`'),
        };

        // Build WHERE clause parts
        let mut conditions = Vec::new();

        if let Some(qn) = queue_name {
            params.push(qn.into());
            conditions.push(format!(
                "{}queue_name{} = {}",
                q,
                q,
                placeholder(params.len())
            ));
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };

        let lock_clause = lock_clause(backend, use_skip_locked);

        let sql = format!(
            r#"SELECT * FROM {tq}{table_name}{tq} {where_clause} ORDER BY {q}priority{q} ASC, {q}job_id{q} ASC LIMIT 1 {lock_clause}"#
        );

        let stmt = Statement::from_sql_and_values(backend, sql, params);
        quebec_ready_executions::Model::find_by_statement(stmt)
            .one(db)
            .await
    }

    /// Find multiple ready executions with FOR UPDATE SKIP LOCKED (for batch job claiming)
    /// Returns empty Vec if no executions found or all are locked
    pub async fn find_many_for_update<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: Option<&str>,
        use_skip_locked: bool,
        limit: u64,
    ) -> Result<Vec<quebec_ready_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.ready_executions;
        let backend = db.get_database_backend();
        let mut params: Vec<sea_orm::Value> = Vec::new();

        // Helper to generate placeholder based on backend
        let placeholder = |idx: usize| -> String {
            match Dialect::from(backend) {
                Dialect::Postgres => format!("${idx}"),
                Dialect::MySql | Dialect::Sqlite => "?".to_string(),
            }
        };

        // Helper for column quoting
        let (q, tq) = match Dialect::from(backend) {
            Dialect::Postgres | Dialect::Sqlite => ('"', '"'),
            Dialect::MySql => ('`', '`'),
        };

        // Build WHERE clause parts
        let mut conditions = Vec::new();

        if let Some(qn) = queue_name {
            params.push(qn.into());
            conditions.push(format!(
                "{}queue_name{} = {}",
                q,
                q,
                placeholder(params.len())
            ));
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };

        let lock_clause = lock_clause(backend, use_skip_locked);

        // Add limit parameter
        params.push(i64::try_from(limit).unwrap_or(i64::MAX).into());
        let limit_placeholder = placeholder(params.len());

        let sql = if backend == DbBackend::MySql {
            // MySQL can choose a full table scan for this small LIMIT after
            // refreshing table statistics, even though the ordering index
            // exists. The optimizer hint is ignored if an older schema lacks
            // the index, so it cannot make claiming unavailable.
            let raw_index_name = if queue_name.is_some() {
                format!("idx_{table_name}_queue_priority_job")
            } else {
                format!("idx_{table_name}_priority_job")
            };
            let index_name = quote_identifier(backend, &index_name(backend, &raw_index_name));
            format!(
                r#"SELECT /*+ INDEX(r {index_name}) */ * FROM {tq}{table_name}{tq} AS r {where_clause} ORDER BY {q}priority{q} ASC, {q}job_id{q} ASC LIMIT {limit_placeholder} {lock_clause}"#
            )
        } else {
            format!(
                r#"SELECT * FROM {tq}{table_name}{tq} {where_clause} ORDER BY {q}priority{q} ASC, {q}job_id{q} ASC LIMIT {limit_placeholder} {lock_clause}"#
            )
        };

        let stmt = Statement::from_sql_and_values(backend, sql, params);
        quebec_ready_executions::Model::find_by_statement(stmt)
            .all(db)
            .await
    }

    /// Find ready executions restricted to a set of queues, ordered globally by
    /// `(priority, job_id)`, with FOR UPDATE SKIP LOCKED.
    ///
    /// The third poll shape, used only by `experimental_global_priority`.
    /// Solid Queue sticks to two — unfiltered, or a single `queue_name = ?` —
    /// so that a covering index is always usable. This one keeps one global
    /// ORDER BY while still excluding queues, at the cost of a plan that
    /// depends on data distribution: PostgreSQL either walks
    /// `(queue_name, priority, job_id)` per listed queue and sorts the union
    /// (cheap when the live queues are shallow), or walks
    /// `(priority, job_id)` and filters (cheap when the excluded queues are
    /// shallow). Callers should measure on their own distribution.
    ///
    /// `queues` must be non-empty; an empty list would produce `IN ()`, which
    /// is a syntax error on MySQL. Emitted as an expanded `IN (?, ?, ...)`
    /// rather than PostgreSQL's `= ANY($1)` — the planner lowers both to the
    /// same ScalarArrayOpExpr, and the expanded form works on all three
    /// backends.
    pub async fn find_many_in_queues_for_update<C>(
        db: &C,
        table_config: &TableConfig,
        queues: &[&str],
        use_skip_locked: bool,
        limit: u64,
    ) -> Result<Vec<quebec_ready_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        if queues.is_empty() {
            return Ok(Vec::new());
        }

        let table_name = &table_config.ready_executions;
        let backend = db.get_database_backend();
        let mut params: Vec<sea_orm::Value> = Vec::new();

        let placeholder = |idx: usize| -> String {
            match Dialect::from(backend) {
                Dialect::Postgres => format!("${idx}"),
                Dialect::MySql | Dialect::Sqlite => "?".to_string(),
            }
        };

        let (q, tq) = match Dialect::from(backend) {
            Dialect::Postgres | Dialect::Sqlite => ('"', '"'),
            Dialect::MySql => ('`', '`'),
        };

        let placeholders: Vec<String> = queues
            .iter()
            .map(|queue_name| {
                params.push((*queue_name).into());
                placeholder(params.len())
            })
            .collect();

        let lock_clause = lock_clause(backend, use_skip_locked);

        params.push(i64::try_from(limit).unwrap_or(i64::MAX).into());
        let limit_placeholder = placeholder(params.len());
        let queue_list = placeholders.join(", ");

        let sql = format!(
            r#"SELECT * FROM {tq}{table_name}{tq} WHERE {q}queue_name{q} IN ({queue_list}) ORDER BY {q}priority{q} ASC, {q}job_id{q} ASC LIMIT {limit_placeholder} {lock_clause}"#
        );

        let stmt = Statement::from_sql_and_values(backend, sql, params);
        quebec_ready_executions::Model::find_by_statement(stmt)
            .all(db)
            .await
    }

    /// Find distinct queue names matching a pattern (for wildcard expansion)
    pub async fn find_matching_queue_names<C>(
        db: &C,
        table_config: &TableConfig,
        pattern: &str,
    ) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.ready_executions;
        // Escape LIKE metacharacters so the pattern is a literal prefix match:
        // `_` matches any single character in SQL LIKE, so `order_*` would
        // otherwise also match `orders`. Solid Queue semantics are a plain
        // string prefix (`starts_with?`). `!` is the escape character, as in
        // Solid Queue: MySQL reads the backslash literal `'\\'` as one
        // character only without NO_BACKSLASH_ESCAPES, and as two with it.
        let escaped_prefix = pattern
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_");
        let like_pattern = format!("{escaped_prefix}%");

        let sql = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => format!(
                r#"SELECT DISTINCT "queue_name" FROM "{table_name}" WHERE "queue_name" LIKE $1 ESCAPE '!' ORDER BY "queue_name" ASC"#
            ),
            Dialect::MySql => format!(
                r#"SELECT DISTINCT `queue_name` FROM `{table_name}` WHERE `queue_name` LIKE ? ESCAPE '!' ORDER BY `queue_name` ASC"#
            ),
            Dialect::Sqlite => format!(
                r#"SELECT DISTINCT "queue_name" FROM "{table_name}" WHERE "queue_name" LIKE ? ESCAPE '!' ORDER BY "queue_name" ASC"#
            ),
        };

        let stmt =
            Statement::from_sql_and_values(db.get_database_backend(), sql, [like_pattern.into()]);
        let rows = db.query_all_raw(stmt).await?;

        rows.into_iter()
            .map(|row| row.try_get("", "queue_name"))
            .collect()
    }

    /// Find every distinct queue name that currently has a ready execution.
    ///
    /// Mirrors Solid Queue's `QueueSelector#all_queues`: used to expand `*`
    /// into per-queue polls when some queues have to be skipped, so the
    /// skipped rows never enter the index scan at all.
    pub async fn find_all_queue_names<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        distinct_indexed_column(db, &table_config.ready_executions, "queue_name").await
    }

    pub async fn count_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .to_owned();

        execute_count(db, query).await
    }

    /// Count ready executions grouped by queue name. Returns a map of
    /// queue_name -> count for every queue that currently has at least one
    /// ready execution. Queues with zero ready jobs are not present in the
    /// result — callers that need a complete enumeration must merge against
    /// their own list of known queue names.
    pub async fn count_by_queue<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<std::collections::HashMap<String, i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .column(col("queue_name"))
            .expr_as(Expr::col(col("queue_name")).count(), Alias::new("count"))
            .from(table)
            .group_by_col(col("queue_name"))
            .to_owned();

        let (sql, values) = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => query.build(PostgresQueryBuilder),
            Dialect::Sqlite => query.build(SqliteQueryBuilder),
            Dialect::MySql => query.build(MysqlQueryBuilder),
        };

        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        let rows = db.query_all_raw(stmt).await?;

        let mut out = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let name: String = row.try_get("", "queue_name").unwrap_or_default();
            let count: i64 = row.try_get("", "count").unwrap_or_default();
            out.insert(name, count);
        }
        Ok(out)
    }

    /// Count ready executions for a single queue
    pub async fn count_by_queue_name<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .to_owned();

        execute_count(db, query).await
    }

    /// Find ready executions for a queue with pagination, ordered by priority then id
    /// (matching the order workers will pull jobs in).
    pub async fn find_by_queue_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        offset: u64,
        limit: u64,
    ) -> Result<Vec<quebec_ready_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .order_by(col("priority"), Order::Asc)
            .order_by(col("job_id"), Order::Asc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Get the oldest ready execution's created_at for pending latency calculation
    pub async fn oldest_created_at<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Option<chrono::NaiveDateTime>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.ready_executions);
        let query = Query::select()
            .expr(Expr::col(col("created_at")).min())
            .from(table)
            .to_owned();

        let (sql, values) = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => query.build(PostgresQueryBuilder),
            Dialect::Sqlite => query.build(SqliteQueryBuilder),
            Dialect::MySql => query.build(MysqlQueryBuilder),
        };
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        let row = db.query_one_raw(stmt).await?;
        Ok(row
            .and_then(|r| {
                r.try_get("", "MIN(\"created_at\")")
                    .ok()
                    .or_else(|| r.try_get_by_index(0).ok())
            })
            .flatten())
    }

    #[cfg(test)]
    mod index_hint_tests {
        use super::*;
        use sea_orm::MockDatabase;
        use std::collections::BTreeMap;

        #[tokio::test]
        async fn mysql_claim_uses_the_matching_order_index_hint() {
            let db = MockDatabase::new(DbBackend::MySql)
                .append_query_results([
                    Vec::<BTreeMap<String, Value>>::new(),
                    Vec::<BTreeMap<String, Value>>::new(),
                ])
                .into_connection();
            let tables = TableConfig::with_prefix("perf");
            assert!(find_many_for_update(&db, &tables, None, true, 4)
                .await
                .unwrap()
                .is_empty());
            assert!(find_many_for_update(&db, &tables, Some("fast"), true, 4)
                .await
                .unwrap()
                .is_empty());
            let log = db.into_transaction_log();
            assert_eq!(log.len(), 2);
            let all = &log[0].statements()[0].sql;
            let exact = &log[1].statements()[0].sql;
            assert!(all.contains("INDEX(r `idx_perf_ready_executions_priority_job`)"));
            assert!(exact.contains("INDEX(r `idx_perf_ready_executions_queue_priority_job`)"));
            assert!(all.contains("FOR UPDATE SKIP LOCKED"));
            assert!(exact.contains("WHERE `queue_name` = ?"));
        }
    }
}

// =============================================================================
// Claimed executions table queries
// =============================================================================

pub mod claimed_executions {
    use super::*;
    use crate::entities::quebec_claimed_executions;

    /// PostgreSQL only: finish a successful job in one autocommitted
    /// statement, deleting its claim and setting `finished_at` together.
    ///
    /// Equivalent to Solid Queue's `transaction { job.finished!; destroy! }`
    /// on the claim, without BEGIN/COMMIT round trips. The claim's delete is
    /// the ownership gate: if the row is already gone, the job's row is left
    /// alone and this returns `false`, like a delete of 0 rows rolling back
    /// the transactional path.
    pub async fn finish_job_postgres<C>(
        db: &C,
        table_config: &TableConfig,
        claimed_id: i64,
    ) -> Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let now = chrono::Utc::now().naive_utc();
        let sql = format!(
            "WITH claim AS (DELETE FROM {claimed} WHERE id = $1 RETURNING job_id) \
             UPDATE {jobs} SET finished_at = $2, updated_at = $2 \
             WHERE id = (SELECT job_id FROM claim) RETURNING id",
            claimed = table_config.claimed_executions,
            jobs = table_config.jobs,
        );
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                sql,
                vec![claimed_id.into(), now.into()],
            ))
            .await?;
        Ok(row.is_some())
    }

    /// Insert a claimed execution record
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        process_id: Option<i64>,
        created_at: chrono::NaiveDateTime,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);

        let mut query = Query::insert()
            .into_table(table)
            .columns([col("job_id"), col("process_id"), col("created_at")])
            .values_panic([job_id.into(), process_id.into(), created_at.into()])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Batch insert claimed execution records and return inserted models.
    /// PostgreSQL/SQLite: uses RETURNING *.
    /// MySQL: fallback to INSERT then SELECT.
    /// SQLite: auto-chunks at 333 rows (3 cols * 333 = 999).
    pub async fn insert_all_returning<C>(
        db: &C,
        table_config: &TableConfig,
        data: &[(i64, Option<i64>, chrono::NaiveDateTime)],
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        if data.is_empty() {
            return Ok(vec![]);
        }

        let backend = db.get_database_backend();
        let cols_per_row: usize = 3;
        let max_params = match backend {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };
        let chunk_size = max_params / cols_per_row;

        let mut all_models: Vec<quebec_claimed_executions::Model> = Vec::with_capacity(data.len());

        for chunk in data.chunks(chunk_size) {
            let table = Alias::new(&table_config.claimed_executions);
            let mut query = Query::insert()
                .into_table(table)
                .columns([col("job_id"), col("process_id"), col("created_at")])
                .to_owned();

            for &(job_id, process_id, created_at) in chunk {
                query.values_panic([job_id.into(), process_id.into(), created_at.into()]);
            }

            match Dialect::from(backend) {
                Dialect::Postgres | Dialect::Sqlite => {
                    query.returning(Returning::new().all());
                    let (sql, values) = build_insert_sql(backend, &query);
                    let stmt = Statement::from_sql_and_values(backend, &sql, values);
                    let models: Vec<quebec_claimed_executions::Model> =
                        quebec_claimed_executions::Model::find_by_statement(stmt)
                            .all(db)
                            .await?;
                    all_models.extend(models);
                }
                Dialect::MySql => {
                    let (sql, values) = build_insert_sql(backend, &query);
                    let stmt = Statement::from_sql_and_values(backend, &sql, values);
                    db.execute_raw(stmt).await?;
                    // Fallback: fetch by job_ids
                    let job_ids: Vec<i64> = chunk.iter().map(|&(jid, _, _)| jid).collect();
                    let fetched = find_by_job_ids(db, table_config, &job_ids).await?;
                    all_models.extend(fetched);
                }
            }
        }

        Ok(all_models)
    }

    /// Batch fetch claimed executions by job_ids
    pub async fn find_by_job_ids<C>(
        db: &C,
        table_config: &TableConfig,
        job_ids: &[i64],
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        if job_ids.is_empty() {
            return Ok(vec![]);
        }

        let chunk_size = match db.get_database_backend() {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };

        let mut results = Vec::with_capacity(job_ids.len());
        for chunk in job_ids.chunks(chunk_size) {
            let table = Alias::new(&table_config.claimed_executions);
            let query = Query::select()
                .column(Asterisk)
                .from(table)
                .and_where(Expr::col(col("job_id")).is_in(chunk.iter().copied()))
                .order_by(col("job_id"), Order::Asc)
                .to_owned();
            results.extend(execute_select::<quebec_claimed_executions::Model, _>(db, query).await?);
        }
        Ok(results)
    }

    /// Find a claimed execution by job_id
    pub async fn find_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<Option<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Delete a claimed execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete a claimed execution by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Count claimed executions, optionally filtered by class_name/queue_name
    pub async fn count_all<C>(
        db: &C,
        table_config: &TableConfig,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let ce_table = Alias::new(&table_config.claimed_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let need_join = class_name.is_some() || queue_name.is_some();

        let mut query = Query::select();
        query.expr(Expr::col(Asterisk).count());
        query.from(ce_table.clone());

        if need_join {
            query.inner_join(
                jobs_table.clone(),
                Expr::col((ce_table, col("job_id"))).equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                query.and_where(Expr::col((jobs_table.clone(), col("class_name"))).eq(cn));
            }
            if let Some(qn) = queue_name {
                query.and_where(Expr::col((jobs_table, col("queue_name"))).eq(qn));
            }
        }

        let query = query.to_owned();
        execute_count(db, query).await
    }

    /// Find all claimed executions
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select().column(Asterisk).from(table).to_owned();

        execute_select(db, query).await
    }

    /// Find claimed executions with pagination and optional filtering by class_name/queue_name
    pub async fn find_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        offset: u64,
        limit: u64,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let ce_table = Alias::new(&table_config.claimed_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let need_join = class_name.is_some() || queue_name.is_some();

        let mut query = Query::select();
        query.columns([
            (ce_table.clone(), col("id")),
            (ce_table.clone(), col("job_id")),
            (ce_table.clone(), col("process_id")),
            (ce_table.clone(), col("created_at")),
        ]);
        query.from(ce_table.clone());

        if need_join {
            query.inner_join(
                jobs_table.clone(),
                Expr::col((ce_table.clone(), col("job_id")))
                    .equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                query.and_where(Expr::col((jobs_table.clone(), col("class_name"))).eq(cn));
            }
            if let Some(qn) = queue_name {
                query.and_where(Expr::col((jobs_table, col("queue_name"))).eq(qn));
            }
        }

        let query = query
            .order_by((ce_table, col("created_at")), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find a claimed execution by ID
    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Delete all claimed executions
    pub async fn delete_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::delete().from_table(table).to_owned();

        execute_delete(db, query).await
    }

    /// Find claimed executions by process_id
    pub async fn find_by_process_id<C>(
        db: &C,
        table_config: &TableConfig,
        process_id: i64,
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("process_id")).eq(process_id))
            .to_owned();

        execute_select(db, query).await
    }

    /// The claims that claim calls of `process_id` wrote with these
    /// `created_at` stamps (see `AppContext::next_claim_stamp`).
    pub async fn find_by_process_and_stamp<C>(
        db: &C,
        table_config: &TableConfig,
        process_id: i64,
        stamps: &[chrono::NaiveDateTime],
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("process_id")).eq(process_id))
            .and_where(Expr::col(col("created_at")).is_in(stamps.iter().copied()))
            .to_owned();

        execute_select(db, query).await
    }

    /// Count claimed executions by process_id
    pub async fn count_by_process_id<C>(
        db: &C,
        table_config: &TableConfig,
        process_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("process_id")).eq(process_id))
            .to_owned();

        execute_count(db, query).await
    }

    /// Find orphaned claimed executions (process_id is NULL or process doesn't exist)
    /// This uses a LEFT JOIN to find executions where the process record is missing
    pub async fn find_orphaned<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_claimed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let claimed_table = Alias::new(&table_config.claimed_executions);
        let processes_table = Alias::new(&table_config.processes);

        // Find claimed executions where:
        // 1. process_id IS NULL, OR
        // 2. process_id references a non-existent process (via LEFT JOIN)
        let query = Query::select()
            .columns([
                (claimed_table.clone(), col("id")),
                (claimed_table.clone(), col("job_id")),
                (claimed_table.clone(), col("process_id")),
                (claimed_table.clone(), col("created_at")),
            ])
            .from(claimed_table.clone())
            .left_join(
                processes_table.clone(),
                Expr::col((claimed_table.clone(), col("process_id")))
                    .equals((processes_table.clone(), col("id"))),
            )
            .cond_where(
                Cond::any()
                    .add(Expr::col((claimed_table.clone(), col("process_id"))).is_null())
                    .add(Expr::col((processes_table, col("id"))).is_null()),
            )
            .to_owned();

        execute_select(db, query).await
    }

    /// Delete claimed executions by process_id and return deleted count
    pub async fn delete_by_process_id<C>(
        db: &C,
        table_config: &TableConfig,
        process_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("process_id")).eq(process_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Get the oldest claimed execution's created_at for processing latency calculation
    pub async fn oldest_created_at<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Option<chrono::NaiveDateTime>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.claimed_executions);
        let query = Query::select()
            .expr(Expr::col(col("created_at")).min())
            .from(table)
            .to_owned();

        let (sql, values) = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => query.build(PostgresQueryBuilder),
            Dialect::Sqlite => query.build(SqliteQueryBuilder),
            Dialect::MySql => query.build(MysqlQueryBuilder),
        };
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        let row = db.query_one_raw(stmt).await?;
        Ok(row
            .and_then(|r| {
                r.try_get("", "MIN(\"created_at\")")
                    .ok()
                    .or_else(|| r.try_get_by_index(0).ok())
            })
            .flatten())
    }
}

// =============================================================================
// Blocked executions table queries
// =============================================================================

pub mod blocked_executions {
    use super::*;
    use crate::entities::quebec_blocked_executions;

    /// Insert a blocked execution record
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        queue_name: &str,
        priority: i32,
        concurrency_key: &str,
        expires_at: chrono::NaiveDateTime,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let now = chrono::Utc::now().naive_utc();

        let mut query = Query::insert()
            .into_table(table)
            .columns([
                col("job_id"),
                col("queue_name"),
                col("priority"),
                col("concurrency_key"),
                col("expires_at"),
                col("created_at"),
            ])
            .values_panic([
                job_id.into(),
                queue_name.into(),
                priority.into(),
                concurrency_key.into(),
                expires_at.into(),
                now.into(),
            ])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Bulk insert blocked execution records. SQLite uses at most 166 rows
    /// per statement (six values each, below its 999-variable limit).
    pub async fn insert_all<C>(
        db: &C,
        table_config: &TableConfig,
        data: &[(i64, &str, i32, &str, chrono::NaiveDateTime)],
    ) -> Result<(), DbErr>
    where
        C: ConnectionTrait,
    {
        if data.is_empty() {
            return Ok(());
        }

        let backend = db.get_database_backend();
        let max_params = if backend == DbBackend::Sqlite {
            999
        } else {
            65535
        };
        let chunk_size = max_params / 6;
        let now = chrono::Utc::now().naive_utc();
        for chunk in data.chunks(chunk_size) {
            let table = Alias::new(&table_config.blocked_executions);
            let mut query = Query::insert()
                .into_table(table)
                .columns([
                    col("job_id"),
                    col("queue_name"),
                    col("priority"),
                    col("concurrency_key"),
                    col("expires_at"),
                    col("created_at"),
                ])
                .to_owned();
            for &(job_id, queue_name, priority, concurrency_key, expires_at) in chunk {
                query.values_panic([
                    job_id.into(),
                    queue_name.into(),
                    priority.into(),
                    concurrency_key.into(),
                    expires_at.into(),
                    now.into(),
                ]);
            }
            let (sql, values) = build_insert_sql(backend, &query);
            db.execute_raw(Statement::from_sql_and_values(backend, sql, values))
                .await?;
        }
        Ok(())
    }

    /// Find blocked executions by concurrency key
    pub async fn find_by_concurrency_key<C>(
        db: &C,
        table_config: &TableConfig,
        concurrency_key: &str,
        limit: u64,
    ) -> Result<Vec<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("concurrency_key")).eq(concurrency_key))
            .order_by(col("priority"), Order::Asc)
            .order_by(col("job_id"), Order::Asc)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find a blocked execution by job_id (unique column).
    pub async fn find_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<Option<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Find all blocked executions matching the optional class_name /
    /// queue_name filters (combined with AND).
    pub async fn find_all_filtered<C>(
        db: &C,
        table_config: &TableConfig,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<Vec<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let mut select = Query::select();
        select.column((table.clone(), Asterisk));
        select.from(table.clone());
        if class_name.is_some() {
            select.inner_join(
                jobs_table.clone(),
                Expr::col((table.clone(), col("job_id"))).equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                select.and_where(Expr::col((jobs_table, col("class_name"))).eq(cn));
            }
        }
        if let Some(qn) = queue_name {
            select.and_where(Expr::col((table, col("queue_name"))).eq(qn));
        }

        execute_select(db, select).await
    }

    /// Delete a blocked execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete a blocked execution by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Lock the next blocked execution for `concurrency_key`, in blocked
    /// order, with FOR UPDATE SKIP LOCKED, or plain FOR UPDATE when
    /// `use_skip_locked` is off (Solid Queue's `non_blocking_lock`).
    pub async fn find_one_by_key_for_update<C>(
        db: &C,
        table_config: &TableConfig,
        concurrency_key: &str,
        use_skip_locked: bool,
    ) -> Result<Option<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.blocked_executions;
        let lock = lock_clause(db.get_database_backend(), use_skip_locked);
        let sql = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => format!(
                r#"SELECT * FROM "{table_name}" WHERE "concurrency_key" = $1 ORDER BY "priority" ASC, "job_id" ASC LIMIT 1 {lock}"#
            ),
            Dialect::MySql => {
                // Pin the release index, like Solid Queue's
                // `use_index(:index_solid_queue_blocked_executions_for_release)`.
                // Without it MySQL may pick another plan, under which
                // concurrent SKIP LOCKED releases of one key found no row
                // although unlocked blocked rows remained.
                let index = quote_identifier(
                    DbBackend::MySql,
                    &index_name(
                        DbBackend::MySql,
                        &format!("idx_{table_name}_key_priority_job"),
                    ),
                );
                format!(
                    r#"SELECT /*+ INDEX(b {index}) */ * FROM `{table_name}` AS b WHERE `concurrency_key` = ? ORDER BY `priority` ASC, `job_id` ASC LIMIT 1 {lock}"#
                )
            }
            Dialect::Sqlite => format!(
                r#"SELECT * FROM "{table_name}" WHERE "concurrency_key" = ? ORDER BY "priority" ASC, "job_id" ASC LIMIT 1"#
            ),
        };
        let stmt = Statement::from_sql_and_values(
            db.get_database_backend(),
            sql,
            [concurrency_key.into()],
        );
        quebec_blocked_executions::Model::find_by_statement(stmt)
            .one(db)
            .await
    }

    /// Lock one blocked execution, looked up by `id` or `job_id`, for the
    /// rest of the transaction.
    ///
    /// Plain `FOR UPDATE` (no SKIP LOCKED): an explicit unblock of a specific
    /// row should wait for a concurrent release of that same row and then
    /// observe that it is gone, rather than silently skip it. SQLite has no
    /// row locks; its write transaction serializes this instead.
    pub async fn lock_by<C>(
        db: &C,
        table_config: &TableConfig,
        column: BlockedLookup,
        value: i64,
    ) -> Result<Option<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = quote_identifier(backend, &table_config.blocked_executions);
        let column = quote_identifier(backend, column.as_str());
        let sql = match Dialect::from(backend) {
            Dialect::Postgres => format!("SELECT * FROM {table} WHERE {column} = $1 FOR UPDATE"),
            Dialect::MySql => format!("SELECT * FROM {table} WHERE {column} = ? FOR UPDATE"),
            Dialect::Sqlite => format!("SELECT * FROM {table} WHERE {column} = ?"),
        };
        let stmt = Statement::from_sql_and_values(backend, sql, [value.into()]);
        quebec_blocked_executions::Model::find_by_statement(stmt)
            .one(db)
            .await
    }

    /// Which unique column [`lock_by`] matches on.
    #[derive(Debug, Clone, Copy)]
    pub enum BlockedLookup {
        Id,
        JobId,
    }

    impl BlockedLookup {
        fn as_str(self) -> &'static str {
            match self {
                Self::Id => "id",
                Self::JobId => "job_id",
            }
        }
    }

    /// Count all blocked executions
    pub async fn count_all<C>(
        db: &C,
        table_config: &TableConfig,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let jobs = Alias::new(&table_config.jobs);
        let mut query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table.clone())
            .to_owned();

        if let Some(cn) = class_name {
            query.inner_join(
                jobs,
                Expr::col((table.clone(), col("job_id")))
                    .equals((Alias::new(&table_config.jobs), col("id"))),
            );
            query.and_where(Expr::col((Alias::new(&table_config.jobs), col("class_name"))).eq(cn));
        }
        if let Some(qn) = queue_name {
            query.and_where(Expr::col((table, col("queue_name"))).eq(qn));
        }

        execute_count(db, query).await
    }

    /// Find all blocked executions
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::select().column(Asterisk).from(table).to_owned();

        execute_select(db, query).await
    }

    /// Find blocked executions with pagination
    pub async fn find_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        offset: u64,
        limit: u64,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<Vec<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let jobs = Alias::new(&table_config.jobs);
        let mut query = Query::select()
            .column((table.clone(), Asterisk))
            .from(table.clone())
            .order_by((table.clone(), col("created_at")), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        if let Some(cn) = class_name {
            query.inner_join(
                jobs,
                Expr::col((table.clone(), col("job_id")))
                    .equals((Alias::new(&table_config.jobs), col("id"))),
            );
            query.and_where(Expr::col((Alias::new(&table_config.jobs), col("class_name"))).eq(cn));
        }
        if let Some(qn) = queue_name {
            query.and_where(Expr::col((table, col("queue_name"))).eq(qn));
        }

        execute_select(db, query).await
    }

    /// Find a blocked execution by ID
    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_blocked_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.blocked_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_select_one(db, query).await
    }
}

// =============================================================================
// Failed executions table queries
// =============================================================================

pub mod failed_executions {
    use super::*;
    use crate::entities::quebec_failed_executions;

    /// Insert a failed execution record (idempotent - like Solid Queue's create_or_find_by!)
    /// Uses ON CONFLICT DO NOTHING (PostgreSQL/SQLite) or INSERT IGNORE (MySQL)
    /// to handle concurrent cleanup of the same job gracefully.
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        error: Option<&str>,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = &table_config.failed_executions;
        let now = chrono::Utc::now().naive_utc();

        // Build database-specific INSERT with conflict handling
        match Dialect::from(backend) {
            Dialect::Postgres => {
                // For PostgreSQL, use query_one to handle RETURNING properly
                // When conflict occurs, no row is returned
                let sql = format!(
                    r#"INSERT INTO "{table}" ("job_id", "error", "created_at")
                       VALUES ($1, $2, $3)
                       ON CONFLICT ("job_id") DO NOTHING
                       RETURNING "id""#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [job_id.into(), error.into(), now.into()],
                );

                match db.query_one_raw(stmt).await? {
                    Some(row) => {
                        let id: i64 = row.try_get("", "id")?;
                        Ok(id)
                    }
                    None => Ok(0), // Conflict - record already exists
                }
            }
            Dialect::Sqlite => {
                let sql = format!(
                    r#"INSERT OR IGNORE INTO "{table}" ("job_id", "error", "created_at")
                       VALUES (?, ?, ?)"#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [job_id.into(), error.into(), now.into()],
                );
                let result = db.execute_raw(stmt).await?;
                Ok(result.last_insert_id() as i64)
            }
            Dialect::MySql => {
                let sql = format!(
                    r#"INSERT IGNORE INTO `{table}` (`job_id`, `error`, `created_at`)
                       VALUES (?, ?, ?)"#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [job_id.into(), error.into(), now.into()],
                );
                let result = db.execute_raw(stmt).await?;
                Ok(result.last_insert_id() as i64)
            }
        }
    }

    /// Find all failed executions, optionally filtered by class_name, queue_name,
    /// creation time range (since/until), and error message pattern.
    #[allow(clippy::too_many_arguments)]
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
        class_name: Option<&str>,
        queue_name: Option<&str>,
        since: Option<chrono::NaiveDateTime>,
        until: Option<chrono::NaiveDateTime>,
        error_like: Option<&str>,
    ) -> Result<Vec<quebec_failed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let fe_table = Alias::new(&table_config.failed_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let need_join = class_name.is_some() || queue_name.is_some();

        let mut query = Query::select();
        query.columns([
            (fe_table.clone(), col("id")),
            (fe_table.clone(), col("job_id")),
            (fe_table.clone(), col("error")),
            (fe_table.clone(), col("created_at")),
        ]);
        query.from(fe_table.clone());

        if need_join {
            query.inner_join(
                jobs_table.clone(),
                Expr::col((fe_table.clone(), col("job_id")))
                    .equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                query.and_where(Expr::col((jobs_table.clone(), col("class_name"))).eq(cn));
            }
            if let Some(qn) = queue_name {
                query.and_where(Expr::col((jobs_table, col("queue_name"))).eq(qn));
            }
        }

        if let Some(ts) = since {
            query.and_where(Expr::col((fe_table.clone(), col("created_at"))).gte(ts));
        }
        if let Some(ts) = until {
            query.and_where(Expr::col((fe_table.clone(), col("created_at"))).lte(ts));
        }
        if let Some(pat) = error_like {
            query.and_where(Expr::col((fe_table, col("error"))).like(pat));
        }

        execute_select(db, query.to_owned()).await
    }

    /// Find a failed execution by job_id
    pub async fn find_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<Option<quebec_failed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.failed_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Delete failed executions by job_ids
    pub async fn delete_by_job_ids<C>(
        db: &C,
        table_config: &TableConfig,
        job_ids: Vec<i64>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        if job_ids.is_empty() {
            return Ok(0);
        }
        let table = Alias::new(&table_config.failed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).is_in(job_ids))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete a failed execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.failed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete a failed execution by its own id
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.failed_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Count failed executions, optionally filtered by class_name, queue_name,
    /// creation time range (since/until), and error message pattern.
    #[allow(clippy::too_many_arguments)]
    pub async fn count_all<C>(
        db: &C,
        table_config: &TableConfig,
        class_name: Option<&str>,
        queue_name: Option<&str>,
        since: Option<chrono::NaiveDateTime>,
        until: Option<chrono::NaiveDateTime>,
        error_like: Option<&str>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let fe_table = Alias::new(&table_config.failed_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let need_join = class_name.is_some() || queue_name.is_some();

        let mut query = Query::select();
        query.expr(Expr::col(Asterisk).count());
        query.from(fe_table.clone());

        if need_join {
            query.inner_join(
                jobs_table.clone(),
                Expr::col((fe_table.clone(), col("job_id")))
                    .equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                query.and_where(Expr::col((jobs_table.clone(), col("class_name"))).eq(cn));
            }
            if let Some(qn) = queue_name {
                query.and_where(Expr::col((jobs_table, col("queue_name"))).eq(qn));
            }
        }

        if let Some(ts) = since {
            query.and_where(Expr::col((fe_table.clone(), col("created_at"))).gte(ts));
        }
        if let Some(ts) = until {
            query.and_where(Expr::col((fe_table.clone(), col("created_at"))).lte(ts));
        }
        if let Some(pat) = error_like {
            query.and_where(Expr::col((fe_table, col("error"))).like(pat));
        }

        let query = query.to_owned();
        execute_count(db, query).await
    }

    /// Count failed executions created in a time range
    pub async fn count_created_in_range<C>(
        db: &C,
        table_config: &TableConfig,
        start: chrono::NaiveDateTime,
        end: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.failed_executions);
        let mut query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("created_at")).gte(start))
            .to_owned();

        if let Some(end_time) = end {
            query = query
                .and_where(Expr::col(col("created_at")).lt(end_time))
                .to_owned();
        }

        execute_count(db, query).await
    }

    /// Find failed executions with pagination and optional filtering by class_name/queue_name
    pub async fn find_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        offset: u64,
        limit: u64,
        class_name: Option<&str>,
        queue_name: Option<&str>,
    ) -> Result<Vec<quebec_failed_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let fe_table = Alias::new(&table_config.failed_executions);
        let jobs_table = Alias::new(&table_config.jobs);
        let need_join = class_name.is_some() || queue_name.is_some();

        let mut query = Query::select();
        query.columns([
            (fe_table.clone(), col("id")),
            (fe_table.clone(), col("job_id")),
            (fe_table.clone(), col("error")),
            (fe_table.clone(), col("created_at")),
        ]);
        query.from(fe_table.clone());

        if need_join {
            query.inner_join(
                jobs_table.clone(),
                Expr::col((fe_table.clone(), col("job_id")))
                    .equals((jobs_table.clone(), col("id"))),
            );
            if let Some(cn) = class_name {
                query.and_where(Expr::col((jobs_table.clone(), col("class_name"))).eq(cn));
            }
            if let Some(qn) = queue_name {
                query.and_where(Expr::col((jobs_table, col("queue_name"))).eq(qn));
            }
        }

        let query = query
            .order_by((fe_table, col("created_at")), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();

        execute_select(db, query).await
    }
}

// =============================================================================
// Scheduled executions table queries
// =============================================================================

pub mod scheduled_executions {
    use super::*;
    use crate::entities::quebec_scheduled_executions;

    /// Insert a scheduled execution record
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        queue_name: &str,
        priority: i32,
        scheduled_at: chrono::NaiveDateTime,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.scheduled_executions);
        let now = chrono::Utc::now().naive_utc();

        let mut query = Query::insert()
            .into_table(table)
            .columns([
                col("job_id"),
                col("queue_name"),
                col("priority"),
                col("scheduled_at"),
                col("created_at"),
            ])
            .values_panic([
                job_id.into(),
                queue_name.into(),
                priority.into(),
                scheduled_at.into(),
                now.into(),
            ])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Bulk insert scheduled execution records.
    /// data: &[(job_id, queue_name, priority, scheduled_at)]
    /// SQLite: auto-chunks at 199 rows (5 cols * 199 = 995).
    pub async fn insert_all<C>(
        db: &C,
        table_config: &TableConfig,
        data: &[(i64, &str, i32, chrono::NaiveDateTime)],
    ) -> Result<(), DbErr>
    where
        C: ConnectionTrait,
    {
        if data.is_empty() {
            return Ok(());
        }

        let backend = db.get_database_backend();
        let cols_per_row: usize = 5;
        let max_params = match backend {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };
        let chunk_size = max_params / cols_per_row;
        let now = chrono::Utc::now().naive_utc();

        for chunk in data.chunks(chunk_size) {
            let table = Alias::new(&table_config.scheduled_executions);
            let mut query = Query::insert()
                .into_table(table)
                .columns([
                    col("job_id"),
                    col("queue_name"),
                    col("priority"),
                    col("scheduled_at"),
                    col("created_at"),
                ])
                .to_owned();

            for &(job_id, queue_name, priority, scheduled_at) in chunk {
                query.values_panic([
                    job_id.into(),
                    queue_name.into(),
                    priority.into(),
                    scheduled_at.into(),
                    now.into(),
                ]);
            }

            let (sql, values) = build_insert_sql(backend, &query);
            let stmt = Statement::from_sql_and_values(backend, &sql, values);
            db.execute_raw(stmt).await?;
        }

        Ok(())
    }

    /// Find and lock due scheduled executions (see [`super::non_blocking_lock`])
    pub async fn find_due<C>(
        db: &C,
        table_config: &TableConfig,
        limit: u64,
        use_skip_locked: bool,
    ) -> Result<Vec<quebec_scheduled_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let now = chrono::Utc::now().naive_utc();
        let mut query = Query::select()
            .column(Asterisk)
            .from(Alias::new(&table_config.scheduled_executions))
            .and_where(Expr::col(col("scheduled_at")).lte(now))
            .order_by(col("scheduled_at"), Order::Asc)
            .order_by(col("priority"), Order::Asc)
            .order_by(col("job_id"), Order::Asc)
            // Drivers bind LIMIT as a signed 64-bit value and panic on a
            // larger u64 (e.g. a huge dispatcher batch_size).
            .limit(std::cmp::min(limit, i64::MAX as u64))
            .to_owned();
        non_blocking_lock(&mut query, use_skip_locked);

        execute_select(db, query).await
    }

    /// Delete a scheduled execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.scheduled_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete scheduled executions by job_ids (batch)
    pub async fn delete_by_job_ids<C>(
        db: &C,
        table_config: &TableConfig,
        job_ids: &[i64],
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        if job_ids.is_empty() {
            return Ok(0);
        }

        let chunk_size = match db.get_database_backend() {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };

        let mut total = 0u64;
        for chunk in job_ids.chunks(chunk_size) {
            let table = Alias::new(&table_config.scheduled_executions);
            let query = Query::delete()
                .from_table(table)
                .and_where(Expr::col(col("job_id")).is_in(chunk.iter().copied()))
                .to_owned();
            total += execute_delete(db, query).await?;
        }
        Ok(total)
    }

    /// Find a scheduled execution by ID
    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_scheduled_executions::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.scheduled_executions);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Delete a scheduled execution by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.scheduled_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Count all scheduled executions
    pub async fn count_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.scheduled_executions);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .to_owned();

        execute_count(db, query).await
    }
}

// =============================================================================
// Processes table queries
// =============================================================================

pub mod processes {
    use super::*;
    use crate::entities::quebec_processes;

    /// Insert a process record
    #[allow(clippy::too_many_arguments)]
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        kind: &str,
        pid: i32,
        hostname: Option<&str>,
        metadata: Option<&str>,
        name: &str,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let now = chrono::Utc::now().naive_utc();

        let mut query = Query::insert()
            .into_table(table)
            .columns([
                col("kind"),
                col("last_heartbeat_at"),
                col("pid"),
                col("hostname"),
                col("metadata"),
                col("created_at"),
                col("name"),
            ])
            .values_panic([
                kind.into(),
                now.into(),
                pid.into(),
                hostname.into(),
                metadata.into(),
                now.into(),
                name.into(),
            ])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Update heartbeat for a process
    pub async fn update_heartbeat<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        update_heartbeat_with_metadata(db, table_config, id, None).await
    }

    /// Update heartbeat and optionally update the metadata column.
    /// When `metadata` is `Some`, the metadata column is overwritten (use
    /// `Some("")` or `Some("{}")` to clear). When `None`, metadata is left
    /// untouched.
    pub async fn update_heartbeat_with_metadata<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        metadata: Option<&str>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let now = chrono::Utc::now().naive_utc();

        let mut stmt = Query::update();
        stmt.table(table)
            .value(col("last_heartbeat_at"), Expr::val(now));
        if let Some(m) = metadata {
            stmt.value(col("metadata"), Expr::val(m));
        }
        stmt.and_where(Expr::col(col("id")).eq(id));

        execute_update(db, stmt.to_owned()).await
    }

    /// Find a process by ID
    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Find a process by OS pid + hostname (hostname required to avoid cross-host pid collisions)
    pub async fn find_by_pid<C>(
        db: &C,
        table_config: &TableConfig,
        pid: i32,
        hostname: &str,
    ) -> Result<Option<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("pid")).eq(pid))
            .and_where(Expr::col(col("hostname")).eq(hostname))
            .to_owned();

        execute_select_one(db, query).await
    }

    /// Delete a process by ID
    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Count all processes
    pub async fn count_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .to_owned();

        execute_count(db, query).await
    }

    /// Count active processes (with recent heartbeat)
    pub async fn count_active<C>(
        db: &C,
        table_config: &TableConfig,
        heartbeat_threshold: chrono::NaiveDateTime,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(table)
            .and_where(Expr::col(col("last_heartbeat_at")).gte(heartbeat_threshold))
            .to_owned();

        execute_count(db, query).await
    }

    /// Find all processes
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .order_by(col("created_at"), Order::Desc)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find all processes (for workers list - filtering done by caller)
    pub async fn find_all_by_heartbeat<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .order_by(col("created_at"), Order::Desc)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find all processes with heartbeat after threshold
    pub async fn find_active_by_heartbeat<C>(
        db: &C,
        table_config: &TableConfig,
        heartbeat_threshold: chrono::NaiveDateTime,
    ) -> Result<Vec<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("last_heartbeat_at")).gte(heartbeat_threshold))
            .order_by(col("created_at"), Order::Desc)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find processes by kind
    pub async fn find_by_kind<C>(
        db: &C,
        table_config: &TableConfig,
        kind: &str,
    ) -> Result<Vec<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("kind")).eq(kind))
            .order_by(col("created_at"), Order::Desc)
            .to_owned();

        execute_select(db, query).await
    }

    /// Find prunable (stale) processes with heartbeat before threshold.
    /// These are processes that have stopped sending heartbeats. The SELECT
    /// locks them (see [`super::non_blocking_lock`]), but callers do not
    /// hold a transaction across selection and pruning, so this only covers
    /// the SELECT itself. Callers must gate cleanup with [`prune_if_stale`]
    /// so a process whose heartbeat recovered (or was already pruned by a
    /// concurrent pruner) is skipped.
    pub async fn find_prunable<C>(
        db: &C,
        table_config: &TableConfig,
        heartbeat_threshold: chrono::NaiveDateTime,
        exclude_id: Option<i64>,
        use_skip_locked: bool,
    ) -> Result<Vec<quebec_processes::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let mut query = Query::select()
            .column(Asterisk)
            .from(Alias::new(&table_config.processes))
            .and_where(Expr::col(col("last_heartbeat_at")).lt(heartbeat_threshold))
            .to_owned();
        if let Some(id) = exclude_id {
            query.and_where(Expr::col(col("id")).ne(id));
        }
        non_blocking_lock(&mut query, use_skip_locked);

        execute_select(db, query).await
    }

    /// Delete a process and return the number of rows deleted
    pub async fn prune<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        delete_by_id(db, table_config, id).await
    }

    /// Atomically delete a process only if its heartbeat is still older than
    /// `heartbeat_threshold`. Returns the number of rows deleted (`1` if this
    /// caller won pruning ownership, `0` if the process recovered its heartbeat
    /// or was already pruned by another caller).
    pub async fn prune_if_stale<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        heartbeat_threshold: chrono::NaiveDateTime,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.processes);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("id")).eq(id))
            .and_where(Expr::col(col("last_heartbeat_at")).lt(heartbeat_threshold))
            .to_owned();

        execute_delete(db, query).await
    }
}

// =============================================================================
// Recurring executions table queries
// =============================================================================

pub mod recurring_executions {
    use super::*;

    /// Insert a recurring execution record
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        task_key: &str,
        run_at: chrono::NaiveDateTime,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.recurring_executions);
        let now = chrono::Utc::now().naive_utc();

        let mut query = Query::insert()
            .into_table(table)
            .columns([
                col("job_id"),
                col("task_key"),
                col("run_at"),
                col("created_at"),
            ])
            .values_panic([job_id.into(), task_key.into(), run_at.into(), now.into()])
            .to_owned();

        if db.get_database_backend() == DbBackend::Postgres {
            query.returning_col(col("id"));
        }

        execute_insert(db, query).await
    }

    /// Try to insert a recurring execution record, returns true if inserted,
    /// false if one already exists for `(task_key, run_at)`.
    ///
    /// Only that unique-key conflict counts as "already recorded", like Solid
    /// Queue's `create_or_insert!`: PostgreSQL/SQLite name the conflict target,
    /// and MySQL runs a plain INSERT whose duplicate-key error is caught.
    /// `INSERT IGNORE` would also turn foreign-key and data errors into
    /// "already recorded". A failed statement doesn't abort a MySQL
    /// transaction, so the caller's transaction carries on.
    pub async fn try_insert<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
        task_key: &str,
        run_at: chrono::NaiveDateTime,
    ) -> Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = &table_config.recurring_executions;
        let now = chrono::Utc::now().naive_utc();

        let sql = match Dialect::from(backend) {
            Dialect::Postgres => format!(
                r#"INSERT INTO "{table}" ("job_id", "task_key", "run_at", "created_at")
                   VALUES ($1, $2, $3, $4)
                   ON CONFLICT ("task_key", "run_at") DO NOTHING"#
            ),
            Dialect::Sqlite => format!(
                r#"INSERT INTO "{table}" ("job_id", "task_key", "run_at", "created_at")
                   VALUES (?, ?, ?, ?)
                   ON CONFLICT ("task_key", "run_at") DO NOTHING"#
            ),
            Dialect::MySql => format!(
                r#"INSERT INTO `{table}` (`job_id`, `task_key`, `run_at`, `created_at`)
                   VALUES (?, ?, ?, ?)"#
            ),
        };

        let values = vec![
            Value::from(job_id),
            Value::from(task_key),
            Value::from(run_at),
            Value::from(now),
        ];

        match db
            .execute_raw(Statement::from_sql_and_values(backend, sql, values))
            .await
        {
            // rows_affected > 0 means inserted, 0 means the row already exists
            Ok(result) => Ok(result.rows_affected() > 0),
            Err(e) if matches!(e.sql_err(), Some(SqlErr::UniqueConstraintViolation(_))) => {
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Delete a recurring execution by job_id
    pub async fn delete_by_job_id<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.recurring_executions);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("job_id")).eq(job_id))
            .to_owned();

        execute_delete(db, query).await
    }
}

// =============================================================================
// Semaphores table queries (for operations not covered by semaphore.rs)
// =============================================================================

pub mod semaphores {
    use super::*;
    use crate::entities::quebec_semaphores;

    /// Find all semaphores
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_semaphores::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.semaphores);
        let query = Query::select().column(Asterisk).from(table).to_owned();

        execute_select(db, query).await
    }

    /// Batch fetch semaphore (key, value) pairs by keys
    /// Used for pre-filtering releasable concurrency keys (like Solid Queue's releasable)
    pub async fn find_values_by_keys<C>(
        db: &C,
        table_config: &TableConfig,
        keys: &[String],
    ) -> Result<std::collections::HashMap<String, i32>, DbErr>
    where
        C: ConnectionTrait,
    {
        if keys.is_empty() {
            return Ok(std::collections::HashMap::new());
        }

        let backend = db.get_database_backend();
        let chunk_size = match backend {
            DbBackend::Sqlite => 999,
            _ => 65535,
        };

        let mut map = std::collections::HashMap::with_capacity(keys.len());
        for chunk in keys.chunks(chunk_size) {
            let table = Alias::new(&table_config.semaphores);
            let query = Query::select()
                .columns([col("key"), col("value")])
                .from(table)
                .and_where(Expr::col(col("key")).is_in(chunk.iter().map(|s| s.as_str())))
                .to_owned();

            let (sql, values) = build_select_sql(backend, &query);
            let stmt = Statement::from_sql_and_values(backend, &sql, values);
            let rows = db.query_all_raw(stmt).await?;
            for row in rows {
                let key: String = row.try_get("", "key")?;
                let value: i32 = row.try_get("", "value")?;
                map.insert(key, value);
            }
        }
        Ok(map)
    }

    /// Delete expired semaphores
    pub async fn delete_expired<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.semaphores);
        let now = chrono::Utc::now().naive_utc();

        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("expires_at")).lt(now))
            .to_owned();

        execute_delete(db, query).await
    }
}

// =============================================================================
// Pauses table queries
// =============================================================================

pub mod pauses {
    use super::*;
    use crate::entities::quebec_pauses;

    /// Find all paused queue names
    pub async fn find_all_queue_names<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.pauses;
        let sql = match Dialect::from(db.get_database_backend()) {
            Dialect::Postgres => format!(r#"SELECT "queue_name" FROM "{table_name}""#),
            Dialect::MySql => format!(r#"SELECT `queue_name` FROM `{table_name}`"#),
            Dialect::Sqlite => format!(r#"SELECT "queue_name" FROM "{table_name}""#),
        };
        let stmt = Statement::from_string(db.get_database_backend(), sql);
        let rows = db.query_all_raw(stmt).await?;

        rows.into_iter()
            .map(|row| row.try_get("", "queue_name"))
            .collect()
    }

    /// Find all pauses
    pub async fn find_all<C>(
        db: &C,
        table_config: &TableConfig,
    ) -> Result<Vec<quebec_pauses::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.pauses);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .order_by(col("queue_name"), Order::Asc)
            .to_owned();

        execute_select(db, query).await
    }

    /// Insert a pause record (idempotent - uses ON CONFLICT DO NOTHING / INSERT OR IGNORE)
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
        created_at: chrono::NaiveDateTime,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = &table_config.pauses;

        match Dialect::from(backend) {
            Dialect::Postgres => {
                let sql = format!(
                    r#"INSERT INTO "{table}" ("queue_name", "created_at")
                       VALUES ($1, $2)
                       ON CONFLICT ("queue_name") DO NOTHING
                       RETURNING "id""#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [queue_name.into(), created_at.into()],
                );
                match db.query_one_raw(stmt).await? {
                    Some(row) => {
                        let id: i64 = row.try_get("", "id")?;
                        Ok(id)
                    }
                    None => Ok(0), // already paused
                }
            }
            Dialect::Sqlite => {
                let sql = format!(
                    r#"INSERT OR IGNORE INTO "{table}" ("queue_name", "created_at")
                       VALUES (?, ?)"#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [queue_name.into(), created_at.into()],
                );
                let result = db.execute_raw(stmt).await?;
                if result.rows_affected() == 0 {
                    Ok(0) // already paused
                } else {
                    Ok(result.last_insert_id() as i64)
                }
            }
            Dialect::MySql => {
                let sql = format!(
                    r#"INSERT IGNORE INTO `{table}` (`queue_name`, `created_at`)
                       VALUES (?, ?)"#
                );
                let stmt = Statement::from_sql_and_values(
                    backend,
                    sql,
                    [queue_name.into(), created_at.into()],
                );
                let result = db.execute_raw(stmt).await?;
                if result.rows_affected() == 0 {
                    Ok(0) // already paused
                } else {
                    Ok(result.last_insert_id() as i64)
                }
            }
        }
    }

    /// Delete a pause by queue name
    pub async fn delete_by_queue_name<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.pauses);
        let query = Query::delete()
            .from_table(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .to_owned();

        execute_delete(db, query).await
    }

    /// Delete all pause records (resume all queues)
    pub async fn delete_all<C>(db: &C, table_config: &TableConfig) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.pauses);
        let query = Query::delete().from_table(table).to_owned();

        execute_delete(db, query).await
    }

    /// Find a pause by queue name
    pub async fn find_by_queue_name<C>(
        db: &C,
        table_config: &TableConfig,
        queue_name: &str,
    ) -> Result<Option<quebec_pauses::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let table = Alias::new(&table_config.pauses);
        let query = Query::select()
            .column(Asterisk)
            .from(table)
            .and_where(Expr::col(col("queue_name")).eq(queue_name))
            .to_owned();

        execute_select_one(db, query).await
    }
}

/// Reads and writes of `recurring_tasks.paused_at`. The column only exists
/// once `AppContext::ensure_recurring_pause` has run, so callers must check
/// `recurring_pause_ready()` first. The task upsert in `scheduler.rs` names
/// its columns explicitly and never touches `paused_at`.
pub mod recurring_tasks {
    use super::*;

    /// `paused_at` of one task by key: `Ok(None)` when no task has that key,
    /// `Ok(Some(None))` when it exists and is not paused.
    pub async fn find_paused_at<C>(
        db: &C,
        table_config: &TableConfig,
        key: &str,
    ) -> Result<Option<Option<chrono::NaiveDateTime>>, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let sql = format!(
            "SELECT {paused} FROM {table} WHERE {key_col} = {p1}",
            paused = quote_identifier(backend, "paused_at"),
            table = quote_identifier(backend, &table_config.recurring_tasks),
            key_col = quote_identifier(backend, "key"),
            p1 = placeholder(backend, 1),
        );
        let stmt = Statement::from_sql_and_values(backend, sql, [key.into()]);
        db.query_one_raw(stmt)
            .await?
            .map(|row| row.try_get::<Option<chrono::NaiveDateTime>>("", "paused_at"))
            .transpose()
    }

    /// Pause (`Some(now)`) or resume (`None`) the task with this key. Returns
    /// the rows changed: 0 when no task has the key or it is already in the
    /// requested state.
    pub async fn set_paused_at<C>(
        db: &C,
        table_config: &TableConfig,
        key: &str,
        paused_at: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        set_paused_at_where(db, table_config, "key", key.into(), paused_at).await
    }

    /// Same as `set_paused_at`, addressing the task by row id.
    pub async fn set_paused_at_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        paused_at: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        set_paused_at_where(db, table_config, "id", id.into(), paused_at).await
    }

    async fn set_paused_at_where<C>(
        db: &C,
        table_config: &TableConfig,
        column: &str,
        value: sea_orm::Value,
        paused_at: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = quote_identifier(backend, &table_config.recurring_tasks);
        let paused = quote_identifier(backend, "paused_at");
        let selector = quote_identifier(backend, column);

        // The state predicate makes the update idempotent and lets the row
        // count report "already paused" / "already running".
        let (sql, values) = match paused_at {
            Some(at) => (
                format!(
                    "UPDATE {table} SET {paused} = {p1} WHERE {selector} = {p2} AND {paused} IS NULL",
                    p1 = placeholder(backend, 1),
                    p2 = placeholder(backend, 2),
                ),
                vec![at.into(), value],
            ),
            None => (
                format!(
                    "UPDATE {table} SET {paused} = NULL WHERE {selector} = {p1} AND {paused} IS NOT NULL",
                    p1 = placeholder(backend, 1),
                ),
                vec![value],
            ),
        };
        let stmt = Statement::from_sql_and_values(backend, sql, values);
        Ok(db.execute_raw(stmt).await?.rows_affected())
    }

    /// Keys of every paused task, sorted.
    pub async fn paused_keys<C>(db: &C, table_config: &TableConfig) -> Result<Vec<String>, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let key_col = quote_identifier(backend, "key");
        let sql = format!(
            "SELECT {key_col} FROM {table} WHERE {paused} IS NOT NULL ORDER BY {key_col} ASC",
            table = quote_identifier(backend, &table_config.recurring_tasks),
            paused = quote_identifier(backend, "paused_at"),
        );
        let rows = db
            .query_all_raw(Statement::from_string(backend, sql))
            .await?;
        rows.into_iter().map(|row| row.try_get("", "key")).collect()
    }

    fn placeholder(backend: DbBackend, idx: usize) -> String {
        match Dialect::from(backend) {
            Dialect::Postgres => format!("${idx}"),
            Dialect::MySql | Dialect::Sqlite => "?".to_string(),
        }
    }
}

/// Solid Queue batches (`solid_queue_batches`).
pub mod batches {
    use super::*;
    use crate::entities::quebec_batches;

    /// Insert a batch row and return it.
    #[allow(clippy::too_many_arguments)]
    pub async fn insert<C>(
        db: &C,
        table_config: &TableConfig,
        active_job_batch_id: &str,
        description: Option<&str>,
        on_finish: Option<&str>,
        on_success: Option<&str>,
        on_failure: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<quebec_batches::Model, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = table_config.batches.clone();
        let now = chrono::Utc::now().naive_utc();

        let query = Query::insert()
            .into_table(Alias::new(&table_name))
            .columns([
                col("active_job_batch_id"),
                col("description"),
                col("on_finish"),
                col("on_success"),
                col("on_failure"),
                col("metadata"),
                col("created_at"),
                col("updated_at"),
            ])
            .values_panic([
                active_job_batch_id.into(),
                description.into(),
                on_finish.into(),
                on_success.into(),
                on_failure.into(),
                metadata.into(),
                now.into(),
                now.into(),
            ])
            .to_owned();

        execute_insert_returning(db, query, |id| {
            Query::select()
                .column(Asterisk)
                .from(Alias::new(&table_name))
                .and_where(Expr::col(col("id")).eq(id))
                .to_owned()
        })
        .await
    }

    pub async fn find_by_id<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<quebec_batches::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .column(Asterisk)
            .from(Alias::new(&table_config.batches))
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();
        execute_select_one(db, query).await
    }

    pub async fn find_by_active_job_batch_id<C>(
        db: &C,
        table_config: &TableConfig,
        active_job_batch_id: &str,
    ) -> Result<Option<quebec_batches::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .column(Asterisk)
            .from(Alias::new(&table_config.batches))
            .and_where(Expr::col(col("active_job_batch_id")).eq(active_job_batch_id))
            .to_owned();
        execute_select_one(db, query).await
    }

    /// `(enqueued_at, finished_at)` of a batch, skipping the serialized
    /// callback and metadata columns on this hot path.
    pub async fn find_status<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
    ) -> Result<Option<(Option<chrono::NaiveDateTime>, Option<chrono::NaiveDateTime>)>, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .columns([col("enqueued_at"), col("finished_at")])
            .from(Alias::new(&table_config.batches))
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();
        let (sql, values) = build_select_sql(db.get_database_backend(), &query);
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        db.query_one_raw(stmt)
            .await?
            .map(|row| {
                Ok((
                    row.try_get::<Option<chrono::NaiveDateTime>>("", "enqueued_at")?,
                    row.try_get::<Option<chrono::NaiveDateTime>>("", "finished_at")?,
                ))
            })
            .transpose()
    }

    /// Bump `total_jobs` on an unfinished batch. Returns `false` when the
    /// batch has already finished (or does not exist), which callers treat as
    /// "can't add jobs any more". Runs even for a zero increment so retries
    /// share the same guard.
    pub async fn add_jobs<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        new_jobs_count: i64,
    ) -> Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let now = chrono::Utc::now().naive_utc();
        let query = Query::update()
            .table(Alias::new(&table_config.batches))
            .values([
                (
                    col("total_jobs"),
                    Expr::col(col("total_jobs")).add(new_jobs_count),
                ),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).eq(id))
            .and_where(Expr::col(col("finished_at")).is_null())
            .to_owned();
        Ok(execute_update(db, query).await? > 0)
    }

    /// Set `enqueued_at` once. Returns the number of rows changed (0 when
    /// the batch was already started).
    pub async fn mark_enqueued<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let now = chrono::Utc::now().naive_utc();
        let query = Query::update()
            .table(Alias::new(&table_config.batches))
            .values([
                (col("enqueued_at"), now.into()),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).eq(id))
            .and_where(Expr::col(col("enqueued_at")).is_null())
            .to_owned();
        execute_update(db, query).await
    }

    /// The single-winner completion CAS: claim `finished_at` only while the
    /// batch is started, unfinished, and has no outstanding tracking rows.
    /// Returns the number of rows updated (1 = this caller won).
    pub async fn try_mark_finished<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        now: chrono::NaiveDateTime,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let batches = quote_identifier(backend, &table_config.batches);
        let executions = quote_identifier(backend, &table_config.batch_executions);
        let (p1, p2, p3) = match backend {
            DbBackend::Postgres => ("$1", "$2", "$3"),
            _ => ("?", "?", "?"),
        };
        let sql = format!(
            "UPDATE {batches} SET \"finished_at\" = {p1}, \"updated_at\" = {p2} \
             WHERE \"id\" = {p3} AND \"finished_at\" IS NULL AND \"enqueued_at\" IS NOT NULL \
             AND NOT EXISTS (SELECT 1 FROM {executions} \
             WHERE {executions}.\"batch_id\" = {batches}.\"id\")"
        );
        // MySQL quotes identifiers with backticks, not double quotes.
        let sql = if backend == DbBackend::MySql {
            sql.replace('"', "`")
        } else {
            sql
        };
        let stmt =
            Statement::from_sql_and_values(backend, sql, [now.into(), now.into(), id.into()]);
        Ok(db.execute_raw(stmt).await?.rows_affected())
    }

    /// Jobs of this batch that currently have a failed execution.
    pub async fn count_failed_jobs<C>(
        db: &C,
        table_config: &TableConfig,
        batch_id: i64,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let jobs = Alias::new(&table_config.jobs);
        let failed = Alias::new(&table_config.failed_executions);
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(jobs.clone())
            .inner_join(
                failed.clone(),
                Expr::col((failed, col("job_id"))).equals((jobs.clone(), col("id"))),
            )
            .and_where(Expr::col((jobs, col("batch_id"))).eq(batch_id))
            .to_owned();
        Ok(execute_count(db, query).await? as i64)
    }

    /// Write the final counters once the completion CAS has been won.
    pub async fn finalize_counters<C>(
        db: &C,
        table_config: &TableConfig,
        id: i64,
        failed_jobs: i64,
        completed_jobs: i64,
        failed_at: Option<chrono::NaiveDateTime>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let now = chrono::Utc::now().naive_utc();
        let query = Query::update()
            .table(Alias::new(&table_config.batches))
            .values([
                (col("failed_jobs"), (failed_jobs as i32).into()),
                (col("completed_jobs"), (completed_jobs as i32).into()),
                (col("failed_at"), failed_at.into()),
                (col("updated_at"), now.into()),
            ])
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();
        execute_update(db, query).await
    }

    /// Delete succeeded batches (finished, not failed) older than
    /// `finished_before`, `batch_size` at a time. Failed batches are kept for
    /// inspection, like failed jobs. Tracking rows cascade.
    pub async fn delete_finished_before<C>(
        db: &C,
        table_config: &TableConfig,
        finished_before: chrono::NaiveDateTime,
        batch_size: u64,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let table_name = &table_config.batches;
        let backend = db.get_database_backend();
        let sql = match Dialect::from(backend) {
            Dialect::Postgres => format!(
                r#"DELETE FROM "{table_name}" WHERE "id" IN (SELECT "id" FROM "{table_name}" WHERE "finished_at" IS NOT NULL AND "failed_at" IS NULL AND "finished_at" < $1 LIMIT $2)"#
            ),
            Dialect::MySql => format!(
                r#"DELETE FROM `{table_name}` WHERE `id` IN (SELECT `id` FROM (SELECT `id` FROM `{table_name}` WHERE `finished_at` IS NOT NULL AND `failed_at` IS NULL AND `finished_at` < ? LIMIT ?) AS tmp)"#
            ),
            Dialect::Sqlite => format!(
                r#"DELETE FROM "{table_name}" WHERE "id" IN (SELECT "id" FROM "{table_name}" WHERE "finished_at" IS NOT NULL AND "failed_at" IS NULL AND "finished_at" < ? LIMIT ?)"#
            ),
        };
        let stmt = Statement::from_sql_and_values(
            backend,
            sql,
            [finished_before.into(), (batch_size as i64).into()],
        );
        Ok(db.execute_raw(stmt).await?.rows_affected())
    }

    /// Started, unfinished batches with no tracking rows left, by id after
    /// `after_id` (keyset: a batch whose finish keeps failing must not be
    /// returned forever).
    pub async fn finishable_ids<C>(
        db: &C,
        table_config: &TableConfig,
        after_id: i64,
        limit: u64,
    ) -> Result<Vec<i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let batches = Alias::new(&table_config.batches);
        let executions = Alias::new(&table_config.batch_executions);
        let query = Query::select()
            .column((batches.clone(), col("id")))
            .from(batches.clone())
            .and_where(Expr::col((batches.clone(), col("finished_at"))).is_null())
            .and_where(Expr::col((batches.clone(), col("enqueued_at"))).is_not_null())
            .and_where(Expr::col((batches.clone(), col("id"))).gt(after_id))
            .and_where(
                Expr::exists(
                    Query::select()
                        .expr(Expr::value(1))
                        .from(executions.clone())
                        .and_where(
                            Expr::col((executions, col("batch_id")))
                                .equals((batches.clone(), col("id"))),
                        )
                        .to_owned(),
                )
                .not(),
            )
            .order_by((batches, col("id")), Order::Asc)
            .limit(limit)
            .to_owned();
        select_ids(db, query).await
    }

    /// Batches created before `created_before` that were never started
    /// (the creator died between creating and starting), by id after `after_id`.
    pub async fn unstarted_ids<C>(
        db: &C,
        table_config: &TableConfig,
        created_before: chrono::NaiveDateTime,
        after_id: i64,
        limit: u64,
    ) -> Result<Vec<i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .column(col("id"))
            .from(Alias::new(&table_config.batches))
            .and_where(Expr::col(col("finished_at")).is_null())
            .and_where(Expr::col(col("enqueued_at")).is_null())
            .and_where(Expr::col(col("created_at")).lt(created_before))
            .and_where(Expr::col(col("id")).gt(after_id))
            .order_by(col("id"), Order::Asc)
            .limit(limit)
            .to_owned();
        select_ids(db, query).await
    }

    async fn select_ids<C>(db: &C, query: SelectStatement) -> Result<Vec<i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let (sql, values) = build_select_sql(db.get_database_backend(), &query);
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        db.query_all_raw(stmt)
            .await?
            .iter()
            .map(|row| row.try_get::<i64>("", "id"))
            .collect()
    }

    /// Control-plane status filter: `pending` (not started), `enqueued`
    /// (running), `completed`, `failed`. Anything else means no filter.
    fn status_condition(status: Option<&str>) -> Option<sea_orm::sea_query::SimpleExpr> {
        match status {
            Some("pending") => Some(
                Expr::col(col("enqueued_at"))
                    .is_null()
                    .and(Expr::col(col("finished_at")).is_null()),
            ),
            Some("enqueued") => Some(
                Expr::col(col("enqueued_at"))
                    .is_not_null()
                    .and(Expr::col(col("finished_at")).is_null()),
            ),
            Some("completed") => Some(
                Expr::col(col("finished_at"))
                    .is_not_null()
                    .and(Expr::col(col("failed_at")).is_null()),
            ),
            Some("failed") => Some(Expr::col(col("failed_at")).is_not_null()),
            _ => None,
        }
    }

    /// Newest batches first, for the control plane.
    pub async fn find_paginated<C>(
        db: &C,
        table_config: &TableConfig,
        offset: u64,
        limit: u64,
        status: Option<&str>,
    ) -> Result<Vec<quebec_batches::Model>, DbErr>
    where
        C: ConnectionTrait,
    {
        let mut query = Query::select()
            .column(Asterisk)
            .from(Alias::new(&table_config.batches))
            .order_by(col("id"), Order::Desc)
            .offset(offset)
            .limit(limit)
            .to_owned();
        if let Some(cond) = status_condition(status) {
            query.and_where(cond);
        }
        execute_select(db, query).await
    }

    pub async fn count_all<C>(
        db: &C,
        table_config: &TableConfig,
        status: Option<&str>,
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let mut query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(Alias::new(&table_config.batches))
            .to_owned();
        if let Some(cond) = status_condition(status) {
            query.and_where(cond);
        }
        execute_count(db, query).await
    }

    /// Failed-job counts for several unfinished batches at once
    /// (`batch_id -> count`), for list pages.
    pub async fn count_failed_jobs_by_batch_ids<C>(
        db: &C,
        table_config: &TableConfig,
        batch_ids: &[i64],
    ) -> Result<std::collections::HashMap<i64, i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        if batch_ids.is_empty() {
            return Ok(Default::default());
        }
        let jobs = Alias::new(&table_config.jobs);
        let failed = Alias::new(&table_config.failed_executions);
        let query = Query::select()
            .column((jobs.clone(), col("batch_id")))
            .expr_as(Expr::col(Asterisk).count(), col("n"))
            .from(jobs.clone())
            .inner_join(
                failed.clone(),
                Expr::col((failed, col("job_id"))).equals((jobs.clone(), col("id"))),
            )
            .and_where(Expr::col((jobs.clone(), col("batch_id"))).is_in(batch_ids.iter().copied()))
            .group_by_col((jobs, col("batch_id")))
            .to_owned();
        grouped_counts(db, query).await
    }

    pub(super) async fn grouped_counts<C>(
        db: &C,
        query: SelectStatement,
    ) -> Result<std::collections::HashMap<i64, i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let (sql, values) = build_select_sql(db.get_database_backend(), &query);
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        db.query_all_raw(stmt)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<i64>("", "batch_id")?,
                    row.try_get::<i64>("", "n")?,
                ))
            })
            .collect()
    }
}

/// Solid Queue batch executions (`solid_queue_batch_executions`): one row per
/// outstanding attempt of a batched job.
pub mod batch_executions {
    use super::*;

    /// Insert tracking rows for `job_ids`. Chunked so SQLite's bind limit holds.
    pub async fn insert_all<C>(
        db: &C,
        table_config: &TableConfig,
        batch_id: i64,
        job_ids: &[i64],
    ) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        if job_ids.is_empty() {
            return Ok(0);
        }
        let now = chrono::Utc::now().naive_utc();
        let mut inserted = 0u64;
        for chunk in job_ids.chunks(300) {
            let mut query = Query::insert()
                .into_table(Alias::new(&table_config.batch_executions))
                .columns([col("job_id"), col("batch_id"), col("created_at")])
                .to_owned();
            for job_id in chunk {
                query.values_panic([(*job_id).into(), batch_id.into(), now.into()]);
            }
            let (sql, values) = build_insert_sql(db.get_database_backend(), &query);
            let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
            inserted += db.execute_raw(stmt).await?.rows_affected();
        }
        Ok(inserted)
    }

    pub async fn exists_for_batch<C>(
        db: &C,
        table_config: &TableConfig,
        batch_id: i64,
    ) -> Result<bool, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .column(col("id"))
            .from(Alias::new(&table_config.batch_executions))
            .and_where(Expr::col(col("batch_id")).eq(batch_id))
            .limit(1)
            .to_owned();
        let (sql, values) = build_select_sql(db.get_database_backend(), &query);
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        Ok(db.query_one_raw(stmt).await?.is_some())
    }

    pub async fn count_for_batch<C>(
        db: &C,
        table_config: &TableConfig,
        batch_id: i64,
    ) -> Result<i64, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::select()
            .expr(Expr::col(Asterisk).count())
            .from(Alias::new(&table_config.batch_executions))
            .and_where(Expr::col(col("batch_id")).eq(batch_id))
            .to_owned();
        Ok(execute_count(db, query).await? as i64)
    }

    /// Remove the tracking row for `job_id`, returning the batch it belonged
    /// to (if any). Postgres/SQLite use `DELETE ... RETURNING`; MySQL selects
    /// first and only reports the batch when its delete actually removed a row.
    pub async fn delete_by_job_id_returning_batch<C>(
        db: &C,
        table_config: &TableConfig,
        job_id: i64,
    ) -> Result<Option<i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        let backend = db.get_database_backend();
        let table = quote_identifier(backend, &table_config.batch_executions);
        match Dialect::from(backend) {
            Dialect::Postgres | Dialect::Sqlite => {
                let placeholder = if backend == DbBackend::Postgres {
                    "$1"
                } else {
                    "?"
                };
                let sql = format!(
                    "DELETE FROM {table} WHERE \"job_id\" = {placeholder} RETURNING \"batch_id\""
                );
                let stmt = Statement::from_sql_and_values(backend, sql, [job_id.into()]);
                db.query_one_raw(stmt)
                    .await?
                    .map(|row| row.try_get::<i64>("", "batch_id"))
                    .transpose()
            }
            Dialect::MySql => {
                let select = Statement::from_sql_and_values(
                    backend,
                    format!("SELECT `batch_id` FROM {table} WHERE `job_id` = ?"),
                    [job_id.into()],
                );
                let Some(row) = db.query_one_raw(select).await? else {
                    return Ok(None);
                };
                let batch_id: i64 = row.try_get("", "batch_id")?;
                let delete = Statement::from_sql_and_values(
                    backend,
                    format!("DELETE FROM {table} WHERE `job_id` = ?"),
                    [job_id.into()],
                );
                Ok((db.execute_raw(delete).await?.rows_affected() > 0).then_some(batch_id))
            }
        }
    }

    /// Tracking rows whose job has already finished, oldest first.
    pub async fn stale_with_finished_jobs<C>(
        db: &C,
        table_config: &TableConfig,
        limit: u64,
    ) -> Result<Vec<(i64, i64)>, DbErr>
    where
        C: ConnectionTrait,
    {
        let executions = Alias::new(&table_config.batch_executions);
        let jobs = Alias::new(&table_config.jobs);
        let query = Query::select()
            .column((executions.clone(), col("id")))
            .column((executions.clone(), col("batch_id")))
            .from(executions.clone())
            .inner_join(
                jobs.clone(),
                Expr::col((jobs.clone(), col("id"))).equals((executions.clone(), col("job_id"))),
            )
            .and_where(Expr::col((jobs, col("finished_at"))).is_not_null())
            .order_by((executions, col("id")), Order::Asc)
            .limit(limit)
            .to_owned();
        select_id_pairs(db, query).await
    }

    /// Tracking rows whose job has a failed execution, oldest first.
    pub async fn stale_with_failed_jobs<C>(
        db: &C,
        table_config: &TableConfig,
        limit: u64,
    ) -> Result<Vec<(i64, i64)>, DbErr>
    where
        C: ConnectionTrait,
    {
        let executions = Alias::new(&table_config.batch_executions);
        let failed = Alias::new(&table_config.failed_executions);
        let query = Query::select()
            .column((executions.clone(), col("id")))
            .column((executions.clone(), col("batch_id")))
            .from(executions.clone())
            .inner_join(
                failed.clone(),
                Expr::col((failed, col("job_id"))).equals((executions.clone(), col("job_id"))),
            )
            .order_by((executions, col("id")), Order::Asc)
            .limit(limit)
            .to_owned();
        select_id_pairs(db, query).await
    }

    pub async fn delete_by_id<C>(db: &C, table_config: &TableConfig, id: i64) -> Result<u64, DbErr>
    where
        C: ConnectionTrait,
    {
        let query = Query::delete()
            .from_table(Alias::new(&table_config.batch_executions))
            .and_where(Expr::col(col("id")).eq(id))
            .to_owned();
        execute_delete(db, query).await
    }

    async fn select_id_pairs<C>(db: &C, query: SelectStatement) -> Result<Vec<(i64, i64)>, DbErr>
    where
        C: ConnectionTrait,
    {
        let (sql, values) = build_select_sql(db.get_database_backend(), &query);
        let stmt = Statement::from_sql_and_values(db.get_database_backend(), &sql, values);
        db.query_all_raw(stmt)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<i64>("", "id")?,
                    row.try_get::<i64>("", "batch_id")?,
                ))
            })
            .collect()
    }

    /// Outstanding-attempt counts for several batches at once
    /// (`batch_id -> count`), for list pages.
    pub async fn count_by_batch_ids<C>(
        db: &C,
        table_config: &TableConfig,
        batch_ids: &[i64],
    ) -> Result<std::collections::HashMap<i64, i64>, DbErr>
    where
        C: ConnectionTrait,
    {
        if batch_ids.is_empty() {
            return Ok(Default::default());
        }
        let query = Query::select()
            .column(col("batch_id"))
            .expr_as(Expr::col(Asterisk).count(), col("n"))
            .from(Alias::new(&table_config.batch_executions))
            .and_where(Expr::col(col("batch_id")).is_in(batch_ids.iter().copied()))
            .group_by_col(col("batch_id"))
            .to_owned();
        super::batches::grouped_counts(db, query).await
    }
}

#[cfg(test)]
mod lock_tests {
    use super::*;
    use sea_orm::{DatabaseConnection, MockDatabase};
    use std::collections::BTreeMap;

    /// The SQL each locking SELECT sends, run against an empty mock database.
    async fn locking_selects(backend: DbBackend, use_skip_locked: bool) -> Vec<String> {
        let db: DatabaseConnection = MockDatabase::new(backend)
            .append_query_results((0..6).map(|_| Vec::<BTreeMap<String, Value>>::new()))
            .into_connection();
        let t = TableConfig::with_prefix("lk");
        let now = chrono::Utc::now().naive_utc();
        let skip = use_skip_locked;

        ready_executions::find_one_for_update(&db, &t, None, skip)
            .await
            .unwrap();
        ready_executions::find_many_for_update(&db, &t, None, skip, 4)
            .await
            .unwrap();
        ready_executions::find_many_in_queues_for_update(&db, &t, &["a", "b"], skip, 4)
            .await
            .unwrap();
        blocked_executions::find_one_by_key_for_update(&db, &t, "key", skip)
            .await
            .unwrap();
        scheduled_executions::find_due(&db, &t, 4, skip)
            .await
            .unwrap();
        processes::find_prunable(&db, &t, now, Some(1), skip)
            .await
            .unwrap();

        let sqls: Vec<String> = db
            .into_transaction_log()
            .iter()
            .map(|txn| txn.statements()[0].sql.clone())
            .collect();
        assert_eq!(sqls.len(), 6, "{sqls:?}");
        sqls
    }

    #[tokio::test]
    async fn skip_locked_off_still_locks_rows() {
        for backend in [DbBackend::Postgres, DbBackend::MySql] {
            for sql in locking_selects(backend, true).await {
                assert!(
                    sql.ends_with("FOR UPDATE SKIP LOCKED"),
                    "{backend:?}: {sql}"
                );
            }
            for sql in locking_selects(backend, false).await {
                assert!(sql.ends_with("FOR UPDATE"), "{backend:?}: {sql}");
            }
        }
    }

    #[tokio::test]
    async fn mysql_blocked_release_pins_the_release_index() {
        let sql = &locking_selects(DbBackend::MySql, true).await[3];
        assert!(
            sql.contains("/*+ INDEX(b `idx_lk_blocked_executions_key_priority_job`) */"),
            "{sql}"
        );
    }

    #[tokio::test]
    async fn sqlite_gets_no_lock_clause() {
        for skip in [true, false] {
            for sql in locking_selects(DbBackend::Sqlite, skip).await {
                assert!(!sql.contains("FOR UPDATE"), "{sql}");
            }
        }
    }
}
