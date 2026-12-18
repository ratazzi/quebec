//! Session settings for every pooled MySQL connection.
//!
//! Quebec runs its MySQL connections at READ COMMITTED. Under InnoDB's default
//! REPEATABLE READ, the locking reads that claim jobs take gap locks on the
//! ready-execution index, and a release inserting the next blocked job into
//! that gap deadlocks against a claim deleting from it. READ COMMITTED takes no
//! gap locks. Solid Queue recommends the same level for its queue database and
//! runs it that way itself; PostgreSQL defaults to it.
//!
//! A server that writes a statement-based binary log can't log InnoDB writes
//! made at READ COMMITTED, so its connections keep the server's level.
//!
//! The level is an optimization, never a reason to refuse a connection: if the
//! probe can't tell the binary log format, or the server rejects the `SET`,
//! the connection keeps the server's level and Quebec warns once. Only an I/O
//! or protocol failure, which would break any other statement too, fails the
//! connection.

use std::sync::Once;

use sea_orm::sqlx::mysql::MySqlDatabaseError;
use sea_orm::sqlx::{self, Executor, MySqlConnection, Row};
use sea_orm::ConnectOptions;
use tracing::warn;

const READ_COMMITTED: &str = "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED";
const LOGS_STATEMENTS: &str = "SELECT @@log_bin = 1 AND @@binlog_format = 'STATEMENT'";
/// `ER_UNKNOWN_SYSTEM_VARIABLE`.
const UNKNOWN_SYSTEM_VARIABLE: u16 = 1193;

/// Set READ COMMITTED on each connection the pool opens.
pub(crate) fn use_read_committed(opt: &mut ConnectOptions) {
    opt.map_sqlx_mysql_pool_opts(|pool| {
        pool.after_connect(|conn, _| Box::pin(set_read_committed(conn)))
    });
}

async fn set_read_committed(conn: &mut MySqlConnection) -> Result<(), sqlx::Error> {
    match logs_statements(conn).await? {
        Some(false) => {}
        Some(true) => {
            static WARNED: Once = Once::new();
            WARNED.call_once(|| {
                warn!(
                    "MySQL writes a statement-based binary log, so Quebec keeps the server's \
                     isolation level; under REPEATABLE READ, releasing blocked jobs can deadlock \
                     against claims. Use binlog_format=ROW to let Quebec run at READ COMMITTED."
                )
            });
            return Ok(());
        }
        None => return Ok(()),
    }
    let set = conn.execute(READ_COMMITTED).await.map(|_| ());
    tolerate_server_error(set, |e| {
        static WARNED: Once = Once::new();
        WARNED.call_once(|| {
            warn!("MySQL refused READ COMMITTED, keeping the server's isolation level: {e}")
        });
    })
}

/// Whether the server writes a statement-based binary log, or `None` when
/// the probe couldn't tell: READ COMMITTED would then risk failing every
/// write, so the connection keeps the server's level.
async fn logs_statements(conn: &mut MySqlConnection) -> Result<Option<bool>, sqlx::Error> {
    let probe = match sqlx::query(LOGS_STATEMENTS).fetch_one(&mut *conn).await {
        Ok(row) => row.try_get::<Option<i64>, _>(0),
        Err(e) => Err(e),
    };
    binlog_probe_outcome(probe)
}

/// Read the probe's answer. A server without `binlog_format` (deprecated
/// since 8.0.34) can no longer log statements, so that error means no; any
/// other answer the server gives without the value leaves it unknown.
fn binlog_probe_outcome(
    probe: Result<Option<i64>, sqlx::Error>,
) -> Result<Option<bool>, sqlx::Error> {
    match probe {
        Ok(logs) => Ok(Some(logs.unwrap_or(0) == 1)),
        Err(e) if mysql_error_number(&e) == Some(UNKNOWN_SYSTEM_VARIABLE) => Ok(Some(false)),
        Err(e) => tolerate_server_error(Err(e), |e| {
            static WARNED: Once = Once::new();
            WARNED.call_once(|| {
                warn!(
                    "Could not read MySQL's binary log format, so Quebec keeps the server's \
                     isolation level: {e}"
                )
            });
        }),
    }
}

pub(crate) fn mysql_error_number(e: &sqlx::Error) -> Option<u16> {
    match e {
        sqlx::Error::Database(db) => db
            .try_downcast_ref::<MySqlDatabaseError>()
            .map(MySqlDatabaseError::number),
        _ => None,
    }
}

/// Pass `result` through, except that an error the server answered with
/// (rather than a broken connection) is reported to `on_error` and turned
/// into `Ok` of the default value.
fn tolerate_server_error<T: Default>(
    result: Result<T, sqlx::Error>,
    on_error: impl FnOnce(&sqlx::Error),
) -> Result<T, sqlx::Error> {
    match result {
        Err(e) if is_server_error(&e) => {
            on_error(&e);
            Ok(T::default())
        }
        other => other,
    }
}

/// An error the server or the decoding of its answer produced; the
/// connection itself still works.
fn is_server_error(e: &sqlx::Error) -> bool {
    matches!(
        e,
        sqlx::Error::Database(_)
            | sqlx::Error::ColumnDecode { .. }
            | sqlx::Error::ColumnIndexOutOfBounds { .. }
            | sqlx::Error::ColumnNotFound(_)
            | sqlx::Error::Decode(_)
            | sqlx::Error::RowNotFound
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn io_error() -> sqlx::Error {
        sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }

    #[test]
    fn a_server_answer_is_tolerated() {
        let mut reported = false;
        let result: Result<bool, _> =
            tolerate_server_error(Err(sqlx::Error::RowNotFound), |_| reported = true);
        assert!(matches!(result, Ok(false)));
        assert!(reported);
    }

    #[test]
    fn a_broken_connection_is_not() {
        let mut reported = false;
        let result: Result<(), _> = tolerate_server_error(Err(io_error()), |_| reported = true);
        assert!(matches!(result, Err(sqlx::Error::Io(_))));
        assert!(!reported);
    }

    #[test]
    fn the_binlog_probe_answers_yes_or_no() {
        assert!(matches!(binlog_probe_outcome(Ok(Some(1))), Ok(Some(true))));
        assert!(matches!(binlog_probe_outcome(Ok(Some(0))), Ok(Some(false))));
        assert!(matches!(binlog_probe_outcome(Ok(None)), Ok(Some(false))));
    }

    #[test]
    fn an_unreadable_binlog_format_is_unknown() {
        assert!(matches!(
            binlog_probe_outcome(Err(sqlx::Error::RowNotFound)),
            Ok(None)
        ));
        assert!(matches!(
            binlog_probe_outcome(Err(io_error())),
            Err(sqlx::Error::Io(_))
        ));
    }

    #[test]
    fn success_passes_through() {
        let result = tolerate_server_error(Ok(true), |_| panic!("not an error"));
        assert!(matches!(result, Ok(true)));
    }
}
