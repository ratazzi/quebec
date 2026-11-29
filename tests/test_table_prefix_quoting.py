"""Table names must work unquoted: many hand-written statements (semaphores,
dispatcher maintenance, the control plane) use them as is, so a prefix that
would need quoting is rejected when the instance is built, not at runtime."""

import pytest
import quebec


def test_a_prefix_with_a_hyphen_is_rejected(db_url, test_prefix) -> None:
    with pytest.raises(ValueError, match="table_name_prefix"):
        quebec.Quebec(db_url, table_name_prefix=f"q-{test_prefix}")


def test_upper_case_prefix_is_rejected_on_postgresql(db_url, test_prefix) -> None:
    if not db_url.startswith("postgresql"):
        qc = quebec.Quebec(db_url, table_name_prefix=f"Q_{test_prefix}")
        qc.close()  # Unquoted names keep their case on SQLite and MySQL.
        return
    with pytest.raises(ValueError, match="lower-case"):
        quebec.Quebec(db_url, table_name_prefix=f"Q_{test_prefix}")


def test_a_plain_prefix_starts(db_url, test_prefix) -> None:
    qc = quebec.Quebec(db_url, table_name_prefix=test_prefix)
    try:
        assert qc.create_tables() is True
        qc.spawn_all()  # Checks that the tables exist before starting.
    finally:
        qc.close()
