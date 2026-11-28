"""A table prefix that needs quoting (a hyphen, upper case) works everywhere,
not only in the statements sea-query builds."""

import quebec


def test_spawn_finds_tables_with_a_prefix_that_needs_quoting(
    db_url, test_prefix
) -> None:
    qc = quebec.Quebec(db_url, table_name_prefix=f"Q-{test_prefix}")
    try:
        assert qc.create_tables() is True
        qc.spawn_all()  # Checks that the tables exist before starting.
    finally:
        qc.close()
