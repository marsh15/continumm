"""Every table the runtime role can reach must be isolated by row-level security."""

from __future__ import annotations

from sqlalchemy import text
from test_agent_loop import T22Database
from test_agent_loop import t22_database as t22_database

RUNTIME_ROLE = "continuum_runtime"


def test_every_runtime_readable_table_forces_row_level_security(
    t22_database: T22Database,
) -> None:
    # Account isolation rests on RLS keyed by continuum.principal_id, not on each
    # query's owner filter. A new table granted to the runtime role without
    # forced RLS and a policy would let one account read another's rows.
    with t22_database.admin_engine.connect() as connection:
        rows = connection.execute(
            text(
                "SELECT n.nspname || '.' || c.relname AS name, "
                "c.relrowsecurity AND c.relforcerowsecurity AS forced, "
                "EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid) AS has_policy "
                "FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace "
                "WHERE c.relkind IN ('r', 'p') "
                "AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast') "
                "AND (has_table_privilege(:role, c.oid, 'SELECT') "
                "OR has_table_privilege(:role, c.oid, 'UPDATE') "
                "OR has_table_privilege(:role, c.oid, 'DELETE'))"
            ),
            {"role": RUNTIME_ROLE},
        ).all()
    assert len(rows) > 20, "the runtime role should reach the runtime schema"
    unprotected = sorted(row.name for row in rows if not (row.forced and row.has_policy))
    assert unprotected == []
