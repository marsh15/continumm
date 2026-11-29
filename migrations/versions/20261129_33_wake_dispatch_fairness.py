"""Scope wake completion to the App and rotate work offers across drains.

Revision ID: 20261129_33
Revises: 20261023_32
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261129_33"
down_revision = "20261023_32"
branch_labels = None
depends_on = None

WAKE = "wake_private"
OWNER = "continuum_wake_worker_owner"
RUN_OFFER_KEY = "pk_wake_worker_run_seen"
RUN_OFFER_FK = "fk_wake_worker_run_seen_run"

_ACTIONABLE = """
    SELECT EXISTS(SELECT 1 FROM webhook_private.github_delivery_inbox i
                  WHERE i.consumed_at IS NULL{app_filter})
       OR EXISTS(SELECT 1 FROM runtime_private.jobs j
         JOIN runtime_private.runs r ON r.owner_id=j.owner_id AND r.run_id=j.run_id
         JOIN runtime_private.users u ON u.user_id=r.owner_id
         WHERE u.status='active' AND r.status IN ('queued','running')
           AND ((j.status='queued' AND j.available_at<=clock_timestamp())
             OR (j.status='leased' AND j.lease_expires_at<=clock_timestamp())))
       OR EXISTS(SELECT 1 FROM wake_private.status_comment_candidates())
"""

_FUNCTION_PATCHES = {
    "worker_finish(uuid,uuid,bigint,boolean)": (
        (
            """IF p_complete AND NOT EXISTS(SELECT 1 FROM webhook_private.github_delivery_inbox i
                WHERE i.consumed_at IS NULL)
             AND NOT wake_private.has_actionable_work() THEN""",
            "IF p_complete AND NOT wake_private.has_actionable_work(l.github_app_id) THEN",
        ),
    ),
    "worker_claim(uuid,uuid,bigint,bigint)": (
        (
            "control.active_attempt_id INTO c",
            "control.active_attempt_id,control.github_app_id INTO c",
        ),
        (
            "OR p_github_app_id IS NULL OR p_github_app_id<=0",
            "OR p_github_app_id IS NULL OR p_github_app_id<=0\n"
            "             OR (c.github_app_id IS NOT NULL AND c.github_app_id<>p_github_app_id)",
        ),
        (
            """DELETE FROM wake_private.worker_run_seen AS seen WHERE seen.wake_id<>p_wake_id
             OR seen.lease_generation<>l.generation;
          RETURN QUERY SELECT p_wake_id,t,l.generation;""",
            "RETURN QUERY SELECT p_wake_id,t,l.generation;",
        ),
    ),
    "worker_next_inbox(uuid,uuid,bigint)": (
        (
            "ORDER BY inbox.received_at,inbox.github_app_id,inbox.delivery_id",
            "ORDER BY COALESCE(claim.offered_at,inbox.received_at),"
            "inbox.received_at,inbox.delivery_id",
        ),
    ),
    "worker_next_run(uuid,uuid,bigint)": (
        (
            "JOIN runtime_private.users u ON u.user_id=run.owner_id",
            """JOIN runtime_private.users u ON u.user_id=run.owner_id
          LEFT JOIN wake_private.worker_run_seen seen
            ON seen.owner_id=j.owner_id AND seen.run_id=j.run_id""",
        ),
        (
            """AND NOT EXISTS(SELECT 1 FROM wake_private.worker_run_seen s WHERE s.wake_id=p_wake_id
              AND s.lease_generation=p_generation AND s.owner_id=j.owner_id AND s.run_id=j.run_id)
          ORDER BY j.available_at,j.created_at,j.job_id LIMIT 1;""",
            """AND seen.lease_generation IS DISTINCT FROM p_generation
          ORDER BY GREATEST(j.available_at,seen.offered_at),j.created_at,j.job_id LIMIT 1;""",
        ),
        (
            "VALUES(p_wake_id,p_generation,r.owner_id,r.run_id) ON CONFLICT DO NOTHING;",
            """VALUES(p_wake_id,p_generation,r.owner_id,r.run_id)
          ON CONFLICT ON CONSTRAINT pk_wake_worker_run_seen DO UPDATE
            SET wake_id=EXCLUDED.wake_id, lease_generation=EXCLUDED.lease_generation,
                offered_at=EXCLUDED.offered_at;""",
        ),
    ),
}


def _patch_worker_functions(*, restore: bool) -> None:
    # Each edit must match once. Keep existing function identities and grants.
    for signature, edits in _FUNCTION_PATCHES.items():
        for old, new in reversed(edits) if restore else edits:
            original, replacement = (new, old) if restore else (old, new)
            op.execute(f"""
                DO $patch$
                DECLARE definition text; original text := $old${original}$old$;
                  replacement text := $new${replacement}$new$; hits integer;
                BEGIN
                  SELECT pg_get_functiondef('{WAKE}.{signature}'::regprocedure) INTO definition;
                  hits := (length(definition)-length(replace(definition,original,'')))
                    / length(original);
                  IF hits <> 1 THEN RAISE EXCEPTION 'wake_fairness_patch_mismatch:%',
                    '{signature}'; END IF;
                  EXECUTE replace(definition,original,replacement);
                END $patch$
            """)


def upgrade() -> None:
    op.add_column("dispatch_control", sa.Column("github_app_id", sa.BigInteger()), schema=WAKE)
    op.create_check_constraint(
        "ck_wake_dispatch_app", "dispatch_control", "github_app_id > 0", schema=WAKE
    )
    op.execute(f"GRANT SELECT (github_app_id) ON {WAKE}.dispatch_control TO {OWNER}")

    op.add_column(
        "worker_run_seen",
        sa.Column(
            "offered_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("clock_timestamp()"),
        ),
        schema=WAKE,
    )
    op.execute(f"SET ROLE {OWNER}")
    op.execute("""
        DELETE FROM wake_private.worker_run_seen s
        WHERE NOT EXISTS(SELECT 1 FROM runtime_private.runs r
                         WHERE r.owner_id=s.owner_id AND r.run_id=s.run_id)
    """)
    op.execute("RESET ROLE")
    op.drop_constraint(RUN_OFFER_KEY, "worker_run_seen", type_="primary", schema=WAKE)
    op.create_primary_key(RUN_OFFER_KEY, "worker_run_seen", ["owner_id", "run_id"], schema=WAKE)
    op.create_foreign_key(
        RUN_OFFER_FK,
        "worker_run_seen",
        "runs",
        ["owner_id", "run_id"],
        ["owner_id", "run_id"],
        source_schema=WAKE,
        referent_schema="runtime_private",
        ondelete="CASCADE",
    )

    op.execute(f"GRANT CREATE ON SCHEMA {WAKE} TO {OWNER}")
    op.execute(f"SET ROLE {OWNER}")
    scoped = _ACTIONABLE.format(
        app_filter=" AND (p_github_app_id IS NULL OR i.github_app_id=p_github_app_id)"
    )
    op.execute(f"""
        CREATE FUNCTION {WAKE}.has_actionable_work(p_github_app_id bigint) RETURNS boolean
        LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
        {scoped}
        $$
    """)
    op.execute(f"REVOKE ALL ON FUNCTION {WAKE}.has_actionable_work(bigint) FROM PUBLIC")
    op.execute(f"""
        CREATE OR REPLACE FUNCTION {WAKE}.has_actionable_work() RETURNS boolean
        LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
          SELECT {WAKE}.has_actionable_work(
            (SELECT github_app_id FROM {WAKE}.dispatch_control WHERE singleton))
        $$
    """)
    _patch_worker_functions(restore=False)
    op.execute("RESET ROLE")
    op.execute(f"REVOKE CREATE ON SCHEMA {WAKE} FROM {OWNER}")


def downgrade() -> None:
    op.execute(f"GRANT CREATE ON SCHEMA {WAKE} TO {OWNER}")
    op.execute(f"SET ROLE {OWNER}")
    _patch_worker_functions(restore=True)
    op.execute(f"""
        CREATE OR REPLACE FUNCTION {WAKE}.has_actionable_work() RETURNS boolean
        LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
        {_ACTIONABLE.format(app_filter="")}
        $$
    """)
    op.execute(f"DROP FUNCTION {WAKE}.has_actionable_work(bigint)")
    op.execute("""
        DELETE FROM wake_private.worker_run_seen s
        WHERE NOT EXISTS(SELECT 1 FROM wake_private.worker_lease l
                         WHERE l.wake_id=s.wake_id AND l.generation=s.lease_generation)
    """)
    op.execute("RESET ROLE")
    op.execute(f"REVOKE CREATE ON SCHEMA {WAKE} FROM {OWNER}")

    op.drop_constraint(RUN_OFFER_FK, "worker_run_seen", type_="foreignkey", schema=WAKE)
    op.drop_constraint(RUN_OFFER_KEY, "worker_run_seen", type_="primary", schema=WAKE)
    op.create_primary_key(
        RUN_OFFER_KEY,
        "worker_run_seen",
        ["wake_id", "lease_generation", "owner_id", "run_id"],
        schema=WAKE,
    )
    op.drop_column("worker_run_seen", "offered_at", schema=WAKE)
    op.execute(f"REVOKE SELECT (github_app_id) ON {WAKE}.dispatch_control FROM {OWNER}")
    op.drop_constraint("ck_wake_dispatch_app", "dispatch_control", type_="check", schema=WAKE)
    op.drop_column("dispatch_control", "github_app_id", schema=WAKE)
