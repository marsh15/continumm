"""Let the wake worker see overdue work and a sandbox slot nobody is using.

Revision ID: 20261223_35
Revises: 20261222_34
"""

from __future__ import annotations

from alembic import op

revision = "20261223_35"
down_revision = "20261222_34"
branch_labels = None
depends_on = None

SCHEMA = "runtime_private"
WAKE = "wake_private"
RUNTIME = "continuum_runtime"
OWNER = "continuum_wake_worker_owner"

_ACTIVE = (
    "('queued','running','waiting_approval','waiting_credentials',"
    "'waiting_capacity','needs_attention')"
)

# Runs whose content is also due stay with the retention drain, which erases it.
_EXPIRY_DUE_OWNERS = f"""
    CREATE FUNCTION {SCHEMA}.expiry_due_owners(p_limit integer)
    RETURNS TABLE(owner_id uuid)
    LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    BEGIN
      IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100 THEN
        RAISE EXCEPTION 'expiry_batch_limit_invalid' USING ERRCODE='22023';
      END IF;
      RETURN QUERY
      SELECT due.owner_id FROM (
        SELECT r.owner_id, r.deadline_at AS due_at FROM {SCHEMA}.runs AS r
          WHERE r.status IN {_ACTIVE} AND r.content_deleted_at IS NULL
            AND r.content_expires_at>clock_timestamp()
            AND r.deadline_at<=clock_timestamp()
        UNION ALL
        SELECT a.owner_id, a.expires_at AS due_at FROM {SCHEMA}.approvals AS a
          JOIN {SCHEMA}.runs AS r ON r.owner_id=a.owner_id AND r.run_id=a.run_id
          WHERE a.status IN ('pending','approved') AND a.expires_at<=clock_timestamp()
            AND r.status IN {_ACTIVE} AND r.content_deleted_at IS NULL
            AND r.content_expires_at>clock_timestamp()
      ) AS due
      JOIN {SCHEMA}.users AS u ON u.user_id=due.owner_id AND u.status='active'
      GROUP BY due.owner_id ORDER BY min(due.due_at), due.owner_id LIMIT p_limit;
    END $$
"""

# The slot is shared by every account, so its holder may belong to another owner.
# "orphaned" means no worker holds a live lease on the exact creating attempt.
_ACTIVE_SLOT = f"""
    CREATE FUNCTION {SCHEMA}.sandbox_active_slot()
    RETURNS TABLE(allocation_id uuid, owner_id uuid, orphaned boolean)
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
      SELECT alloc.allocation_id, alloc.owner_id, NOT EXISTS(
        SELECT 1 FROM {SCHEMA}.jobs AS j
        WHERE j.owner_id=alloc.owner_id AND j.run_id=alloc.run_id AND j.job_id=alloc.job_id
          AND j.generation=alloc.generation AND j.status='leased'
          AND j.lease_expires_at>clock_timestamp())
      FROM {SCHEMA}.sandbox_global_capacity AS capacity
      JOIN {SCHEMA}.sandbox_allocations AS alloc
        ON alloc.allocation_id=capacity.active_allocation_id
      WHERE capacity.capacity_id=1
    $$
"""


def _actionable(*, deadline: str, expiry: str) -> str:
    return f"""
        CREATE OR REPLACE FUNCTION {WAKE}.has_actionable_work(p_github_app_id bigint)
        RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT EXISTS(SELECT 1 FROM webhook_private.github_delivery_inbox i
                  WHERE i.consumed_at IS NULL
                    AND (p_github_app_id IS NULL OR i.github_app_id=p_github_app_id))
       OR EXISTS(SELECT 1 FROM runtime_private.jobs j
         JOIN runtime_private.runs r ON r.owner_id=j.owner_id AND r.run_id=j.run_id
         JOIN runtime_private.users u ON u.user_id=r.owner_id
         WHERE u.status='active' AND r.status IN ('queued','running'){deadline}
           AND ((j.status='queued' AND j.available_at<=clock_timestamp())
             OR (j.status='leased' AND j.lease_expires_at<=clock_timestamp())))
       OR EXISTS(SELECT 1 FROM wake_private.status_comment_candidates()){expiry}
        $$
    """


def _replace_actionable(definition: str) -> None:
    op.execute(f"GRANT CREATE ON SCHEMA {WAKE} TO {OWNER}")
    op.execute(f"SET ROLE {OWNER}")
    op.execute(definition)
    op.execute("RESET ROLE")
    op.execute(f"REVOKE CREATE ON SCHEMA {WAKE} FROM {OWNER}")


def upgrade() -> None:
    op.execute(_EXPIRY_DUE_OWNERS)
    op.execute(_ACTIVE_SLOT)
    for signature in ("expiry_due_owners(integer)", "sandbox_active_slot()"):
        op.execute(f"REVOKE ALL ON FUNCTION {SCHEMA}.{signature} FROM PUBLIC")
        op.execute(f"GRANT EXECUTE ON FUNCTION {SCHEMA}.{signature} TO {RUNTIME}")
    op.execute(f"GRANT EXECUTE ON FUNCTION {SCHEMA}.expiry_due_owners(integer) TO {OWNER}")
    op.execute(f"GRANT SELECT (deadline_at) ON {SCHEMA}.runs TO {OWNER}")
    # A job in an overdue run can never be claimed, so it must not keep waking the
    # worker. The overdue run itself is actionable until the worker expires it.
    _replace_actionable(
        _actionable(
            deadline="\n           AND (r.deadline_at IS NULL OR r.deadline_at>clock_timestamp())",
            expiry=f"\n       OR EXISTS(SELECT 1 FROM {SCHEMA}.expiry_due_owners(1))",
        )
    )


def downgrade() -> None:
    _replace_actionable(_actionable(deadline="", expiry=""))
    op.execute(f"REVOKE SELECT (deadline_at) ON {SCHEMA}.runs FROM {OWNER}")
    op.execute(f"DROP FUNCTION {SCHEMA}.sandbox_active_slot()")
    op.execute(f"DROP FUNCTION {SCHEMA}.expiry_due_owners(integer)")
