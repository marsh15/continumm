"""Close expired deliveries and repair two operator lists.

Revision ID: 20261222_34
Revises: 20261129_33
"""

from __future__ import annotations

from alembic import op

revision = "20261222_34"
down_revision = "20261129_33"
branch_labels = None
depends_on = None

# A delivery without its body can never be processed. Left pending, it fails the
# worker's digest check and hides every newer delivery behind it.
_CLOSE_EXPIRED = """,
              consumed_at=COALESCE(inbox.consumed_at, clock_timestamp())"""

_SCRUB_SQL = """
        CREATE OR REPLACE FUNCTION runtime_private.retention_scrub_webhook_bodies(p_limit integer)
        RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
        DECLARE v_count integer;
        BEGIN
          IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100 THEN
            RAISE EXCEPTION 'retention_batch_limit_invalid' USING ERRCODE='22023';
          END IF;
          WITH due AS (
            SELECT github_app_id, delivery_id
            FROM webhook_private.github_delivery_inbox
            WHERE octet_length(raw_body)>0
              AND ((consumed_at IS NOT NULL AND
                    consumed_at <= clock_timestamp()-interval '24 hours')
                   OR received_at <= clock_timestamp()-interval '72 hours')
            ORDER BY received_at, github_app_id, delivery_id
            FOR UPDATE SKIP LOCKED LIMIT p_limit
          )
          UPDATE webhook_private.github_delivery_inbox AS inbox SET raw_body=''::bytea{consumed}
          FROM due WHERE inbox.github_app_id=due.github_app_id
            AND inbox.delivery_id=due.delivery_id;
          GET DIAGNOSTICS v_count = ROW_COUNT;
          RETURN v_count;
        END $$
"""

# RETURN QUERY rejects varchar columns where the function declares text.
_OPERATOR_LISTS = (
    """
        CREATE OR REPLACE FUNCTION operator_private.read_unknown_effects(p_limit integer)
        RETURNS TABLE(effect_id uuid, owner_id uuid, run_id uuid, status text,
                      created_at timestamptz, updated_at timestamptz)
        LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
        AS $function$
        BEGIN
            IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100 THEN
                RAISE EXCEPTION 'operator_limit_invalid' USING ERRCODE='22023';
            END IF;
            RETURN QUERY SELECT op.operation_id, op.owner_id, op.run_id, op.status{cast},
                                op.created_at, op.updated_at
                FROM runtime_private.external_operations AS op
                WHERE op.status IN ('unknown','conflict')
                ORDER BY op.updated_at, op.operation_id LIMIT p_limit;
        END;
        $function$
""",
    """
        CREATE OR REPLACE FUNCTION operator_private.read_unknown_allocations(p_limit integer)
        RETURNS TABLE(allocation_id uuid, owner_id uuid, run_id uuid, status text,
                      provider_name text, created_at timestamptz, last_observed_at timestamptz)
        LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog
        AS $function$
        BEGIN
            IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100 THEN
                RAISE EXCEPTION 'operator_limit_invalid' USING ERRCODE='22023';
            END IF;
            RETURN QUERY SELECT alloc.allocation_id, alloc.owner_id, alloc.run_id,
                                alloc.status{cast},
                                alloc.provider_name{cast}, alloc.created_at, alloc.last_observed_at
                FROM runtime_private.sandbox_allocations AS alloc
                WHERE alloc.status IN ('unknown','stop_unknown','destroy_unknown')
                ORDER BY alloc.updated_at, alloc.allocation_id LIMIT p_limit;
        END;
        $function$
""",
)


def _replace_functions(*, consumed: str, cast: str) -> None:
    op.execute(_SCRUB_SQL.format(consumed=consumed))
    for definition in _OPERATOR_LISTS:
        op.execute(definition.format(cast=cast))


def upgrade() -> None:
    _replace_functions(consumed=_CLOSE_EXPIRED, cast="::text")
    op.execute(
        "UPDATE webhook_private.github_delivery_inbox SET consumed_at=clock_timestamp() "
        "WHERE consumed_at IS NULL AND octet_length(raw_body)=0"
    )


def downgrade() -> None:
    _replace_functions(consumed="", cast="")
