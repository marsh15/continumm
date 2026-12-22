"""Operator lists of uncertain work must load when there is something to show."""

from __future__ import annotations

from uuid import uuid4

from sqlalchemy import text
from test_agent_loop import T22Database, t22_database  # noqa: F401

from continuum_api.runtime.operator_actions import OperatorActionService


def test_operator_lists_unknown_effects_and_allocations(
    t22_database: T22Database,  # noqa: F811
) -> None:
    operation_id, allocation_id = uuid4(), uuid4()
    identity = {name: uuid4() for name in ("owner_id", "run_id", "step_id", "job_id", "attempt_id")}
    with t22_database.admin_engine.begin() as connection:
        # Only the listed rows matter here, so skip the run they would belong to.
        connection.execute(text("SET LOCAL session_replication_role=replica"))
        connection.execute(
            text(
                "INSERT INTO runtime_private.external_operations(operation_id,owner_id,run_id,"
                "step_id,job_id,generation,attempt_id,lease_owner,operation_key,request_sha256,"
                "request_metadata,status,dispatch_authorized_at) VALUES (:operation,:owner_id,"
                ":run_id,:step_id,:job_id,1,:attempt_id,'worker','effect',:digest,'{}','unknown',"
                "clock_timestamp())"
            ),
            {**identity, "operation": operation_id, "digest": b"d" * 32},
        )
        connection.execute(
            text(
                "INSERT INTO runtime_private.sandbox_allocations(allocation_id,owner_id,run_id,"
                "step_id,job_id,generation,attempt_id,lease_owner,logical_key,request_sha256,"
                "provider_name,provider_period_id,allocation_class,requested_seconds,vcpus,"
                "memory_mb,reserved_cpu_seconds,status,create_authorized_at) VALUES (:allocation,"
                ":owner_id,:run_id,:step_id,:job_id,1,:attempt_id,'worker','sandbox',:digest,"
                ":provider_name,'period','public',60,2,4096,120,'unknown',clock_timestamp())"
            ),
            {
                **identity,
                "allocation": allocation_id,
                "digest": b"d" * 32,
                "provider_name": f"continuum-{allocation_id.hex}",
            },
        )
    try:
        service = OperatorActionService(t22_database.admin_engine)
        effects = service.unknown_effects()
        assert [(item.effect_id, item.status) for item in effects] == [(operation_id, "unknown")]
        allocations = service.uncertain_allocations()
        assert [(item.allocation_id, item.status) for item in allocations] == [
            (allocation_id, "unknown")
        ]
    finally:
        with t22_database.admin_engine.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role=replica"))
            connection.execute(
                text("DELETE FROM runtime_private.external_operations WHERE operation_id=:id"),
                {"id": operation_id},
            )
            connection.execute(
                text("DELETE FROM runtime_private.sandbox_allocations WHERE allocation_id=:id"),
                {"id": allocation_id},
            )
