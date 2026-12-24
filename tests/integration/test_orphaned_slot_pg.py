"""PostgreSQL proof that an interrupted worker cannot keep the shared sandbox slot."""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from test_agent_loop import T22Database
from test_agent_loop import t22_database as t22_database
from test_sandbox_allocations import (
    _active_allocation,
    _digest,
    _expire_lease,
    _FakeProvider,
    _seed_new_lease,
    _seed_periods,
)

from continuum_api.runtime.cancellation import CancellationService
from continuum_api.runtime.external_attention import ExternalAttentionService
from continuum_api.runtime.persistence import Principal
from continuum_api.runtime.sandbox_allocations import SandboxAllocationStore
from continuum_api.sandbox.allocation_service import (
    SandboxAllocationService,
    SandboxAllocationServiceError,
)
from continuum_api.sandbox.contracts import SandboxObservation


def _user(database: T22Database) -> Principal:
    owner = uuid4()
    with database.admin_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO runtime_private.users (user_id, github_user_id) "
                "VALUES (:owner, :github)"
            ),
            {"owner": owner, "github": owner.int % 900_000_000 + 1},
        )
    return Principal(owner)


def _pending_cleanup(database: T22Database, owner: Principal, run_id: UUID) -> int:
    page = ExternalAttentionService(database.runtime_engine, owner).list_for_run(run_id)
    assert page is not None
    return len([effect for effect in page.effects if effect.kind == "cleanup_intent"])


def test_another_owner_can_free_a_slot_only_after_its_lease_ends(
    t22_database: T22Database,
) -> None:
    holder, waiter = _user(t22_database), _user(t22_database)
    lease = _seed_new_lease(t22_database.runtime_engine, holder, "orphan-slot")
    _seed_periods(t22_database.admin_engine)
    store = SandboxAllocationStore(t22_database.runtime_engine)
    provider = _FakeProvider()
    service = SandboxAllocationService(
        store,
        image=f"registry.example/continuum@sha256:{'a' * 64}",
        provider_period_id="period-a",
        provider_factory=lambda limits: provider,  # type: ignore[arg-type, return-value]
    )
    asyncio.run(service.ensure_slot_available(waiter))

    reserved = store.reserve(
        holder, lease, "python:main", _digest("orphan"), "period-a", "public", 100
    )
    assert store.authorize_create(holder, lease, reserved.allocation_id)
    provider.name = reserved.provider_name
    provider.observation = SandboxObservation(
        reserved.provider_name, "running", "session-1", "running"
    )
    store.record_observation(holder, reserved.allocation_id, provider.observation, "period-a")
    slot = store.active_slot(waiter)
    assert slot is not None
    assert (slot.allocation_id, slot.owner_id, slot.orphaned) == (
        reserved.allocation_id,
        holder.account_id,
        False,
    )
    # A live worker still owns the sandbox, so it is neither observed nor stopped.
    with pytest.raises(SandboxAllocationServiceError, match="sandbox_slot_unavailable"):
        asyncio.run(service.ensure_slot_available(waiter))
    assert provider.observe_calls == 0

    _expire_lease(t22_database.admin_engine, lease)
    assert (slot := store.active_slot(waiter)) is not None and slot.orphaned
    CancellationService(t22_database.runtime_engine, holder).cancel(lease.run_id)
    assert _pending_cleanup(t22_database, holder, lease.run_id) == 1
    provider.observation = SandboxObservation(
        reserved.provider_name, "stopped", "session-1", "stopped"
    )
    asyncio.run(service.ensure_slot_available(waiter))

    assert _active_allocation(t22_database.admin_engine) is None
    assert store.get_for_observation(holder, reserved.allocation_id).status == "stopped"
    assert _pending_cleanup(t22_database, holder, lease.run_id) == 0
