"""PostgreSQL proof for run-scoped activity dispatch and durable transitions."""

from __future__ import annotations

import asyncio
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from test_agent_loop import T22Database
from test_agent_loop import t22_database as t22_database

from continuum_api.runtime.activity_runner import (
    ActivityRunner,
    AdmittedRunNotFound,
    RunnerStopReason,
)
from continuum_api.runtime.leases import ExecutionLease, QueueService
from continuum_api.runtime.persistence import (
    Principal,
    ReplayPolicy,
    RunStatus,
    RuntimeRepository,
)
from continuum_api.runtime.transitions import TransitionService


def test_runner_claims_admitted_run_and_handler_persists_result(
    t22_database: T22Database,
) -> None:
    database = t22_database
    principal = Principal(uuid4())
    with database.admin_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO runtime_private.users (user_id, github_user_id) "
                "VALUES (:owner_id, :github_user_id)"
            ),
            {
                "owner_id": principal.account_id,
                "github_user_id": principal.account_id.int % 900_000_000 + 1,
            },
        )
    with database.runtime_engine.begin() as connection:
        repository = RuntimeRepository(connection, principal)
        admitted_run = repository.create_run()
        admitted_step = repository.create_step(admitted_run, "activity:admitted", "known_activity")
        admitted_job = repository.create_job(admitted_run, admitted_step)
    hidden_principal = Principal(uuid4())
    with database.admin_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO runtime_private.users (user_id, github_user_id) "
                "VALUES (:owner_id, :github_user_id)"
            ),
            {
                "owner_id": hidden_principal.account_id,
                "github_user_id": hidden_principal.account_id.int % 900_000_000 + 1,
            },
        )
    with database.runtime_engine.begin() as connection:
        hidden_repository = RuntimeRepository(connection, hidden_principal)
        hidden_run = hidden_repository.create_run()
        other_step = hidden_repository.create_step(hidden_run, "activity:other", "known_activity")
        other_job = hidden_repository.create_job(hidden_run, other_step)

    async def handle(lease: ExecutionLease) -> None:
        TransitionService(database.runtime_engine, principal).commit_result(
            lease=lease,
            result={"handled_run_id": str(lease.run_id)},
            target_run_status=RunStatus.NEEDS_ATTENTION,
        )

    runner = ActivityRunner(
        database.runtime_engine,
        principal,
        {"known_activity": handle},
        lease_owner="t34-integration-worker",
    )
    for unavailable_run in (uuid4(), hidden_run):
        try:
            asyncio.run(runner.run_admitted(unavailable_run, max_jobs=1, max_seconds=5))
        except AdmittedRunNotFound as error:
            assert error.code == "runtime_run_not_found"
        else:
            raise AssertionError("runner accepted a missing or cross-principal run")

    assert (
        QueueService(database.runtime_engine, principal).claim_one(
            "t34-wrong-run", run_id=hidden_run
        )
        is None
    )
    assert (
        QueueService(database.runtime_engine, principal).claim_one(
            "t34-missing-run", run_id=uuid4()
        )
        is None
    )
    receipt = asyncio.run(runner.run_admitted(admitted_run, max_jobs=1, max_seconds=5))

    assert receipt.run_id == admitted_run
    assert receipt.jobs_started == 1
    assert receipt.stop_reason is RunnerStopReason.JOB_LIMIT
    with database.admin_engine.connect() as connection:
        states = connection.execute(
            text(
                "SELECT job_id, status FROM runtime_private.jobs "
                "WHERE job_id IN (:admitted_job, :other_job)"
            ),
            {"admitted_job": admitted_job, "other_job": other_job},
        ).all()
        accepted = connection.execute(
            text(
                "SELECT payload, run_status FROM runtime_private.accepted_results "
                "WHERE owner_id=:owner_id AND run_id=:run_id AND job_id=:job_id"
            ),
            {
                "owner_id": principal.account_id,
                "run_id": admitted_run,
                "job_id": admitted_job,
            },
        ).one()
    assert {row.job_id: row.status for row in states} == {
        admitted_job: "succeeded",
        other_job: "queued",
    }
    assert accepted.payload == {"handled_run_id": str(admitted_run)}
    assert accepted.run_status == RunStatus.NEEDS_ATTENTION.value

    # The optional run filter leaves normal, unfiltered queue claiming intact.
    default_lease = QueueService(database.runtime_engine, hidden_principal).claim_one(
        "t34-default-claim-worker"
    )
    assert default_lease is not None
    assert default_lease.run_id == hidden_run
    TransitionService(database.runtime_engine, hidden_principal).commit_result(
        lease=default_lease,
        result={"handled_run_id": str(hidden_run)},
        target_run_status=RunStatus.NEEDS_ATTENTION,
    )


class _CodedError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _one_job_run(
    database: T22Database, activity: str, replay_policy: ReplayPolicy = ReplayPolicy.REPLAY_SAFE
) -> tuple[Principal, UUID]:
    principal = Principal(uuid4())
    with database.admin_engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO runtime_private.users (user_id, github_user_id) "
                "VALUES (:owner_id, :github_user_id)"
            ),
            {
                "owner_id": principal.account_id,
                "github_user_id": principal.account_id.int % 900_000_000 + 1,
            },
        )
    with database.runtime_engine.begin() as connection:
        repository = RuntimeRepository(connection, principal)
        run_id = repository.create_run()
        step_id = repository.create_step(run_id, f"activity:{activity}", activity)
        repository.create_job(run_id, step_id, replay_policy=replay_policy)
    return principal, run_id


def _run_failing_step(database: T22Database, principal: Principal, run_id: UUID, activity, code):
    calls = []

    async def fail(lease: ExecutionLease) -> None:
        calls.append(lease.generation)
        raise _CodedError(code)

    runner = ActivityRunner(
        database.runtime_engine, principal, {activity: fail}, lease_owner="failing-worker"
    )
    try:
        asyncio.run(runner.run_admitted(run_id, max_jobs=1, max_seconds=10))
    except _CodedError as error:
        assert error.code == code
    return calls


def _run_facts(database: T22Database, run_id: UUID):
    with database.admin_engine.connect() as connection:
        run = connection.execute(
            text(
                "SELECT run.status, job.status AS job_status, job.lease_owner, "
                "job.available_at - clock_timestamp() AS wait "
                "FROM runtime_private.runs AS run JOIN runtime_private.jobs AS job "
                "ON job.owner_id=run.owner_id AND job.run_id=run.run_id WHERE run.run_id=:run"
            ),
            {"run": run_id},
        ).one()
        reasons = (
            connection.execute(
                text(
                    "SELECT payload->>'reason_code' FROM runtime_private.events "
                    "WHERE run_id=:run AND payload ? 'reason_code' ORDER BY sequence"
                ),
                {"run": run_id},
            )
            .scalars()
            .all()
        )
    return run, list(reasons)


def _make_due(database: T22Database, run_id: UUID) -> None:
    with database.admin_engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE runtime_private.jobs SET available_at=clock_timestamp() WHERE run_id=:run"
            ),
            {"run": run_id},
        )


def test_permanent_handler_error_ends_the_run_and_releases_its_job(
    t22_database: T22Database,
) -> None:
    principal, run_id = _one_job_run(t22_database, "agent_turn")

    calls = _run_failing_step(t22_database, principal, run_id, "agent_turn", "agent_request_limit")
    again = _run_failing_step(t22_database, principal, run_id, "agent_turn", "agent_request_limit")

    run, reasons = _run_facts(t22_database, run_id)
    assert (calls, again) == ([1], [])
    assert (run.status, run.job_status, run.lease_owner) == ("failed", "failed", None)
    assert reasons == ["agent_request_limit"]


@pytest.mark.parametrize(
    ("activity", "final_status"),
    [("agent_turn", "failed"), ("publish_approved", "needs_attention")],
)
def test_temporary_handler_error_is_retried_three_times_then_stops(
    t22_database: T22Database, activity: str, final_status: str
) -> None:
    principal, run_id = _one_job_run(t22_database, activity)

    for expected_wait in (60, 300):
        assert _run_failing_step(
            t22_database, principal, run_id, activity, "github_api_unavailable"
        )
        run, _reasons = _run_facts(t22_database, run_id)
        assert (run.status, run.job_status) == ("running", "queued")
        assert expected_wait - 30 < run.wait.total_seconds() <= expected_wait
        # The delay is real: the job is not due yet.
        assert not _run_failing_step(
            t22_database, principal, run_id, activity, "github_api_unavailable"
        )
        _make_due(t22_database, run_id)
    assert _run_failing_step(t22_database, principal, run_id, activity, "github_api_unavailable")

    run, reasons = _run_facts(t22_database, run_id)
    assert (run.status, run.job_status) == (final_status, "failed")
    assert reasons == ["github_api_unavailable"] * 3


def test_unrepeatable_handler_error_goes_to_attention_after_one_attempt(
    t22_database: T22Database,
) -> None:
    principal, run_id = _one_job_run(
        t22_database, "source_preparation", ReplayPolicy.ATTENTION_ON_UNKNOWN
    )

    calls = _run_failing_step(
        t22_database, principal, run_id, "source_preparation", "source_fetch_unavailable"
    )

    run, _reasons = _run_facts(t22_database, run_id)
    assert calls == [1]
    assert (run.status, run.job_status) == ("needs_attention", "failed")


def test_handler_that_recorded_its_own_outcome_keeps_it(t22_database: T22Database) -> None:
    principal, run_id = _one_job_run(t22_database, "agent_turn")

    async def commit_then_fail(lease: ExecutionLease) -> None:
        TransitionService(t22_database.runtime_engine, principal).commit_result(
            lease=lease, result={"kept": True}, target_run_status=RunStatus.NEEDS_ATTENTION
        )
        raise _CodedError("agent_request_limit")

    runner = ActivityRunner(
        t22_database.runtime_engine,
        principal,
        {"agent_turn": commit_then_fail},
        lease_owner="late-failure-worker",
    )
    with pytest.raises(_CodedError):
        asyncio.run(runner.run_admitted(run_id, max_jobs=1, max_seconds=10))

    run, reasons = _run_facts(t22_database, run_id)
    assert (run.status, run.job_status) == ("needs_attention", "succeeded")
    assert reasons == []
