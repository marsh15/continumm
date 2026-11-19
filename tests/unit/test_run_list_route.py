"""HTTP contract for the owner-scoped run list."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from continuum_api.app import create_app
from continuum_api.runtime import run_routes
from continuum_api.runtime.persistence import Principal, RunStatus
from continuum_api.runtime.run_queries import RunListResponse, RunSummaryResponse


def test_run_list_requires_authentication() -> None:
    with TestClient(create_app()) as client:
        response = client.get("/api/v1/runs")
    assert response.status_code == 401
    assert response.json()["code"] == "authentication_required"


def test_run_list_returns_bounded_private_summaries(monkeypatch: pytest.MonkeyPatch) -> None:
    principal = Principal(uuid4())
    seen: dict[str, object] = {}

    def fake_read(_engine: object, caller: Principal, *, limit: int) -> RunListResponse:
        seen.update(caller=caller, limit=limit)
        return RunListResponse(
            runs=[
                RunSummaryResponse(
                    run_id=uuid4(),
                    status=RunStatus.QUEUED,
                    created_at=datetime.now(UTC),
                    deadline_at=None,
                    repository="octo/project",
                    issue_number=None,
                )
            ]
        )

    monkeypatch.setattr(run_routes, "read_run_list", fake_read)
    application = create_app(principal_resolver=lambda _request: principal, runtime_engine=object())  # type: ignore[arg-type]
    with TestClient(application) as client:
        ok = client.get("/api/v1/runs", params={"limit": 5})
        too_many = client.get("/api/v1/runs", params={"limit": 101})
    assert ok.status_code == 200
    assert ok.headers["cache-control"] == "private, no-store"
    assert ok.json()["runs"][0]["repository"] == "octo/project"
    assert seen == {"caller": principal, "limit": 5}
    assert too_many.status_code == 422
