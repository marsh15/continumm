"""HTTP boundary of account deletion."""

from __future__ import annotations

from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from continuum_api.app import create_app
from continuum_api.runtime.persistence import Principal
from continuum_api.runtime.retention import DeletionReceipt, RetentionError

HEADERS = {"origin": "http://testserver", "x-csrf-token": "token"}


class _Service:
    def __init__(self, principal: Principal, error: str | None = None) -> None:
        self.principal = principal
        self.error = error
        self.calls = 0

    def delete_account(self) -> DeletionReceipt:
        self.calls += 1
        if self.error is not None:
            raise RetentionError(self.error)
        return DeletionReceipt("account", self.principal.account_id, True, "deleting", 2)


def _client(service: _Service, *, signed_in: bool = True, csrf: bool = True) -> TestClient:
    def factory(_request: object, principal: Principal) -> _Service:
        assert principal == service.principal
        return service

    return TestClient(
        create_app(
            principal_resolver=(lambda _request: service.principal) if signed_in else None,
            retention_service_factory=factory,  # type: ignore[arg-type]
            csrf_guard=lambda _request: csrf,
        )
    )


def test_account_deletion_acts_on_the_signed_in_account_and_reports_pending_cleanup() -> None:
    service = _Service(Principal(uuid4()))

    response = _client(service).delete("/api/v1/me", headers=HEADERS)

    assert response.status_code == 202
    assert response.headers["cache-control"] == "private, no-store"
    assert response.json() == {
        "scope": "account",
        "subject_id": str(service.principal.account_id),
        "accepted": True,
        "state": "deleting",
        "cleanup_pending": 2,
    }
    assert service.calls == 1


@pytest.mark.parametrize(
    ("signed_in", "csrf", "headers", "status"),
    [
        (False, True, HEADERS, 401),
        (True, False, HEADERS, 403),
        (True, True, {"origin": "http://testserver"}, 403),
        (True, True, {"x-csrf-token": "token"}, 403),
    ],
)
def test_account_deletion_is_refused_before_the_service_runs(
    signed_in: bool, csrf: bool, headers: dict[str, str], status: int
) -> None:
    service = _Service(Principal(uuid4()))

    response = _client(service, signed_in=signed_in, csrf=csrf).delete(
        "/api/v1/me", headers=headers
    )

    assert response.status_code == status
    assert service.calls == 0


def test_account_deletion_storage_failure_is_reported_without_details() -> None:
    service = _Service(Principal(uuid4()), error="secret_internal_code")

    response = _client(service).delete("/api/v1/me", headers=HEADERS)

    assert response.status_code == 503
    assert "secret_internal_code" not in response.text
