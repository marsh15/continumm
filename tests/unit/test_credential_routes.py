"""HTTP contract for saved provider credential creation and revocation."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import SecretStr

from continuum_api.app import create_app
from continuum_api.runtime.persistence import Principal

_HEADERS = {"origin": "https://app.example", "x-csrf-token": "csrf"}
_SECRET = "sk-test-secret-value-1234"


class _FakeService:
    def __init__(self) -> None:
        self.saved: list[tuple[str, str]] = []
        self.revoked: list[UUID] = []

    def save_credential(self, provider: str, secret: SecretStr) -> dict[str, Any]:
        self.saved.append((provider, secret.get_secret_value()))
        return {
            "credential_id": uuid4(),
            "provider": provider,
            "scope": "saved",
            "status": "active",
            "created_at": datetime.now(UTC),
            "expires_at": None,
        }

    def revoke_credential(self, credential_id: UUID) -> None:
        if credential_id.int == 0:
            raise HTTPException(404, "credential_not_found")
        self.revoked.append(credential_id)


def _client(service: _FakeService, *, csrf: bool = True) -> TestClient:
    application = create_app(
        principal_resolver=lambda _request: Principal(uuid4()),
        repository_onboarding_service_factory=lambda _request, _principal: service,
        csrf_guard=lambda _request: csrf,
    )
    return TestClient(application)


def test_save_credential_returns_metadata_without_the_secret() -> None:
    service = _FakeService()
    with _client(service) as client:
        response = client.post(
            "/api/v1/credentials",
            json={"provider": "openai", "secret": _SECRET, "saved_key_opt_in": True},
            headers=_HEADERS,
        )
    assert response.status_code == 200
    assert response.json()["provider"] == "openai"
    assert _SECRET not in response.text
    assert response.headers["cache-control"] == "private, no-store"
    assert service.saved == [("openai", _SECRET)]


def test_save_credential_requires_explicit_opt_in_and_csrf() -> None:
    service = _FakeService()
    with _client(service) as client:
        no_opt_in = client.post(
            "/api/v1/credentials",
            json={"provider": "openai", "secret": _SECRET, "saved_key_opt_in": False},
            headers=_HEADERS,
        )
        extra = client.post(
            "/api/v1/credentials",
            json={"provider": "openai", "secret": _SECRET, "saved_key_opt_in": True, "x": 1},
            headers=_HEADERS,
        )
        no_csrf = client.post(
            "/api/v1/credentials",
            json={"provider": "openai", "secret": _SECRET, "saved_key_opt_in": True},
            headers={"origin": "https://app.example"},
        )
    assert no_opt_in.status_code == 422
    assert extra.status_code == 422
    assert no_csrf.status_code == 403
    assert _SECRET not in no_opt_in.text + extra.text + no_csrf.text
    assert service.saved == []


def test_revoke_credential_is_csrf_protected_and_maps_not_found() -> None:
    service = _FakeService()
    credential_id = uuid4()
    with _client(service) as client:
        denied = client.delete(f"/api/v1/credentials/{credential_id}")
        ok = client.delete(f"/api/v1/credentials/{credential_id}", headers=_HEADERS)
        missing = client.delete(f"/api/v1/credentials/{UUID(int=0)}", headers=_HEADERS)
    assert denied.status_code == 403
    assert ok.status_code == 204
    assert service.revoked == [credential_id]
    assert missing.status_code == 404
    assert missing.json()["code"] == "not_found"
