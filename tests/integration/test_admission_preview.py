"""Prove the console preview protects the admitted repository revision."""

from __future__ import annotations

import os
import secrets
from dataclasses import replace
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from test_admission import (
    DATABASE_NAME,
    RUNTIME_ROLE,
    SyntheticGitHub,
    _assert_postgres_17,
    _cleanup_database,
    _reset_database,
    _role_url,
    _run_migration,
    _seed_owners,
)

from continuum_api.app import create_app
from continuum_api.credentials import CredentialCipher, CredentialProvider, CredentialScope
from continuum_api.runtime.admission import AdmissionService
from continuum_api.runtime.persistence import Principal
from continuum_api.runtime.provider_credentials import CredentialService


class _MovableGitHub(SyntheticGitHub):
    revision = "a" * 40

    async def current(self, repository_id, github_user_id):
        facts = await super().current(repository_id, github_user_id)
        return replace(facts, base_commit_sha=self.revision)


def test_admission_preview_rejects_stale_defaults_and_revision_and_allows_replay(monkeypatch):
    database_url = os.environ.get("CONTINUUM_T36_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("set CONTINUUM_T36_TEST_DATABASE_URL to disposable loopback PostgreSQL 17")
    url = make_url(database_url)
    if url.host not in {"127.0.0.1", "localhost", "::1"} or url.database != DATABASE_NAME:
        pytest.fail(f"T36 requires the dedicated loopback database {DATABASE_NAME}")
    admin = create_engine(url.set(drivername="postgresql+psycopg"), hide_parameters=True)
    runtime_password = secrets.token_urlsafe(32)
    runtime = create_engine(_role_url(url, RUNTIME_ROLE, runtime_password), hide_parameters=True)
    migration_applied = False
    try:
        _assert_postgres_17(admin)
        _reset_database(admin, runtime_password)
        _run_migration("upgrade", "head", database_url)
        migration_applied = True
        owner, other = _seed_owners(admin, 2)
        principal = Principal(owner["owner"])
        github = _MovableGitHub()
        credentials = CredentialService(
            runtime, principal, CredentialCipher("test", {"test": b"k" * 32})
        )
        service = AdmissionService(runtime, principal, github, credentials, enabled=True)
        monkeypatch.setattr(
            "continuum_api.runtime.admission_routes.get_settings",
            lambda: type("SettingsStub", (), {"enable_public_admission": True})(),
        )
        app = create_app(
            principal_resolver=lambda _request: principal,
            admission_service_factory=lambda _request, _principal: service,
            csrf_guard=lambda _request: True,
            runtime_engine=runtime,
        )
        headers = {
            "Origin": "https://console.example",
            "X-CSRF-Token": "valid",
            "Idempotency-Key": "preview-test-idempotency-key",
        }
        source = {
            "kind": "free_text",
            "registration_id": owner["registration_id"],
            "request_id": str(uuid4()),
            "task": "Fix the bounded task.",
            "use_run_scoped_key": True,
        }
        preview_path = f"/api/v1/runs/admission/preview?registration_id={owner['registration_id']}"
        with TestClient(app) as client:
            other_path = (
                f"/api/v1/runs/admission/preview?registration_id={other['registration_id']}"
            )
            assert client.get(other_path).status_code == 404
            response = client.get(preview_path)
            assert response.status_code == 200
            assert response.headers["Cache-Control"] == "private, no-store"
            initial = response.json()
            assert initial["source_sha"] == "a" * 40
            assert initial["base_branch"] == "main"
            assert initial["provider"] == "openai"
            assert initial["test_command"] == "python -P -S -m pytest -q"
            assert initial["limits"]["active_days"] == 7
            assert initial["limits"]["retention_days_after_completion"] == 7

            default_key = credentials.save(
                CredentialProvider.OPENAI,
                SecretStr("synthetic-saved-default"),
                scope=CredentialScope.SAVED,
                saved_key_opt_in=True,
            )
            with admin.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE runtime_private.repository_registrations "
                        "SET defaults_version=defaults_version+1, credential_id=:credential "
                        "WHERE registration_id=:id"
                    ),
                    {"id": owner["registration_id"], "credential": default_key.credential_id},
                )
            stale = client.post(
                "/api/v1/runs",
                headers=headers,
                json={"source": source, "preview_digest": initial["preview_digest"]},
            )
            assert stale.status_code == 409
            assert stale.json()["code"] == "admission_preview_stale"
            updated_defaults = client.get(preview_path).json()
            assert updated_defaults["preview_digest"] != initial["preview_digest"]

            github.revision = "d" * 40
            with admin.begin() as connection:
                connection.execute(
                    text(
                        "UPDATE runtime_private.repository_registrations "
                        "SET checked_sha=CAST(:sha AS text), "
                        "eligibility_receipt=jsonb_set(eligibility_receipt, '{commit_sha}', "
                        "to_jsonb(CAST(:sha AS text))) WHERE registration_id=:id"
                    ),
                    {"id": owner["registration_id"], "sha": github.revision},
                )
            stale = client.post(
                "/api/v1/runs",
                headers=headers,
                json={"source": source, "preview_digest": updated_defaults["preview_digest"]},
            )
            assert stale.status_code == 409
            assert stale.json()["code"] == "admission_preview_stale"
            with admin.connect() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM runtime_private.runs")
                    ).scalar_one()
                    == 0
                )

            updated = client.get(preview_path).json()
            body = {"source": source, "preview_digest": updated["preview_digest"]}
            admitted = client.post("/api/v1/runs", headers=headers, json=body)
            assert admitted.status_code == 202
            assert admitted.json()["source_sha"] == "d" * 40
            assert admitted.json()["status"] == "waiting_credentials"
            assert admitted.json()["credential_id"] is None
            assert admitted.json()["replayed"] is False

            github.revision = "e" * 40
            calls = github.calls
            replay = client.post("/api/v1/runs", headers=headers, json=body)
            assert replay.status_code == 202
            assert replay.json()["run_id"] == admitted.json()["run_id"]
            assert replay.json()["replayed"] is True
            changed_body = {**body, "preview_digest": initial["preview_digest"]}
            conflict = client.post("/api/v1/runs", headers=headers, json=changed_body)
            assert conflict.status_code == 409
            assert conflict.json()["code"] == "idempotency_key_conflict"
            assert github.calls == calls
    finally:
        runtime.dispose()
        try:
            if migration_applied:
                _run_migration("downgrade", "base", database_url)
        finally:
            _cleanup_database(admin)
            admin.dispose()
