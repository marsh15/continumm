"""A failed commit check must say whether the repository or the service is at fault."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pytest
from fastapi import HTTPException

from continuum_api.repositories.preflight import RepositoryPreflightError
from continuum_api.runtime.persistence import Principal
from continuum_api.runtime.repository_routes import RepositoryOnboardingService

_REPOSITORY_ID = 7
_GITHUB_USER_ID = 11


class _Service(RepositoryOnboardingService):
    """Replace only the database reads and writes around the failed check."""

    saved: tuple[str, str] | None = None

    def _select_registration(self, registration_id: int) -> Any:
        return {
            "github_repository_id": _REPOSITORY_ID,
            "defaults_version": 1,
            "profile_id": "python-pytest",
            "profile_version": "1",
        }

    def _github_user_id(self) -> int:
        return _GITHUB_USER_ID

    def _save_check_error(
        self,
        registration_id: int,
        defaults_version: int,
        commit_sha: str,
        code: str,
        status: str,
    ) -> bool:
        self.saved = (code, status)
        return True


def _failed_check(code: str) -> tuple[int, str]:
    async def current(repository_id: int, github_user_id: int) -> Any:
        proof = SimpleNamespace(
            repository_id=repository_id,
            github_user_id=github_user_id,
            actor_can_write=True,
            app_can_access=True,
        )
        return SimpleNamespace(
            repository_id=repository_id, github_user_id=github_user_id, access_proof=proof
        )

    async def check(*_args: Any, **_kwargs: Any) -> Any:
        raise RepositoryPreflightError(code)

    service = _Service(
        cast(Any, None),
        Principal(UUID(int=1)),
        SimpleNamespace(current=current),
        cast(Any, SimpleNamespace(check=check)),
        cast(Any, None),
    )
    with pytest.raises(HTTPException) as raised:
        asyncio.run(service.check(1, "a" * 40))
    assert raised.value.detail == code
    assert service.saved is not None
    assert service.saved[0] == code
    return raised.value.status_code, service.saved[1]


@pytest.mark.parametrize(
    "code",
    [
        "repository_archived",
        "repository_file_limit",
        "repository_node_test_missing",
        "repository_not_found_or_inaccessible",
        "repository_python_dependency_version_mismatch",
        "repository_python_lock_missing",
        "repository_python_lock_unsupported",
        "repository_source_size_limit",
    ],
)
def test_repository_faults_are_ineligible_and_not_retryable(code: str) -> None:
    assert _failed_check(code) == (422, "ineligible")


@pytest.mark.parametrize(
    ("code", "http_status"),
    [
        ("repository_access_denied", 403),
        ("repository_actor_unavailable", 403),
        ("repository_authorization_unavailable", 503),
        ("repository_preflight_cache_corrupt", 503),
        ("repository_preflight_in_progress", 409),
        ("repository_preflight_rate_limited", 429),
        ("repository_preflight_reservation_lost", 503),
        ("repository_preflight_timeout", 503),
        ("repository_read_failed", 503),
        ("repository_read_rate_limited", 429),
        ("repository_read_transport", 503),
        ("repository_response_invalid", 503),
    ],
)
def test_service_faults_do_not_mark_the_repository_ineligible(code: str, http_status: int) -> None:
    assert _failed_check(code) == (http_status, "error")
