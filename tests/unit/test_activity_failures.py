"""How a failed activity attempt ends, by job kind and error code."""

from __future__ import annotations

from datetime import timedelta

import pytest

from continuum_api.runtime.activity_failures import (
    PUBLIC_REASON_CODES,
    classify_activity_failure,
    safe_reason_code,
)
from continuum_api.runtime.persistence import ReplayPolicy, RunStatus
from continuum_api.runtime.publication_activity import PublicationReadUnavailable
from continuum_api.runtime.run_queries import EventData, project_event_data
from continuum_api.runtime.scheduler import FailureClass


class _Coded(RuntimeError):
    def __init__(self, code: object) -> None:
        self.code = code
        super().__init__("private detail")


@pytest.mark.parametrize(
    "code",
    ["agent_request_limit", "agent_model_budget_exceeded", "candidate_unchanged"],
)
def test_answers_that_cannot_change_end_the_run_at_once(code: str) -> None:
    failure = classify_activity_failure("agent_turn", ReplayPolicy.REPLAY_SAFE, 1, _Coded(code))

    assert failure.failure_class is FailureClass.INVALID_INPUT
    assert failure.reason_code == code
    assert failure.retry_delay is None


def test_other_errors_are_retried_with_a_growing_delay() -> None:
    error = _Coded("agent_persistence_unavailable")
    first = classify_activity_failure("agent_turn", ReplayPolicy.REPLAY_SAFE, 1, error)
    second = classify_activity_failure("agent_turn", ReplayPolicy.REPLAY_SAFE, 2, error)

    assert first.failure_class is second.failure_class is FailureClass.TRANSIENT_READ
    assert (first.retry_delay, second.retry_delay) == (
        timedelta(seconds=60),
        timedelta(seconds=300),
    )
    assert first.exhausted_run_status is RunStatus.FAILED


def test_busy_sandbox_waits_for_a_whole_validation_window() -> None:
    failure = classify_activity_failure(
        "candidate_validation", ReplayPolicy.REPLAY_SAFE, 1, _Coded("sandbox_slot_unavailable")
    )

    assert failure.failure_class is FailureClass.TRANSIENT_READ
    assert failure.retry_delay == timedelta(seconds=300)


def test_publication_and_unrepeatable_work_end_in_operator_attention() -> None:
    publication = classify_activity_failure(
        "publish_approved", ReplayPolicy.REPLAY_SAFE, 1, _Coded("github_api_unavailable")
    )
    unrepeatable = classify_activity_failure(
        "source_preparation", ReplayPolicy.ATTENTION_ON_UNKNOWN, 1, _Coded("agent_request_limit")
    )

    assert publication.exhausted_run_status is RunStatus.NEEDS_ATTENTION
    assert unrepeatable.failure_class is FailureClass.UNKNOWN_EFFECT


def test_error_that_proves_nothing_was_sent_may_be_retried() -> None:
    failure = classify_activity_failure(
        "publish_approved",
        ReplayPolicy.ATTENTION_ON_UNKNOWN,
        1,
        PublicationReadUnavailable("github_api_unavailable"),
    )

    assert failure.failure_class is FailureClass.TRANSIENT_READ
    assert failure.exhausted_run_status is RunStatus.NEEDS_ATTENTION


@pytest.mark.parametrize("value", [None, 7, "", "Token abc", "x" * 97, "line\nbreak", "code\n"])
def test_only_bounded_codes_are_kept(value: object) -> None:
    assert safe_reason_code(value) is None


def test_timeline_shows_known_reasons_and_hides_internal_ones() -> None:
    for code in PUBLIC_REASON_CODES:
        assert project_event_data({"reason_code": code}).reason_code == code
    assert project_event_data({"reason_code": "agent_persisted_request_corrupt"}) == EventData()
    assert project_event_data({"reason_code": None}) == EventData()
