"""Decide how one failed activity attempt ends, without exposing error details."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import timedelta

from continuum_api.runtime.persistence import ReplayPolicy, RunStatus
from continuum_api.runtime.scheduler import FailureClass

# Codes the console may show. Every other code stays in the stored event for operators.
PUBLIC_REASON_CODES = frozenset(
    {
        "agent_request_limit",
        "agent_input_budget_exceeded",
        "agent_output_budget_exceeded",
        "agent_model_budget_exceeded",
        "agent_context_size_limit",
        "agent_context_continuation_limit",
        "candidate_unchanged",
        "approval_base_branch_moved",
        "workspace_prior_allocation_unresolved",
        "sandbox_slot_unavailable",
    }
)

# Repeating the same step cannot change these answers, so the run ends at once.
_PERMANENT_CODES = frozenset(
    {
        "agent_request_limit",
        "agent_input_budget_exceeded",
        "agent_output_budget_exceeded",
        "agent_model_budget_exceeded",
        "agent_context_size_limit",
        "agent_context_continuation_limit",
        "candidate_unchanged",
        "approval_base_branch_moved",
    }
)

# The single sandbox slot is normally freed within one validation time limit.
_SANDBOX_CODES = frozenset({"workspace_prior_allocation_unresolved", "sandbox_slot_unavailable"})

_FIRST_RETRY = timedelta(seconds=60)
_LATER_RETRY = timedelta(seconds=300)
_CODE = re.compile(r"[a-z][a-z0-9_]{0,95}")


@dataclass(frozen=True, slots=True)
class ActivityFailure:
    failure_class: FailureClass
    reason_code: str | None
    retry_delay: timedelta | None
    exhausted_run_status: RunStatus


def classify_activity_failure(
    activity: str, replay_policy: ReplayPolicy, generation: int, error: Exception
) -> ActivityFailure:
    """Map a handler error to the bounded failure policy for its job.

    A replay-safe job gets a bounded number of delayed retries. Work whose
    outcome cannot be repeated safely goes straight to operator attention,
    unless the error itself states that nothing was sent (``repeatable``).
    """
    code = safe_reason_code(getattr(error, "code", None))
    repeatable = getattr(error, "repeatable", False) is True
    if replay_policy is not ReplayPolicy.REPLAY_SAFE and not repeatable:
        return ActivityFailure(FailureClass.UNKNOWN_EFFECT, code, None, RunStatus.NEEDS_ATTENTION)
    if code in _PERMANENT_CODES:
        return ActivityFailure(FailureClass.INVALID_INPUT, code, None, RunStatus.FAILED)
    slow = generation > 1 or code in _SANDBOX_CODES
    return ActivityFailure(
        FailureClass.TRANSIENT_READ,
        code,
        _LATER_RETRY if slow else _FIRST_RETRY,
        # An approved publication may already have written to GitHub.
        RunStatus.NEEDS_ATTENTION if activity == "publish_approved" else RunStatus.FAILED,
    )


def safe_reason_code(value: object) -> str | None:
    """Return a bounded code, or nothing when the value is not one."""
    return value if isinstance(value, str) and _CODE.fullmatch(value) else None
