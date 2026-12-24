import type { RunEvent, RunSnapshot } from "../api/client";

const MODEL_ALLOWANCE = "The run used its model allowance.";
const CONTEXT_LIMIT = "The conversation grew past the context limit.";
const NO_SANDBOX = "A test sandbox was not available.";

const reasons = new Map<string, string>([
  ["agent_request_limit", MODEL_ALLOWANCE],
  ["agent_input_budget_exceeded", MODEL_ALLOWANCE],
  ["agent_output_budget_exceeded", MODEL_ALLOWANCE],
  ["agent_model_budget_exceeded", MODEL_ALLOWANCE],
  ["agent_context_size_limit", CONTEXT_LIMIT],
  ["agent_context_continuation_limit", CONTEXT_LIMIT],
  ["candidate_unchanged", "The model finished without changing any file."],
  ["approval_base_branch_moved", "The base branch moved while the run was working. Submit a new run."],
  ["workspace_prior_allocation_unresolved", NO_SANDBOX],
  ["sandbox_slot_unavailable", NO_SANDBOX],
]);

/** How far back a reason still describes what the run is doing now. */
export const RECENT_EVENTS = 5;

/** Waiting for credentials is explained by the form that resumes the run. */
export function statusGuidance(status: RunSnapshot["status"]): string | undefined {
  if (status === "needs_attention") {
    return "The run stopped and will not continue by itself. Review the unresolved effects below. You can cancel it and submit a new run.";
  }
  if (status === "waiting_capacity") {
    return "The run is paused because capacity was not available. If it does not resume, you can cancel it and submit a new run.";
  }
  return undefined;
}

/** `events` must be in sequence order and end with the newest one the run has. */
export function latestReason(status: RunSnapshot["status"], events: RunEvent[]): string | undefined {
  if (status === "succeeded" || status === "waiting_approval") return undefined;
  for (const { data } of events.slice(-RECENT_EVENTS).reverse()) {
    if ("reason_code" in data && typeof data.reason_code === "string") return reasons.get(data.reason_code);
  }
  return undefined;
}
