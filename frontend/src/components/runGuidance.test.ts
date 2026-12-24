import { describe, expect, it } from "vitest";
import type { RunEvent } from "../api/client";
import { latestReason, statusGuidance } from "./runGuidance";

function event(sequence: number, data: Record<string, unknown> = {}): RunEvent {
  return {
    event_id: `event-${sequence}`,
    run_id: "f48f3a9a-5f95-4efa-8a67-b6eecafc9120",
    sequence: String(sequence),
    type: "job.failed",
    occurred_at: "2026-10-12T08:01:00Z",
    data: data as RunEvent["data"],
  };
}

const reasonFor = (code: unknown) => latestReason("failed", [event(1, { reason_code: code })]);

describe("run guidance", () => {
  it.each([
    ["model allowance", ["agent_request_limit", "agent_input_budget_exceeded", "agent_output_budget_exceeded", "agent_model_budget_exceeded"]],
    ["context limit", ["agent_context_size_limit", "agent_context_continuation_limit"]],
    ["without changing any file", ["candidate_unchanged"]],
    ["base branch moved", ["approval_base_branch_moved"]],
    ["test sandbox was not available", ["workspace_prior_allocation_unresolved", "sandbox_slot_unavailable"]],
  ])("explains %s", (phrase, codes) => {
    for (const code of codes) expect(reasonFor(code)).toContain(phrase);
  });

  it("ignores unknown, inherited and malformed reason codes", () => {
    for (const code of ["something_else", "constructor", "__proto__", 7, null, undefined]) {
      expect(reasonFor(code)).toBeUndefined();
    }
  });

  it("uses the newest reason among the latest events only", () => {
    const limit = event(1, { reason_code: "agent_request_limit" });
    const sandbox = event(2, { reason_code: "sandbox_slot_unavailable" });
    expect(latestReason("running", [limit, sandbox])).toContain("test sandbox");
    expect(latestReason("running", [limit, ...[2, 3, 4, 5, 6].map((sequence) => event(sequence))])).toBeUndefined();
  });

  it("drops the reason once the run has moved past it", () => {
    const events = [event(1, { reason_code: "sandbox_slot_unavailable" })];
    expect(latestReason("waiting_approval", events)).toBeUndefined();
    expect(latestReason("succeeded", events)).toBeUndefined();
  });

  it("gives guidance only for statuses that need it", () => {
    expect(statusGuidance("needs_attention")).toContain("will not continue by itself");
    expect(statusGuidance("waiting_capacity")).toContain("capacity");
    expect(statusGuidance("waiting_credentials")).toBeUndefined();
    expect(statusGuidance("running")).toBeUndefined();
  });
});
