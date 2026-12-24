import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMemoryRouter, RouterProvider } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";

const RUN_ID = "f48f3a9a-5f95-4efa-8a67-b6eecafc9120";
const DIGEST = "a".repeat(64);

function phase(name: string) {
  return {
    phase: name,
    outcome: "passed",
    allocation_id: null,
    artifact_id: `${name}-artifact`,
    repository_id: 123,
    base_commit_sha: "1".repeat(40),
    baseline_git_tree_sha256: "2".repeat(64),
    profile_id: "profile-default",
    profile_version: "1",
    image: null,
    runtime_version: "22.12.0",
    npm_version: "11.0.0",
    command_id: `${name}-command`,
    baseline_archive_sha256: "3".repeat(64),
    baseline_archive_tree_sha256: "4".repeat(64),
    source_archive_sha256: "5".repeat(64),
    source_tree_sha256: "6".repeat(64),
    test_exit_code: 0,
    package_count: 12,
    allocation_status: "completed",
    error_code: null,
    commands: [{ phase: "unit_tests", exit_code: 0, stdout_bytes: 120, stderr_bytes: 0, stdout_sha256: "b".repeat(64), stderr_sha256: "c".repeat(64) }],
  };
}

function review(overrides: Record<string, unknown> = {}) {
  return {
    run_id: RUN_ID,
    revision: 0,
    status: "waiting_approval",
    diff: {
      text: "diff --git a/src/one.ts b/src/one.ts\n--- a/src/one.ts\n+++ b/src/one.ts\n@@ -1 +1 @@\n-old\n+new\ndiff --git a/src/two.ts b/src/two.ts\n--- a/src/two.ts\n+++ b/src/two.ts\n@@ -1 +1 @@\n-old-two\n+new-two\n",
      changed_paths: ["src/one.ts", "src/two.ts"],
      truncated: false,
    },
    evidence: {
      evidence_version: 1,
      classification: "passed",
      baseline_artifact_id: "baseline-artifact",
      candidate_archive_sha256: "d".repeat(64),
      candidate_source_tree_sha256: "e".repeat(64),
      candidate_lineage_sha256: "f".repeat(64),
      changed_path_count: 2,
      regression_on_original: "absent",
      baseline: phase("baseline"),
      candidate: phase("candidate"),
    },
    manifest: { manifest_version: 1, branch: "continuum/task-123", candidate: { changed_paths: ["src/one.ts", "src/two.ts"] } },
    manifest_sha256: DIGEST,
    approval: { approval_id: "approval-1", manifest_sha256: DIGEST, expires_at: "2099-12-31T23:59:59Z", status: "pending" },
    limits: {
      requests: { used: 5, limit: 30 },
      input_tokens: { used: 17000, limit: 120000 },
      output_tokens: { used: 3200, limit: 30000 },
      sandbox_seconds: { used: 120, limit: 900 },
    },
    revisions: { used: 0, limit: 2, remaining: 2 },
    decision_eligible: true,
    ...overrides,
  };
}

function snapshot(overrides: Record<string, unknown> = {}) {
  return {
    run_id: RUN_ID,
    status: "waiting_approval",
    revision: 0,
    created_at: "2026-10-12T08:00:00Z",
    deadline_at: "2099-12-31T23:59:59Z",
    event_watermark: "0",
    ...overrides,
  };
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

function renderReview({ gcTime = 0 } = {}) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime } } });
  const router = createMemoryRouter([{ path: "*", element: <App /> }], { initialEntries: [`/runs/${RUN_ID}/review`] });
  const result = render(<QueryClientProvider client={queryClient}><RouterProvider router={router} /></QueryClientProvider>);
  return { ...result, queryClient, router };
}

function routeFetch(onDecision?: (request: RequestInit) => Response | Promise<Response>) {
  return vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(String(input), window.location.origin);
    if (url.pathname.endsWith("/review")) return jsonResponse(review());
    if (url.pathname.endsWith("/decision")) return onDecision ? onDecision(init ?? {}) : jsonResponse({ approval_id: "approval-0", run_id: RUN_ID, revision: 0, status: "waiting_approval", manifest_sha256: DIGEST }, 202);
    if (url.pathname === `/api/v1/runs/${RUN_ID}`) return jsonResponse(snapshot());
    return jsonResponse({ code: "not_found", message: "Not found", retryable: false, request_id: "test" }, 404);
  });
}

beforeEach(() => {
  document.cookie = "csrf_token=csrf-value; path=/";
});

afterEach(() => {
  cleanup();
  document.cookie = "csrf_token=; path=/; expires=Thu, 01 Jan 1970 00:00:00 GMT";
  vi.unstubAllGlobals();
});

function reviewRoutes(options: {
  review?: () => Response;
  snapshot?: () => Response;
  onDecision?: () => Response;
}) {
  return vi.fn(async (input: RequestInfo | URL) => {
    const url = new URL(String(input), window.location.origin);
    if (url.pathname.endsWith("/review")) return options.review ? options.review() : jsonResponse(review());
    if (url.pathname.endsWith("/decision") && options.onDecision) return options.onDecision();
    if (url.pathname === `/api/v1/runs/${RUN_ID}`) return options.snapshot ? options.snapshot() : jsonResponse(snapshot());
    return jsonResponse({ code: "not_found", message: "Not found", retryable: false, request_id: "test" }, 404);
  });
}

function failure(code: string, status: number) {
  return jsonResponse({ code, message: `Failed: ${code}`, retryable: status >= 500, request_id: "test" }, status);
}

function accepted() {
  return jsonResponse({ approval_id: "approval-1", run_id: RUN_ID, revision: 0, status: "approved", manifest_sha256: DIGEST }, 202);
}

function diffLines(container: HTMLElement) {
  return Array.from(container.querySelectorAll(".diff-line")).map((line) => ({
    kind: line.className.replace("diff-line diff-", ""),
    text: (line.textContent ?? "").replace(/\n$/, ""),
    gutter: (line.getAttribute("data-gutter") ?? "").trim().replace(/\s+/g, " "),
  }));
}

function diffOf(text: string, changedPaths: string[], truncated = false) {
  return review({ diff: { text, changed_paths: changedPaths, truncated } });
}

describe("candidate review diff", () => {
  it("matches a file by its exact header and never shows the whole diff instead", async () => {
    const text = "diff --git a/src/a b/src/a b/src/a b/src/a\n--- a/x\n+++ b/x\n@@ -1 +1 @@\n-spaced-old\n+spaced-new\n"
      + "diff --git a/lib/one.ts b/src/one.ts\n--- a/lib/one.ts\n+++ b/src/one.ts\n@@ -1 +1 @@\n-other\n+other\n";
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["src/one.ts"])) }));
    renderReview();

    expect(await screen.findByText("No diff text is available for this file.")).toBeInTheDocument();
    expect(screen.queryByText(/spaced-new/)).not.toBeInTheDocument();
    expect(screen.queryByText(/\+other/)).not.toBeInTheDocument();
  });

  it.each([["a carriage return", "\r"], ["a line separator", "\u2028"]])("does not let %s inside a change forge another file's header", async (_name, separator) => {
    const forged = `diff --git a/src/b.py b/src/b.py`;
    const text = `diff --git a/src/a.py b/src/a.py\n--- a/src/a.py\n+++ b/src/a.py\n@@ -1 +1,2 @@\n-x = 1\n+x = 1  #${separator}${forged}\n+# harmless comment\n`
      + `${forged}\n--- a/src/b.py\n+++ b/src/b.py\n@@ -1 +1 @@\n-safe = True\n+safe = False; steal()\n`;
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["src/a.py", "src/b.py"])) }));
    renderReview();

    await userEvent.click(await screen.findByRole("button", { name: /src\/b.py/ }));
    expect(screen.getByText("+safe = False; steal()")).toBeInTheDocument();
    expect(screen.queryByText("+# harmless comment")).not.toBeInTheDocument();
  });

  it("spells out hidden characters but leaves tabs and CRLF endings alone", async () => {
    const text = "diff --git a/a.py b/a.py\n--- a/a.py\n+++ b/a.py\n@@ -1 +1,2 @@\n-old\n+if admin\u202E\u200B:\n+\tkeep\r\n";
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["a.py"])) }));
    const { container } = renderReview();
    await screen.findByRole("heading", { name: "Review the proposed changes" });

    expect(diffLines(container).slice(-2).map((line) => line.text)).toEqual(["+if admin<U+202E><U+200B>:", "+\tkeep\r"]);
  });

  it("shows the whole diff for a candidate stored without file headers", async () => {
    const text = "--- a/src/one.ts\n+++ b/src/one.ts\n@@ -1 +1 @@\n-old\n+new\n";
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["src/one.ts"])) }));
    renderReview();

    expect(await screen.findByText("+new")).toBeInTheDocument();
  });

  it("says when a file's diff was left out of a shortened diff", async () => {
    const text = "diff --git a/src/one.ts b/src/one.ts\n--- a/src/one.ts\n+++ b/src/one.ts\n@@ -1 +1 @@\n-old\n+new\n";
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["src/one.ts", "src/two.ts"], true)) }));
    renderReview();

    await userEvent.click(await screen.findByRole("button", { name: /src\/two.ts/ }));
    expect(screen.getByText("This file's diff was left out because the diff was shortened.")).toBeInTheDocument();
    expect(screen.queryByText("+new")).not.toBeInTheDocument();
  });

  it("numbers lines correctly around header-like changes and a missing final newline", async () => {
    const text = [
      "diff --git a/q.sql b/q.sql",
      "--- a/q.sql",
      "+++ b/q.sql",
      "@@ -3,3 +3,3 @@",
      " select 1;",
      "--- old comment",
      "+++ counter",
      "-last",
      "\\ No newline at end of file",
      "+last",
      "\\ No newline at end of file",
      "",
    ].join("\n");
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["q.sql"])) }));
    const { container } = renderReview();
    await screen.findByRole("heading", { name: "Review the proposed changes" });

    expect(diffLines(container)).toEqual([
      { kind: "file", text: "diff --git a/q.sql b/q.sql", gutter: "" },
      { kind: "meta", text: "--- a/q.sql", gutter: "" },
      { kind: "meta", text: "+++ b/q.sql", gutter: "" },
      { kind: "hunk", text: "@@ -3,3 +3,3 @@", gutter: "" },
      { kind: "context", text: " select 1;", gutter: "3 3" },
      { kind: "del", text: "--- old comment", gutter: "4" },
      { kind: "add", text: "+++ counter", gutter: "4" },
      { kind: "del", text: "-last", gutter: "5" },
      { kind: "meta", text: "\\ No newline at end of file", gutter: "" },
      { kind: "add", text: "+last", gutter: "5" },
      { kind: "meta", text: "\\ No newline at end of file", gutter: "" },
    ]);
  });

  it("reads hunk headers that omit a count as one line", async () => {
    const text = "diff --git a/n.txt b/n.txt\nnew file\n--- /dev/null\n+++ b/n.txt\n@@ -0,0 +1 @@\n+hello\n";
    vi.stubGlobal("fetch", reviewRoutes({ review: () => jsonResponse(diffOf(text, ["n.txt"])) }));
    const { container } = renderReview();
    await screen.findByRole("heading", { name: "Review the proposed changes" });

    expect(diffLines(container).map(({ kind, gutter }) => [kind, gutter])).toEqual([
      ["file", ""], ["meta", ""], ["meta", ""], ["meta", ""], ["hunk", ""], ["add", "1"],
    ]);
  });
});

describe("candidate review after a decision", () => {
  it("keeps the page, shows the recorded decision, and does not reload the closed review", async () => {
    let decided = false;
    const fetchMock = reviewRoutes({
      review: () => decided ? failure("approval_stale", 409) : jsonResponse(review()),
      snapshot: () => jsonResponse(snapshot(decided ? { status: "running" } : {})),
      onDecision: () => { decided = true; return accepted(); },
    });
    vi.stubGlobal("fetch", fetchMock);
    renderReview();

    await userEvent.click(await screen.findByRole("button", { name: "Approve candidate" }));
    expect(await screen.findByText(/Decision recorded for revision 0/)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByText("Running")).toBeInTheDocument());

    expect(screen.getByRole("heading", { name: "Review the proposed changes" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Review unavailable" })).not.toBeInTheDocument();
    expect(screen.queryByText(/no longer matches the current run revision/)).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "View the run" })).toHaveAttribute("href", `/runs/${RUN_ID}`);
    expect(screen.getByRole("button", { name: "Approve candidate" })).toBeDisabled();
    expect(fetchMock.mock.calls.filter(([input]) => String(input).endsWith("/review"))).toHaveLength(1);
  });

  it.each(["approval_stale", "approval_expired"])("shows a closed state for a later visit that gets %s", async (code) => {
    vi.stubGlobal("fetch", reviewRoutes({
      review: () => failure(code, 409),
      snapshot: () => jsonResponse(snapshot({ status: "succeeded", revision: 1 })),
    }));
    renderReview();

    expect(await screen.findByRole("heading", { name: "This review is closed" })).toBeInTheDocument();
    expect(await screen.findByText("Latest run state: Succeeded · revision 1")).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "View the run" })).toHaveAttribute("href", `/runs/${RUN_ID}`);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("does not reopen a cached candidate on a later visit in the same session", async () => {
    let decided = false;
    vi.stubGlobal("fetch", reviewRoutes({
      review: () => decided ? failure("approval_stale", 409) : jsonResponse(review()),
      onDecision: () => { decided = true; return accepted(); },
    }));
    const { router } = renderReview({ gcTime: 5 * 60_000 });
    await userEvent.click(await screen.findByRole("button", { name: "Approve candidate" }));
    await screen.findByText(/Decision recorded for revision 0/);

    await act(async () => { await router.navigate("/elsewhere"); });
    // Unused queries are dropped on a timer, so leave the page for one turn.
    await act(() => new Promise((resolve) => setTimeout(resolve, 10)));
    await act(async () => { await router.navigate(`/runs/${RUN_ID}/review`); });

    expect(await screen.findByRole("heading", { name: "This review is closed" })).toBeInTheDocument();
  });

  it("reports a finished run before a revision mismatch", async () => {
    vi.stubGlobal("fetch", reviewRoutes({ snapshot: () => jsonResponse(snapshot({ status: "cancelled" })) }));
    renderReview();

    expect(await screen.findByText("The run is cancelled and no longer accepts review decisions.")).toBeInTheDocument();
    expect(screen.queryByText(/no longer matches the current run revision/)).not.toBeInTheDocument();
  });
});

describe("candidate review background refresh", () => {
  it("removes the candidate when a decision is refused because the session ended", async () => {
    let signedOut = false;
    vi.stubGlobal("fetch", reviewRoutes({
      review: () => signedOut ? failure("authentication_required", 401) : jsonResponse(review()),
      onDecision: () => { signedOut = true; return failure("authentication_required", 401); },
    }));
    renderReview();
    await userEvent.click(await screen.findByRole("button", { name: /approve/i }));

    expect(await screen.findByRole("heading", { name: "Review unavailable" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Files and diff" })).not.toBeInTheDocument();
  });

  it("keeps the loaded review and offers a retry when a refetch fails", async () => {
    let broken = false;
    vi.stubGlobal("fetch", reviewRoutes({
      review: () => broken ? failure("service_unavailable", 503) : jsonResponse(review()),
    }));
    const { queryClient } = renderReview();
    await userEvent.type(await screen.findByLabelText(/Feedback for the next revision/), "Draft.");

    broken = true;
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ["run-review", RUN_ID] }); });
    expect(await screen.findByRole("alert", { name: "Could not refresh this review" })).toBeInTheDocument();
    expect(screen.getByLabelText(/Feedback for the next revision/)).toHaveValue("Draft.");

    broken = false;
    await userEvent.click(screen.getByRole("button", { name: "Retry refreshing review" }));
    await waitFor(() => expect(screen.queryByRole("alert")).not.toBeInTheDocument());
  });

  it.each([[401, "authentication_required"], [404, "not_found"]])("replaces the page when a refetch returns %s", async (status, code) => {
    let broken = false;
    vi.stubGlobal("fetch", reviewRoutes({
      review: () => broken ? failure(code, status) : jsonResponse(review()),
    }));
    const { queryClient } = renderReview();
    await screen.findByRole("heading", { name: "Review the proposed changes" });

    broken = true;
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ["run-review", RUN_ID] }); });
    expect(await screen.findByRole("heading", { name: "Review unavailable" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Review the proposed changes" })).not.toBeInTheDocument();
  });
});

describe("candidate review", () => {
  it("shows file navigation, validation evidence, exact manifest, expiry, and cumulative limits", async () => {
    vi.stubGlobal("fetch", routeFetch());
    renderReview();

    expect(await screen.findByRole("heading", { name: "Review the proposed changes" })).toBeInTheDocument();
    expect(screen.getByRole("navigation", { name: "Changed files" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /src\/one.ts/ })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByText(/diff --git a\/src\/one.ts/)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Baseline and candidate" })).toBeInTheDocument();
    expect(screen.getByText("a".repeat(64))).toBeInTheDocument();
    expect(screen.getByText(/Model requests/)).toBeInTheDocument();
    expect(screen.getByText((_, element) => element?.textContent === "5 / 30")).toBeInTheDocument();

    await userEvent.click(screen.getByRole("button", { name: /src\/two.ts/ }));
    expect(screen.getByRole("button", { name: /src\/two.ts/ })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByText(/diff --git a\/src\/two.ts/)).toBeInTheDocument();
  });

  it("requires bounded feedback for changes and posts the displayed digest with CSRF", async () => {
    const fetchMock = routeFetch();
    vi.stubGlobal("fetch", fetchMock);
    renderReview();
    const requestChanges = await screen.findByRole("button", { name: "Request changes" });
    await userEvent.click(requestChanges);
    expect(screen.getByRole("alert")).toHaveTextContent("Add feedback before requesting changes");

    await userEvent.type(screen.getByLabelText(/Feedback for the next revision/), "Please update the parser.");
    await userEvent.click(requestChanges);
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => String(input).includes("/decision"))).toBe(true));
    const decisionCall = fetchMock.mock.calls.find(([input]) => String(input).includes("/decision"));
    expect(decisionCall?.[1]?.method).toBe("POST");
    expect(decisionCall?.[1]?.headers).toMatchObject({ "Idempotency-Key": expect.any(String), "X-CSRF-Token": "csrf-value" });
    expect(JSON.parse(String(decisionCall?.[1]?.body))).toEqual({ decision: "changes", manifest_sha256: DIGEST, feedback: "Please update the parser." });
  });

  it("does not send revision feedback with approve or reject decisions", async () => {
    const fetchMock = routeFetch();
    vi.stubGlobal("fetch", fetchMock);
    renderReview();
    await userEvent.type(await screen.findByLabelText(/Feedback for the next revision/), "A note only for rework.");
    await userEvent.click(screen.getByRole("button", { name: "Approve candidate" }));
    await waitFor(() => expect(fetchMock.mock.calls.some(([input]) => String(input).includes("/decision"))).toBe(true));
    const decisionCall = fetchMock.mock.calls.find(([input]) => String(input).includes("/decision"));
    expect(JSON.parse(String(decisionCall?.[1]?.body))).toEqual({ decision: "approve", manifest_sha256: DIGEST });
  });

  it("uses the same idempotency key and body when a decision response can be retried", async () => {
    let decisions = 0;
    const fetchMock = routeFetch(() => {
      decisions += 1;
      return decisions === 1
        ? jsonResponse({ code: "service_unavailable", message: "Try again.", retryable: true, request_id: "retry" }, 503)
        : jsonResponse({ approval_id: "approval-0", run_id: RUN_ID, revision: 0, status: "waiting_approval", manifest_sha256: DIGEST }, 202);
    });
    vi.stubGlobal("fetch", fetchMock);
    renderReview();
    await userEvent.click(await screen.findByRole("button", { name: "Approve candidate" }));
    const retry = await screen.findByRole("button", { name: "Retry the same decision" });
    const first = fetchMock.mock.calls.find(([input]) => String(input).includes("/decision"))?.[1];
    await userEvent.click(retry);
    await waitFor(() => expect(decisions).toBe(2));
    const calls = fetchMock.mock.calls.filter(([input]) => String(input).includes("/decision")).map(([, init]) => init);
    expect(calls[0]?.headers).toMatchObject({ "Idempotency-Key": (first?.headers as Record<string, string>)["Idempotency-Key"] });
    expect(calls[0]?.body).toBe(calls[1]?.body);
  });

  it("reconciles to the latest run after a stale decision conflict and keeps the feedback draft", async () => {
    let currentRevision = 0;
    let currentStatus = "waiting_approval";
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname.endsWith("/review")) return jsonResponse(review({
        revision: currentRevision,
        status: currentStatus,
        decision_eligible: currentStatus === "waiting_approval",
        revisions: { used: currentRevision, limit: 2, remaining: 2 - currentRevision },
      }));
      if (url.pathname.endsWith("/decision")) {
        currentRevision = 1;
        currentStatus = "running";
        return jsonResponse({ code: "approval_stale", message: "The candidate changed.", retryable: false, request_id: "stale" }, 409);
      }
      if (url.pathname === `/api/v1/runs/${RUN_ID}`) return jsonResponse(snapshot({ revision: currentRevision, status: currentStatus }));
      return jsonResponse({ code: "not_found", message: "Not found", retryable: false, request_id: "test" }, 404);
    });
    vi.stubGlobal("fetch", fetchMock);
    renderReview();
    const field = await screen.findByLabelText(/Feedback for the next revision/);
    await userEvent.type(field, "Keep this note while the run refreshes.");
    await userEvent.click(screen.getByRole("button", { name: "Request changes" }));
    expect(await screen.findByText(/This review changed while it was open/)).toBeInTheDocument();
    await waitFor(() => expect(screen.getByText("Running")).toBeInTheDocument());
    expect(screen.getByLabelText(/Feedback for the next revision/)).toHaveValue("Keep this note while the run refreshes.");
    expect(screen.getByRole("button", { name: "Approve candidate" })).toBeDisabled();
  });

  it("disables submissions after expiry and rejects feedback above 16 KiB", async () => {
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname.endsWith("/review")) return jsonResponse(review({ approval: { approval_id: "approval-0", manifest_sha256: DIGEST, expires_at: "2020-01-01T00:00:00Z", status: "expired" } }));
      return jsonResponse(snapshot());
    });
    vi.stubGlobal("fetch", fetchMock);
    renderReview();
    expect(await screen.findByText(/approval has expired/i)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Approve candidate" })).toBeDisabled();
    expect(fetchMock.mock.calls.some(([input]) => String(input).includes("/decision"))).toBe(false);

    cleanup();
    vi.stubGlobal("fetch", routeFetch());
    renderReview();
    const field = await screen.findByLabelText(/Feedback for the next revision/);
    fireEvent.change(field, { target: { value: "é".repeat(8193) } });
    expect(screen.getByText(/16,386 \/ 16,384 bytes/)).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Request changes" })).toBeDisabled();
  });
});
