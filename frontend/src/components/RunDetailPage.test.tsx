import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { createMemoryRouter, RouterProvider } from "react-router";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import type { RunEvent, RunEventPage } from "../api/client";

const RUN_ONE = "f48f3a9a-5f95-4efa-8a67-b6eecafc9120";
const RUN_TWO = "ac7dd330-d1a8-4313-8476-40987ea9a255";

class FakeEventSource {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSED = 2;
  static instances: FakeEventSource[] = [];

  readyState = FakeEventSource.CONNECTING;
  closed = false;
  onopen: ((event: Event) => void) | null = null;
  onerror: ((event: Event) => void) | null = null;
  private listeners = new Map<string, Array<(event: Event) => void>>();

  constructor(
    readonly url: string,
    readonly options?: EventSourceInit,
  ) {
    FakeEventSource.instances.push(this);
  }

  addEventListener(type: string, listener: EventListenerOrEventListenerObject): void {
    const handlers = this.listeners.get(type) ?? [];
    handlers.push(typeof listener === "function" ? listener : (event) => listener.handleEvent(event));
    this.listeners.set(type, handlers);
  }

  close(): void {
    this.closed = true;
    this.readyState = FakeEventSource.CLOSED;
  }

  open(): void {
    this.readyState = FakeEventSource.OPEN;
    this.onopen?.(new Event("open"));
  }

  fail(readyState: number): void {
    this.readyState = readyState;
    this.onerror?.(new Event("error"));
  }

  emit(name: string, payload: unknown): void {
    const lastEventId =
      typeof payload === "object" && payload !== null && "sequence" in payload
        ? String(payload.sequence)
        : "";
    const event = new MessageEvent(name, { data: JSON.stringify(payload), lastEventId });
    this.listeners.get(name)?.forEach((listener) => listener(event));
  }

  static reset(): void {
    FakeEventSource.instances = [];
  }
}

function snapshot(runId: string, eventWatermark = "0", status = "queued") {
  return {
    run_id: runId,
    status,
    revision: 1,
    created_at: "2026-10-12T08:00:00Z",
    deadline_at: null,
    event_watermark: eventWatermark,
  };
}

function event(runId: string, sequence: string, type = "run.admitted"): RunEvent {
  return {
    event_id: `event-${sequence}`,
    run_id: runId,
    sequence,
    type,
    occurred_at: "2026-10-12T08:01:00Z",
    data: {},
  };
}

function page(
  runId: string,
  events: RunEvent[] = [],
  highWatermark = "0",
  nextCursor: string | null = null,
): RunEventPage {
  return {
    run_id: runId,
    after_sequence: "0",
    events,
    next_cursor: nextCursor,
    high_watermark: highWatermark,
    history_gap: false,
  };
}

function emptyEffects(runId: string) {
  return { run_id: runId, effects: [], truncated: false };
}

function jsonResponse(value: unknown, status = 200): Response {
  return new Response(JSON.stringify(value), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

function apiError(code: string, message: string, status: number): Response {
  return jsonResponse(
    { code, message, retryable: false, request_id: "run-request-18" },
    status,
  );
}

function renderRun(path = `/runs/${RUN_ONE}`) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false, gcTime: 0, refetchOnWindowFocus: false },
    },
  });
  const router = createMemoryRouter([{ path: "*", element: <App /> }], {
    initialEntries: [path],
  });
  const result = render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  return { ...result, queryClient, router };
}

function stubEventSource(): void {
  vi.stubGlobal("EventSource", FakeEventSource);
}

beforeEach(() => {
  FakeEventSource.reset();
  stubEventSource();
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.useRealTimers();
  FakeEventSource.reset();
  document.cookie = "csrf_token=; Max-Age=0; path=/";
});

describe("run detail", () => {
  it.each([
    ["https://github.com/octo/project/pull/42", true],
    ["https://example.com/octo/project/pull/42", false],
  ])("links only to a confirmed GitHub pull request URL %s", async (url, expected) => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const path = new URL(String(input), window.location.origin).pathname;
      if (path === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (path.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (path.endsWith("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      return jsonResponse({ ...snapshot(RUN_ONE, "0", "succeeded"), pull_request_url: url });
    }));
    renderRun();

    expect(await screen.findByText("Succeeded")).toBeInTheDocument();
    const link = screen.queryByRole("link", { name: "Open published pull request" });
    if (expected) expect(link).toHaveAttribute("href", url);
    else expect(link).not.toBeInTheDocument();
  });

  it("waits for confirmation before cancelling and keeps the run detail open", async () => {
    document.cookie = "csrf_token=run-control-csrf; path=/";
    let status = "running";
    const requests = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(input), window.location.origin).pathname;
      if (path === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (path.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (path.endsWith("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      if (path.endsWith("/cancel")) {
        expect(init?.method).toBe("POST");
        expect(new Headers(init?.headers).get("X-CSRF-Token")).toBe("run-control-csrf");
        status = "cancelled";
        return jsonResponse({ run_id: RUN_ONE, status, adopted: false });
      }
      return jsonResponse(snapshot(RUN_ONE, "0", status));
    });
    vi.stubGlobal("fetch", requests);
    const { router } = renderRun();

    fireEvent.click(await screen.findByRole("button", { name: "Cancel run" }));
    fireEvent.click(screen.getByRole("button", { name: "Keep run active" }));
    expect(requests.mock.calls.some(([url]) => String(url).endsWith("/cancel"))).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "Cancel run" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm cancellation" }));

    expect(await screen.findByText("Cancelled")).toBeInTheDocument();
    expect(router.state.location.pathname).toBe(`/runs/${RUN_ONE}`);
    expect(screen.queryByRole("button", { name: "Cancel run" })).not.toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Unresolved effects" })).toBeInTheDocument();
  });

  it("resumes a waiting run with a saved credential for its pinned provider", async () => {
    document.cookie = "csrf_token=run-control-csrf; path=/";
    let status = "waiting_credentials";
    const credential = (credential_id: string, provider: string) => ({
      credential_id, provider, scope: "saved", status: "active",
      created_at: "2026-10-12T08:00:00Z", expires_at: null,
    });
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(input), window.location.origin).pathname;
      if (path === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (path === "/api/v1/credentials") return jsonResponse({
        credentials: [credential("openai-id", "openai"), credential("anthropic-id", "anthropic")],
      });
      if (path.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (path.endsWith("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      if (path.endsWith("/credential")) {
        expect(init?.method).toBe("POST");
        expect(new Headers(init?.headers).get("X-CSRF-Token")).toBe("run-control-csrf");
        expect(JSON.parse(String(init?.body))).toEqual({ credential_id: "openai-id", credential_revision: 0 });
        status = "queued";
        return new Response(null, { status: 204 });
      }
      return jsonResponse({ ...snapshot(RUN_ONE, "0", status), provider: "openai", credential_revision: 0 });
    }));
    renderRun();

    const select = await screen.findByRole("combobox", { name: "Saved API key" });
    expect(screen.getByRole("button", { name: "Resume run" })).toBeDisabled();
    expect(screen.queryByRole("option", { name: /Anthropic/ })).not.toBeInTheDocument();
    fireEvent.change(select, { target: { value: "openai-id" } });
    fireEvent.click(screen.getByRole("button", { name: "Resume run" }));

    expect(await screen.findByText("Queued")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Resume with a saved key" })).not.toBeInTheDocument();
  });

  it("submits a run-scoped key with the observed revision and clears the input", async () => {
    let status = "waiting_credentials";
    let clearValue: unknown;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = new URL(String(input), window.location.origin).pathname;
      if (path === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (path === "/api/v1/credentials") return jsonResponse({ credentials: [] });
      if (path.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (path.endsWith("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      if (path.endsWith("/credential")) {
        expect(JSON.parse(String(init?.body))).toEqual({ api_key: "synthetic-run-key", credential_revision: 4 });
        clearValue = (screen.getByLabelText("API key for this run only") as HTMLInputElement).value;
        status = "queued";
        return new Response(null, { status: 204 });
      }
      return jsonResponse({ ...snapshot(RUN_ONE, "0", status), provider: "openai", credential_revision: 4 });
    }));
    renderRun();

    const key = await screen.findByLabelText("API key for this run only");
    fireEvent.change(key, { target: { value: "synthetic-run-key" } });
    fireEvent.click(screen.getByRole("button", { name: "Use key for this run" }));
    expect(await screen.findByText("Queued")).toBeInTheDocument();
    expect(clearValue).toBe("");
  });

  it("shows an explicit loading state before the authoritative snapshot arrives", () => {
    vi.stubGlobal("fetch", vi.fn(() => new Promise<Response>(() => {})));
    renderRun();

    expect(screen.getByRole("heading", { name: "Loading run" })).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("Loading the current run snapshot");
    expect(FakeEventSource.instances).toHaveLength(0);
  });

  it("shows an empty event history and connects with same-origin credentials", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
        return jsonResponse(snapshot(RUN_ONE));
      }),
    );
    renderRun();

    expect(await screen.findByText("No events have been recorded for this run yet.")).toBeInTheDocument();
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const source = FakeEventSource.instances[0];
    source.open();
    expect(source.url).toContain("after=0");
    expect(source.options?.withCredentials).toBe(true);
    expect(await screen.findByText("Live updates connected")).toBeInTheDocument();
  });

  it("shows typed snapshot errors and retries the failed request", async () => {
    let snapshotRequests = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
        snapshotRequests += 1;
        return snapshotRequests === 1
          ? apiError("authentication_required", "Sign in to view this run.", 401)
          : jsonResponse(snapshot(RUN_ONE));
      }),
    );
    renderRun();

    expect(await screen.findByRole("alert", { name: "Could not load this run" })).toHaveTextContent(
      "authentication_required",
    );
    fireEvent.click(screen.getByRole("button", { name: "Retry loading run" }));
    expect(await screen.findByRole("heading", { name: "Current run" })).toBeInTheDocument();
    expect(snapshotRequests).toBe(2);
  });

  it("orders decimal-string events, ignores replay duplicates, and refreshes the snapshot", async () => {
    let watermark = "9007199254740992";
    const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE, [], watermark));
      if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      return jsonResponse(snapshot(RUN_ONE, watermark));
    });
    vi.stubGlobal("fetch", fetchMock);
    renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const source = FakeEventSource.instances[0];
    source.open();

    watermark = "9007199254740993";
    act(() => source.emit("run.event", event(RUN_ONE, watermark, "job.claimed")));
    act(() => source.emit("run.event", event(RUN_ONE, watermark, "job.claimed")));
    watermark = "9007199254740994";
    act(() => source.emit("run.event", event(RUN_ONE, watermark, "run.waiting_capacity")));

    expect(await screen.findByRole("heading", { name: "Job Claimed" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Run Waiting Capacity" })).toBeInTheDocument();
    expect(
      screen.getAllByText(
        (_, element) =>
          element !== null &&
          element.classList.contains("timeline-sequence") &&
          element.textContent === "Event #9007199254740993",
      ),
    ).toHaveLength(1);
    await waitFor(() => expect(fetchMock.mock.calls.length).toBeGreaterThan(2));
    expect(screen.getByText("9007199254740994")).toBeInTheDocument();
  });

  it("reconciles a sequence gap and resumes from the refreshed snapshot watermark", async () => {
    let watermark = "5";
    let eventPageRequests = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        if (url.pathname.endsWith("/events")) {
          eventPageRequests += 1;
          return jsonResponse(page(RUN_ONE, [], watermark));
        }
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
        return jsonResponse(snapshot(RUN_ONE, watermark));
      }),
    );
    renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const firstSource = FakeEventSource.instances[0];

    watermark = "8";
    act(() => firstSource.emit("run.event", event(RUN_ONE, "7", "job.claimed")));

    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(2));
    expect(firstSource.closed).toBe(true);
    expect(new URL(FakeEventSource.instances[1].url, window.location.origin).searchParams.get("after")).toBe("8");
    expect(eventPageRequests).toBeGreaterThanOrEqual(2);
    expect(await screen.findByText("8")).toBeInTheDocument();

    const secondSource = FakeEventSource.instances[1];
    watermark = "12";
    act(() =>
      secondSource.emit("history.reset", { reason: "history_gap", high_watermark: watermark }),
    );
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(3));
    expect(secondSource.closed).toBe(true);
    expect(new URL(FakeEventSource.instances[2].url, window.location.origin).searchParams.get("after")).toBe("12");
    expect(eventPageRequests).toBeGreaterThanOrEqual(3);
  });

  it("shows expired-history context after one bounded page reconciliation", async () => {
    let eventPageRequests = 0;
    let snapshotRequests = 0;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (url.pathname.endsWith("/events")) {
        eventPageRequests += 1;
        return jsonResponse({
          ...page(RUN_ONE, [event(RUN_ONE, "40")], "40"),
          history_gap: true,
        });
      }
      if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      snapshotRequests += 1;
      return jsonResponse(snapshot(RUN_ONE, "40"));
    }));
    renderRun();

    expect(await screen.findByText(/Earlier event history is unavailable/)).toBeInTheDocument();
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    expect(new URL(FakeEventSource.instances[0].url, window.location.origin).searchParams.get("after")).toBe("40");
    expect(eventPageRequests).toBe(2);
    expect(snapshotRequests).toBe(2);
  });

  it("caps network retries and waits for a manual retry after refreshing the run", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      return jsonResponse(snapshot(RUN_ONE));
    }));
    renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    vi.useFakeTimers();

    act(() => FakeEventSource.instances[0].fail(FakeEventSource.CONNECTING));
    expect(screen.getByText(/Retrying in 1 seconds/)).toBeInTheDocument();
    await act(async () => vi.advanceTimersByTimeAsync(1_000));
    act(() => FakeEventSource.instances[1].fail(FakeEventSource.CONNECTING));
    await act(async () => vi.advanceTimersByTimeAsync(2_000));
    vi.useRealTimers();
    act(() => FakeEventSource.instances[2].fail(FakeEventSource.CONNECTING));
    expect(await screen.findByRole("button", { name: "Reconnect" })).toBeInTheDocument();
    expect(FakeEventSource.instances).toHaveLength(3);
  });

  it("rechecks access when the capped reconnect budget is exhausted", async () => {
    let snapshotRequests = 0;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
      snapshotRequests += 1;
      return snapshotRequests === 1
        ? jsonResponse(snapshot(RUN_ONE))
        : apiError("authentication_required", "Sign in to view this run.", 401);
    }));
    renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    vi.useFakeTimers();

    act(() => FakeEventSource.instances[0].fail(FakeEventSource.CONNECTING));
    await act(async () => vi.advanceTimersByTimeAsync(1_000));
    act(() => FakeEventSource.instances[1].fail(FakeEventSource.CONNECTING));
    await act(async () => vi.advanceTimersByTimeAsync(2_000));
    vi.useRealTimers();
    act(() => FakeEventSource.instances[2].fail(FakeEventSource.CONNECTING));

    expect(await screen.findByRole("alert", { name: "Could not load this run" })).toHaveTextContent(
      "authentication_required",
    );
    expect(FakeEventSource.instances).toHaveLength(3);
  });

  it("rechecks run access once after a closed stream and hides stale private data on 401", async () => {
    let snapshotRequests = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
        snapshotRequests += 1;
        return snapshotRequests === 1
          ? jsonResponse(snapshot(RUN_ONE))
          : apiError("authentication_required", "Sign in to view this run.", 401);
      }),
    );
    renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));

    act(() => FakeEventSource.instances[0].fail(FakeEventSource.CLOSED));

    expect(await screen.findByRole("alert", { name: "Could not load this run" })).toHaveTextContent(
      "authentication_required",
    );
    expect(screen.queryByText(RUN_ONE)).not.toBeInTheDocument();
    expect(FakeEventSource.instances).toHaveLength(1);
  });

  it("closes the stream on unmount and ignores events from a previous run after navigation", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        const runId = url.pathname.split("/")[4] ?? RUN_ONE;
        if (url.pathname.endsWith("/events")) return jsonResponse(page(runId));
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(runId));
        return jsonResponse(snapshot(runId));
      }),
    );
    const view = renderRun();
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
    const oldSource = FakeEventSource.instances[0];

    await act(async () => view.router.navigate(`/runs/${RUN_TWO}`));
    await screen.findByText("No events have been recorded for this run yet.");
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(2));
    expect(oldSource.closed).toBe(true);
    act(() => oldSource.emit("run.event", event(RUN_ONE, "1", "job.claimed")));
    expect(screen.queryByRole("heading", { name: "Job Claimed" })).not.toBeInTheDocument();
    expect(screen.getByText(RUN_TWO)).toBeInTheDocument();

    view.unmount();
    expect(FakeEventSource.instances[1].closed).toBe(true);
  });

  it("investigates unresolved effects after cancellation and adopts only matching evidence", async () => {
    const effectId = "780f5a75-8f6f-499a-a15f-a4bb15dc6318";
    let effectVisible = false;
    let adopted = false;
    let reconcileRequest: { method: string | undefined; csrf: string | undefined; url: string } | undefined;
    document.cookie = "csrf_token=run-effect-csrf; path=/";
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = new URL(String(input), window.location.origin);
      if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
      if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
      if (url.pathname.endsWith("/external-effects")) {
        return jsonResponse({
          run_id: RUN_ONE,
          truncated: false,
          effects: !effectVisible || adopted ? [] : [{
            kind: "external_operation",
            effect_id: effectId,
            status: "unknown",
            created_at: "2026-10-12T08:02:00Z",
            updated_at: null,
            evidence: { pr_number: null, pr_id: null, pr_url: null, pr_state: null, details: "private metadata" },
            can_reconcile: true,
          }],
        });
      }
      if (url.pathname.endsWith(`/external-effects/${effectId}/reconcile`)) {
        reconcileRequest = {
          method: init?.method,
          csrf: new Headers(init?.headers).get("X-CSRF-Token") ?? undefined,
          url: url.pathname,
        };
        adopted = true;
        return jsonResponse({
          effect_id: effectId,
          status: "adopted",
          pr_number: 42,
          pr_id: 1234,
          pr_url: "https://github.com/acme/repo/pull/42",
          pr_state: "open",
        });
      }
      return jsonResponse(snapshot(RUN_ONE, "0", "cancelled"));
    }));

    renderRun();

    expect(await screen.findByText("No unresolved external effects.")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Unresolved effects" })).toBeInTheDocument();
    expect(screen.getByText("Cancelled")).toBeInTheDocument();
    expect(screen.getByText(/terminal run/)).toBeInTheDocument();

    // The fixture initially has no effects; make one visible with a safe list refresh.
    effectVisible = true;
    fireEvent.click(screen.getByRole("button", { name: "Refresh effects" }));
    expect(await screen.findByRole("button", { name: "Investigate outcome" })).toBeInTheDocument();
    expect(screen.queryByText("private metadata")).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Investigate outcome" }));

    expect(await screen.findByRole("link", { name: "View pull request #42" })).toHaveAttribute(
      "href",
      "https://github.com/acme/repo/pull/42",
    );
    expect(screen.getByText("Cancelled")).toBeInTheDocument();
    expect(reconcileRequest).toEqual({
      method: "POST",
      csrf: "run-effect-csrf",
      url: `/api/v1/runs/${RUN_ONE}/external-effects/${effectId}/reconcile`,
    });
    expect(screen.queryByRole("button", { name: /retry.*external/i })).not.toBeInTheDocument();

    document.cookie = "csrf_token=; path=/; expires=Thu, 01 Jan 1970 00:00:00 GMT";
  });
  it("deletes the run only after confirmation and returns to the task list", async () => {
    stubEventSource();
    document.cookie = "csrf_token=csrf-test-token; path=/";
    const deletes: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
        const url = new URL(String(input), window.location.origin);
        if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
        if (init?.method === "DELETE") {
          deletes.push(url.pathname);
          return jsonResponse({ accepted: true, cleanup_pending: 0, scope: "run", state: "deleted", subject_id: RUN_ONE }, 202);
        }
        if (url.pathname === "/api/v1/runs") return jsonResponse({ runs: [] });
        if (deletes.length > 0 && url.pathname.includes(RUN_ONE)) return apiError("not_found", "Not found.", 404);
        if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE));
        if (url.pathname.includes("/external-effects")) return jsonResponse(emptyEffects(RUN_ONE));
        if (url.pathname.startsWith("/api/v1/repositories") || url.pathname.startsWith("/api/v1/credentials")) {
          return jsonResponse({ repositories: [], credentials: [] });
        }
        return jsonResponse(snapshot(RUN_ONE));
      }),
    );
    const { queryClient } = renderRun();
    // The app keeps unused entries for minutes; the test client drops them at once.
    queryClient.setQueryDefaults(["runs", RUN_ONE], { gcTime: Infinity });
    queryClient.setQueryDefaults(["run-review"], { gcTime: Infinity });
    queryClient.setQueryData(["run-review", RUN_ONE], { diff: "deleted content" });

    fireEvent.click(await screen.findByRole("button", { name: "Delete run" }));
    expect(deletes).toEqual([]);
    fireEvent.click(screen.getByRole("button", { name: "Confirm delete" }));
    expect(await screen.findByRole("heading", { name: "Tasks" })).toBeInTheDocument();
    expect(deletes).toEqual([`/api/v1/runs/${RUN_ONE}`]);
    const cached = queryClient.getQueryCache().getAll().filter((query) => query.queryKey.includes(RUN_ONE));
    expect(cached.filter((query) => query.state.data !== undefined)).toEqual([]);
    document.cookie = "csrf_token=; Max-Age=0; path=/";
  });
});

type RunState = { status: string; watermark: string };

/** Serves one run whose snapshot, events and effects the test can change between requests. */
function stubRun(options: {
  state: RunState;
  events?: () => RunEvent[];
  /** Answers event requests itself, given the requested cursor. */
  eventPage?: (after: string) => Response;
  effects?: () => unknown;
  snapshot?: () => Response | null;
}) {
  const fetchMock = vi.fn(async (input: RequestInfo | URL) => {
    const url = new URL(String(input), window.location.origin);
    if (url.pathname === "/api/v1/auth/session") return apiError("authentication_required", "Sign in.", 401);
    if (url.pathname.endsWith("/events") && options.eventPage) return options.eventPage(url.searchParams.get("after") ?? "0");
    if (url.pathname.endsWith("/events")) return jsonResponse(page(RUN_ONE, options.events?.() ?? [], options.state.watermark));
    if (url.pathname.endsWith("/external-effects")) return jsonResponse(options.effects?.() ?? emptyEffects(RUN_ONE));
    return options.snapshot?.() ?? jsonResponse(snapshot(RUN_ONE, options.state.watermark, options.state.status));
  });
  vi.stubGlobal("fetch", fetchMock);
  return fetchMock;
}

async function openStream() {
  await screen.findByRole("heading", { name: "Current run" });
  await waitFor(() => expect(FakeEventSource.instances).toHaveLength(1));
  return FakeEventSource.instances[0];
}

const tick = (milliseconds: number) => act(async () => { await vi.advanceTimersByTimeAsync(milliseconds); });

function streamCursor(source: FakeEventSource) {
  return new URL(source.url, window.location.origin).searchParams.get("after");
}

describe("run detail live updates", () => {
  it("refreshes external effects when a live event changes the run status", async () => {
    const state = { status: "running", watermark: "0" };
    let unresolved = false;
    stubRun({
      state,
      effects: () => !unresolved ? emptyEffects(RUN_ONE) : {
        run_id: RUN_ONE,
        truncated: false,
        effects: [{
          kind: "cleanup_intent",
          effect_id: "780f5a75-8f6f-499a-a15f-a4bb15dc6318",
          status: "pending",
          created_at: "2026-10-12T08:02:00Z",
          updated_at: null,
          evidence: { pr_number: null, pr_id: null, pr_url: null, pr_state: null },
          can_reconcile: false,
        }],
      },
    });
    renderRun();
    expect(await screen.findByText("No unresolved external effects.")).toBeInTheDocument();
    const source = await openStream();

    unresolved = true;
    state.status = "needs_attention";
    state.watermark = "1";
    act(() => source.emit("run.event", event(RUN_ONE, "1", "job.needs_attention")));

    expect(await screen.findByText("Cleanup pending")).toBeInTheDocument();
    expect(screen.queryByText("No unresolved external effects.")).not.toBeInTheDocument();
  });

  it("reconnects silently when a long-lived stream ends, and still backs off after real failures", async () => {
    stubRun({ state: { status: "running", watermark: "0" } });
    renderRun();
    const first = await openStream();
    vi.useFakeTimers();

    act(() => first.open());
    await tick(60_000);
    act(() => first.fail(FakeEventSource.CONNECTING));
    await tick(0);

    expect(FakeEventSource.instances).toHaveLength(2);
    expect(screen.getByText("Live updates connected")).toBeInTheDocument();
    expect(screen.queryByText(/interrupted/)).not.toBeInTheDocument();

    act(() => FakeEventSource.instances[1].fail(FakeEventSource.CONNECTING));
    expect(screen.getByText(/connection was interrupted. Retrying in 1 seconds/)).toBeInTheDocument();
    await tick(1_000);

    act(() => FakeEventSource.instances[2].open());
    await tick(5_000);
    act(() => FakeEventSource.instances[2].fail(FakeEventSource.CONNECTING));
    expect(screen.getByText(/connection was interrupted. Retrying in 2 seconds/)).toBeInTheDocument();
  });

  it("stops reconnecting once a finished run has every event", async () => {
    const state = { status: "running", watermark: "0" };
    stubRun({ state });
    renderRun();
    const first = await openStream();
    act(() => first.open());

    state.status = "succeeded";
    state.watermark = "2";
    act(() => first.emit("run.event", event(RUN_ONE, "1", "job.completed")));
    expect(await screen.findByText("Succeeded")).toBeInTheDocument();
    vi.useFakeTimers();

    // Event 2 has not arrived yet, so the stream has to resume after event 1.
    act(() => first.fail(FakeEventSource.CONNECTING));
    await tick(1_000);
    expect(FakeEventSource.instances).toHaveLength(2);
    expect(streamCursor(FakeEventSource.instances[1])).toBe("1");

    const second = FakeEventSource.instances[1];
    act(() => second.open());
    act(() => second.emit("run.event", event(RUN_ONE, "2", "run.succeeded")));
    await tick(60_000);
    act(() => second.fail(FakeEventSource.CONNECTING));
    await tick(10_000);

    expect(FakeEventSource.instances).toHaveLength(2);
    expect(second.closed).toBe(true);
    expect(screen.getByText("Live updates ended")).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Reconnect" })).not.toBeInTheDocument();
    expect(screen.queryByText(/interrupted/)).not.toBeInTheDocument();
  });
});

describe("run detail background refresh", () => {
  it("keeps a loaded run on screen when a refresh fails, and offers a retry", async () => {
    let broken = false;
    stubRun({
      state: { status: "running", watermark: "0" },
      snapshot: () => broken ? apiError("service_unavailable", "Try again.", 503) : null,
    });
    renderRun();
    await screen.findByText("Running");

    broken = true;
    fireEvent.click(screen.getByRole("button", { name: "Refresh status" }));
    expect(await screen.findByRole("alert", { name: "Could not refresh this run" })).toBeInTheDocument();
    expect(screen.getByText(RUN_ONE)).toBeInTheDocument();

    broken = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry refreshing run" }));
    await waitFor(() => expect(screen.queryByRole("alert")).not.toBeInTheDocument());
  });

  it("keeps the run and its events when the stream closes during an outage", async () => {
    let broken = false;
    stubRun({
      state: { status: "running", watermark: "1" },
      events: () => [event(RUN_ONE, "1", "run.admitted")],
      snapshot: () => broken ? apiError("service_unavailable", "Try again.", 503) : null,
    });
    renderRun();
    const source = await openStream();

    broken = true;
    act(() => source.fail(FakeEventSource.CLOSED));

    expect(await screen.findByRole("alert", { name: "Could not refresh this run" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Run Admitted" })).toBeInTheDocument();
    expect(await screen.findByRole("button", { name: "Reconnect" })).toBeInTheDocument();
  });

  it("clears the run when the stream reports a lost session, even if the check then fails", async () => {
    let broken = false;
    stubRun({
      state: { status: "running", watermark: "1" },
      events: () => [event(RUN_ONE, "1", "run.admitted")],
      snapshot: () => broken ? apiError("service_unavailable", "Try again.", 503) : null,
    });
    renderRun();
    const source = await openStream();

    broken = true;
    act(() => source.emit("stream.error", { code: "authentication_required", message: "Sign in.", retryable: false, request_id: "test" }));

    expect(await screen.findByRole("heading", { name: "Run unavailable" })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Run Admitted" })).not.toBeInTheDocument();
  });

  it("confirms access after a stream reports a lost session that has since returned", async () => {
    stubRun({ state: { status: "running", watermark: "1" }, events: () => [event(RUN_ONE, "1", "run.admitted")] });
    renderRun();
    const source = await openStream();

    act(() => source.emit("stream.error", { code: "authentication_required", message: "Sign in.", retryable: false, request_id: "test" }));

    expect(await screen.findByText(/were refreshed. Reconnect to resume live updates/)).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Run Admitted" })).toBeInTheDocument();
  });

  it("does not call the history empty when it could not be loaded", async () => {
    let broken = true;
    stubRun({
      state: { status: "failed", watermark: "1" },
      eventPage: () => broken
        ? apiError("service_unavailable", "Try again.", 503)
        : jsonResponse(page(RUN_ONE, [event(RUN_ONE, "1", "run.admitted")], "1")),
    });
    renderRun();

    expect(await screen.findByRole("alert", { name: "Could not load event history" })).toBeInTheDocument();
    expect(screen.queryByText("No events have been recorded for this run yet.")).not.toBeInTheDocument();

    broken = false;
    fireEvent.click(screen.getByRole("button", { name: "Retry event history" }));
    expect(await screen.findByRole("heading", { name: "Run Admitted" })).toBeInTheDocument();
  });

  it("removes the run when loading more history is refused", async () => {
    let signedOut = false;
    stubRun({
      state: { status: "running", watermark: "60" },
      eventPage: () => signedOut
        ? apiError("authentication_required", "Sign in.", 401)
        : jsonResponse(page(RUN_ONE, [event(RUN_ONE, "1", "run.admitted")], "60", "1")),
    });
    renderRun();

    const more = await screen.findByRole("button", { name: "Load more events" });
    signedOut = true;
    fireEvent.click(more);

    expect(await screen.findByRole("heading", { name: "Run unavailable" })).toBeInTheDocument();
    expect(screen.queryByText(RUN_ONE)).not.toBeInTheDocument();
  });

  it("reads the event pages only after the snapshot when it reconnects", async () => {
    const order: string[] = [];
    const state = { status: "running", watermark: "0" };
    stubRun({
      state,
      events: () => { order.push("events"); return []; },
      snapshot: () => { order.push("snapshot"); return null; },
    });
    renderRun();
    const source = await openStream();
    order.length = 0;

    act(() => source.emit("history.reset", { reason: "history_gap", high_watermark: "0" }));
    await waitFor(() => expect(FakeEventSource.instances).toHaveLength(2));
    expect(order).toEqual(["snapshot", "events"]);
  });

  it.each([[401, "authentication_required"], [404, "not_found"]])("replaces the page after a %s, even if the retry fails differently", async (status, code) => {
    let failure: Response | null = null;
    stubRun({ state: { status: "running", watermark: "0" }, snapshot: () => failure });
    renderRun();
    await screen.findByText("Running");

    failure = apiError(code, "Access ended.", status);
    fireEvent.click(screen.getByRole("button", { name: "Refresh status" }));
    expect(await screen.findByRole("heading", { name: "Run unavailable" })).toBeInTheDocument();
    expect(screen.queryByText(RUN_ONE)).not.toBeInTheDocument();

    failure = apiError("service_unavailable", "Try again.", 503);
    fireEvent.click(screen.getByRole("button", { name: "Retry loading run" }));
    expect(await screen.findByText("Try again.")).toBeInTheDocument();
    expect(screen.queryByText(RUN_ONE)).not.toBeInTheDocument();
  });
});

describe("run detail actions and guidance", () => {
  it("keeps keyboard focus while opening and closing the delete confirmation", async () => {
    stubRun({ state: { status: "succeeded", watermark: "0" } });
    renderRun();

    const trigger = await screen.findByRole("button", { name: "Delete run" });
    trigger.focus();
    fireEvent.click(trigger);
    await waitFor(() => expect(screen.getByRole("button", { name: "Confirm delete" })).toHaveFocus());
    expect(screen.queryByRole("button", { name: "Delete run" })).not.toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Keep run" }));
    await waitFor(() => expect(screen.getByRole("button", { name: "Delete run" })).toHaveFocus());
  });

  function withReason(sequence: string, reason: string): RunEvent {
    return { ...event(RUN_ONE, sequence, "job.failed"), data: { reason_code: reason } as RunEvent["data"] };
  }

  it("explains a run that needs attention and why it stopped", async () => {
    stubRun({
      state: { status: "needs_attention", watermark: "1" },
      events: () => [withReason("1", "approval_base_branch_moved")],
    });
    renderRun();

    expect(await screen.findByText(/stopped and will not continue by itself/)).toHaveTextContent(
      "Review the unresolved effects below. You can cancel it and submit a new run.",
    );
    expect(await screen.findByText("The base branch moved while the run was working. Submit a new run.")).toBeInTheDocument();
  });

  it("explains a stopped run whose newest events are not loaded yet", async () => {
    stubRun({
      state: { status: "failed", watermark: "120" },
      eventPage: (after) => jsonResponse(after === "115"
        ? { ...page(RUN_ONE, [withReason("119", "agent_request_limit")], "120"), after_sequence: "115" }
        : page(RUN_ONE, [event(RUN_ONE, "1", "run.admitted")], "120", "1")),
    });
    renderRun();

    expect(await screen.findByText("The run used its model allowance.")).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Job Failed" })).not.toBeInTheDocument();
  });

  it("adds no explanation for a reason it does not know", async () => {
    stubRun({
      state: { status: "waiting_capacity", watermark: "1" },
      events: () => [withReason("1", "something_else")],
    });
    renderRun();

    expect(await screen.findByText(/paused because capacity was not available/)).toBeInTheDocument();
    expect(await screen.findByRole("heading", { name: "Job Failed" })).toBeInTheDocument();
    const state = within(screen.getByRole("region", { name: "Current state" }));
    expect(state.getAllByRole("paragraph")).toHaveLength(1);
  });
});
