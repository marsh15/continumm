import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter } from "react-router";
import { App } from "./App";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  document.cookie = "csrf_token=; Max-Age=0; path=/";
});

function renderApp(path = "/") {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, gcTime: 0, refetchInterval: false } },
  });
  const result = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[path]}>
        <App />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { ...result, queryClient };
}

describe("service status screen", () => {
  it("shows a live process response and the typed readiness error with its request ID", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        const url = String(input);
        if (url === "/health/live") {
          return new Response(JSON.stringify({ status: "ok", checks: null }), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
        return new Response(
          JSON.stringify({
            code: "not_ready",
            message: "Runtime database is unavailable.",
            retryable: true,
            request_id: "f48f3a9a-5f95-4efa-8a67-b6eecafc9120",
          }),
          { status: 503, headers: { "Content-Type": "application/json" } },
        );
      }),
    );

    renderApp();

    expect(
      await screen.findByRole("heading", { name: "Service status" }),
    ).toBeInTheDocument();
    expect(await screen.findByText("Available")).toBeInTheDocument();
    expect(
      await screen.findByRole("alert", { name: "Readiness check failed" }),
    ).toHaveTextContent("not_ready");
    expect(screen.getByRole("alert")).toHaveTextContent(
      "f48f3a9a-5f95-4efa-8a67-b6eecafc9120",
    );
    expect(screen.getByText(/This console is available for local use\./)).toBeInTheDocument();
    expect(screen.getByText(/fixture-supplied changes and simulated publication/)).toBeInTheDocument();
    expect(screen.getByText(/Readiness checks database connectivity/)).toHaveTextContent(
      "it does not mean task submission or publication is available",
    );
  });

  it("provides a real route fallback without suggesting product functionality", () => {
    renderApp("/future-product-page");

    expect(screen.getByRole("heading", { name: "Page not found" }))
      .toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Return to service status" })).toHaveAttribute(
      "href",
      "/",
    );
  });

  it("displays typed errors for malformed successful health responses", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async (input: RequestInfo | URL) => {
        if (String(input) === "/health/live") {
          return new Response("upstream HTML", {
            status: 200,
            headers: { "Content-Type": "text/html", "X-Request-ID": "live-probe-17" },
          });
        }
        return new Response(JSON.stringify({ status: "ready-ish", checks: {} }), {
          status: 200,
          headers: { "Content-Type": "application/json", "X-Request-ID": "ready-probe-18" },
        });
      }),
    );

    renderApp();

    expect(await screen.findByRole("alert", { name: "Process check failed" })).toHaveTextContent(
      "invalid_response",
    );
    expect(screen.getByRole("alert", { name: "Process check failed" })).toHaveTextContent(
      "live-probe-17",
    );
    expect(await screen.findByRole("alert", { name: "Readiness check failed" })).toHaveTextContent(
      "ready-probe-18",
    );
    expect(screen.queryByText("Available")).not.toBeInTheDocument();
  });
});

describe("session controls", () => {
  const jsonResponse = (body: unknown, status = 200) =>
    new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

  it("shows the signed-in account and signs out with CSRF protection", async () => {
    const calls: Array<{ url: string; method: string }> = [];
    document.cookie = "csrf_token=csrf-test-token; path=/";
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      calls.push({ url, method: init?.method ?? "GET" });
      if (url === "/api/v1/auth/session") {
        return jsonResponse({ user_id: "11111111-2222-3333-4444-555555555555", github_user_id: 42, login: "octocat", expires_at: "2026-12-01T00:00:00Z" });
      }
      if (url === "/api/v1/auth/logout") return new Response(null, { status: 204 });
      return jsonResponse({ status: "ok", checks: null });
    }));
    const assign = vi.fn();
    vi.stubGlobal("location", { ...window.location, assign });
    renderApp("/");

    expect(await screen.findByText("octocat")).toBeInTheDocument();
    (await screen.findByRole("button", { name: "Sign out" })).click();
    await vi.waitFor(() => expect(calls).toContainEqual({ url: "/api/v1/auth/logout", method: "POST" }));
    await vi.waitFor(() => expect(assign).toHaveBeenCalledWith("/"));
    document.cookie = "csrf_token=; Max-Age=0; path=/";
  });

  it("offers GitHub sign-in when there is no session", async () => {
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === "/api/v1/auth/session") {
        return jsonResponse({ code: "authentication_required", message: "Sign in", retryable: false, request_id: "r" }, 401);
      }
      return jsonResponse({ status: "ok", checks: null });
    }));
    renderApp("/");
    const link = await screen.findByRole("link", { name: "Sign in with GitHub" });
    expect(link).toHaveAttribute("href", "/api/v1/auth/github/start");
  });

  it("offers sign-in again when the session ends while the console is open", async () => {
    let signedIn = true;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === "/api/v1/auth/session") {
        return signedIn
          ? jsonResponse({ user_id: "account-id", github_user_id: 42, login: "octocat", expires_at: "2026-12-01T00:00:00Z" })
          : jsonResponse({ code: "authentication_required", message: "Sign in", retryable: false, request_id: "r" }, 401);
      }
      return jsonResponse({ status: "ok", checks: null });
    }));
    const { queryClient } = renderApp("/");
    expect(await screen.findByText("octocat")).toBeInTheDocument();

    signedIn = false;
    await act(async () => { await queryClient.invalidateQueries({ queryKey: ["session"] }); });

    expect(await screen.findByRole("link", { name: "Sign in with GitHub" })).toBeInTheDocument();
    expect(screen.queryByText("octocat")).not.toBeInTheDocument();
  });

  it("announces a sign-out failure and lets the signed-in user retry", async () => {
    let attempts = 0;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const path = String(input);
      if (path === "/api/v1/auth/session") {
        return jsonResponse({ user_id: "account-id", github_user_id: 42, login: "octocat", expires_at: "2026-12-01T00:00:00Z" });
      }
      if (path === "/api/v1/auth/logout") {
        attempts += 1;
        if (attempts === 1) {
          return jsonResponse({ code: "service_unavailable", message: "Try again", retryable: true, request_id: "logout-first" }, 503);
        }
        return new Response(null, { status: 204 });
      }
      return jsonResponse({ status: "ok", checks: null });
    }));
    const assign = vi.fn();
    vi.stubGlobal("location", { ...window.location, assign });
    renderApp("/");

    (await screen.findByRole("button", { name: "Sign out" })).click();
    expect(await screen.findByText("Could not sign out. Try again.")).toHaveAttribute("role", "alert");
    expect(screen.getByText("octocat")).toBeInTheDocument();
    expect(assign).not.toHaveBeenCalled();

    screen.getByRole("button", { name: "Sign out" }).click();
    await vi.waitFor(() => expect(assign).toHaveBeenCalledWith("/"));
  });

  it("requires confirmation before deleting an account and clears the signed-in state", async () => {
    document.cookie = "csrf_token=account-csrf; path=/";
    const requests = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const path = String(input);
      if (path === "/api/v1/auth/session") {
        return jsonResponse({ user_id: "account-id", github_user_id: 42, login: "octocat", expires_at: "2026-12-01T00:00:00Z" });
      }
      if (path === "/api/v1/me") {
        expect(init?.method).toBe("DELETE");
        expect(new Headers(init?.headers).get("X-CSRF-Token")).toBe("account-csrf");
        return jsonResponse({ scope: "account", subject_id: "account-id", accepted: true, state: "pending", cleanup_pending: 1 }, 202);
      }
      return jsonResponse({ status: "ok", checks: null });
    });
    vi.stubGlobal("fetch", requests);
    renderApp();

    fireEvent.click(await screen.findByRole("link", { name: "Account" }));
    fireEvent.click(await screen.findByRole("button", { name: "Delete account" }));
    fireEvent.click(screen.getByRole("button", { name: "Keep account" }));
    expect(requests.mock.calls.some(([path]) => path === "/api/v1/me")).toBe(false);
    fireEvent.click(screen.getByRole("button", { name: "Delete account" }));
    fireEvent.click(screen.getByRole("button", { name: "Confirm account deletion" }));

    expect(await screen.findByRole("heading", { name: "Account deletion accepted" })).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveTextContent("Service cleanup is pending.");
    expect(screen.queryByText("octocat")).not.toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Sign in with GitHub" })).toBeInTheDocument();
  });
});
