import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryRouter, Route, Routes } from "react-router";
import { RunsPage } from "./RunsPage";

const RUN_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
const repository = {
  id: 7, github_repository_id: 123, owner: "octo", name: "project", full_name: "octo/project",
  profile_id: "python-pytest", profile_version: "1", provider: "openai", credential_id: null,
  eligibility: { status: "eligible", checked_sha: "a".repeat(40), checked_at: "2026-11-19T10:00:00Z", error: null },
};

function json(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={["/runs"]}>
        <Routes>
          <Route path="/runs" element={<RunsPage />} />
          <Route path="/runs/:runId" element={<p>run detail opened</p>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  document.cookie = "csrf_token=; Max-Age=0; path=/";
});

describe("tasks page", () => {
  it.each([undefined, 27])("submits a task with issue number %s and stable request identity", async (issue) => {
    const user = userEvent.setup();
    document.cookie = "csrf_token=csrf-test-token; path=/";
    const posts: Array<{ headers: Record<string, string>; body: { source: Record<string, unknown> } }> = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/repositories") return json({ repositories: [repository] });
      if (url === "/api/v1/credentials") return json({ credentials: [] });
      if (url === "/api/v1/runs" && init?.method === "POST") {
        posts.push({ headers: init.headers as Record<string, string>, body: JSON.parse(String(init.body)) });
        return json({ run_id: RUN_ID, status: "queued", created_at: "2026-11-19T10:00:00Z", deadline_at: "2026-11-26T10:00:00Z", replayed: false });
      }
      if (url === "/api/v1/runs") {
        return json({ runs: [{ run_id: "99999999-bbbb-cccc-dddd-eeeeeeeeeeee", status: "waiting_approval", created_at: "2026-11-18T10:00:00Z", deadline_at: null, repository: "octo/project", issue_number: null }] });
      }
      return json({ code: "not_found", message: "no", retryable: false, request_id: "r" }, 404);
    }));
    renderPage();

    expect(await screen.findByRole("link", { name: "octo/project" })).toBeInTheDocument();
    expect(screen.getByRole("link", { name: "Review" })).toHaveAttribute("href", "/runs/99999999-bbbb-cccc-dddd-eeeeeeeeeeee/review");

    await user.selectOptions(await screen.findByLabelText("Repository"), "7");
    if (issue) await user.type(screen.getByLabelText("GitHub issue number (optional)"), String(issue));
    await user.type(screen.getByLabelText("Task"), "Fix the off-by-one in pager");
    await user.click(screen.getByRole("button", { name: "Submit task" }));

    await screen.findByText("run detail opened");
    expect(posts).toHaveLength(1);
    expect(posts[0].headers["X-CSRF-Token"]).toBe("csrf-test-token");
    expect(posts[0].headers["Idempotency-Key"]).toMatch(/^console-[0-9a-f-]{36}$/);
    expect(posts[0].body.source).toMatchObject({ registration_id: 7, task: "Fix the off-by-one in pager" });
    expect(posts[0].body.source.kind).toBe(issue ? "issue" : "free_text");
    expect(posts[0].body.source.issue_number).toBe(issue);
    expect(posts[0].body.source.request_id).toBe(posts[0].headers["Idempotency-Key"].replace("console-", ""));
  });

  it("offers a retry when setup data is unavailable", async () => {
    const user = userEvent.setup();
    let repositoryRequests = 0;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      if (String(input) === "/api/v1/repositories") {
        if (++repositoryRequests === 1) return json({
          code: "repository_storage_unavailable", message: "Try again.", retryable: true, request_id: "r",
        }, 503);
        return json({ repositories: [repository] });
      }
      if (String(input) === "/api/v1/credentials") return json({ credentials: [] });
      return json({ runs: [] });
    }));
    renderPage();

    expect(await screen.findByRole("alert", { name: "Could not load task setup" })).toBeInTheDocument();
    expect(screen.queryByText(/Register a repository first/)).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry loading task setup" }));
    expect(await screen.findByLabelText("Repository")).toBeInTheDocument();
  });

  it("shows the API error when admission is disabled and keeps the form usable", async () => {
    const user = userEvent.setup();
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/repositories") return json({ repositories: [repository] });
      if (url === "/api/v1/credentials") return json({ credentials: [] });
      if (url === "/api/v1/runs" && init?.method === "POST") {
        return json({ code: "public_admission_disabled", message: "Task admission is not open yet.", retryable: true, request_id: "req-1" }, 503);
      }
      return json({ runs: [] });
    }));
    renderPage();

    await user.selectOptions(await screen.findByLabelText("Repository"), "7");
    await user.type(screen.getByLabelText("Task"), "Do something small");
    await user.click(screen.getByRole("button", { name: "Submit task" }));

    expect(await screen.findByRole("alert", { name: "Could not submit task" })).toHaveTextContent("public_admission_disabled");
    expect(screen.getByRole("button", { name: "Submit task" })).toBeEnabled();
  });

  it("offers GitHub sign-in when unauthenticated", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => json({ code: "authentication_required", message: "Sign in", retryable: false, request_id: "r" }, 401)));
    renderPage();
    expect(await screen.findByRole("link", { name: "Sign in with GitHub" })).toHaveAttribute("href", "/api/v1/auth/github/start");
  });
});
