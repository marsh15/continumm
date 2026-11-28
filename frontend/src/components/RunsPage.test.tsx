import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, waitFor } from "@testing-library/react";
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
const previewPath = "/api/v1/runs/admission/preview?registration_id=7";
const preview = {
  repository: "octo/project", base_branch: "main", source_sha: "a".repeat(40),
  profile_id: "python-pytest", profile_version: "1", provider: "openai", model_id: "gpt-5.4-mini-2026-03-17",
  test_command: "python -P -S -m pytest -q", preview_digest: "b".repeat(64),
  limits: { model_requests: 30, input_tokens: 120000, output_tokens: 30000, sandbox_seconds: 900, active_days: 7, retention_days_after_completion: 7 },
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
    const posts: Array<{ headers: Record<string, string>; body: { source: Record<string, unknown>; preview_digest: string } }> = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/repositories") return json({ repositories: [repository] });
      if (url === "/api/v1/credentials") return json({ credentials: [] });
      if (url === previewPath) return json(preview);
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
    if (issue) await user.selectOptions(screen.getByLabelText("Saved credential"), "run-scoped-key");
    await user.type(screen.getByLabelText("Task"), "Fix the off-by-one in pager");
    await user.click(screen.getByRole("button", { name: "Review task" }));
    const heading = await screen.findByRole("heading", { name: "Review task inputs" });
    await waitFor(() => expect(heading).toHaveFocus());
    expect(screen.getByText(preview.source_sha)).toBeInTheDocument();
    expect(screen.getByText(preview.test_command)).toBeInTheDocument();
    expect(posts).toHaveLength(0);
    await user.click(screen.getByRole("button", { name: "Submit task" }));

    await screen.findByText("run detail opened");
    expect(posts).toHaveLength(1);
    expect(posts[0].headers["X-CSRF-Token"]).toBe("csrf-test-token");
    expect(posts[0].headers["Idempotency-Key"]).toMatch(/^console-[0-9a-f-]{36}$/);
    expect(posts[0].body.source).toMatchObject({ registration_id: 7, task: "Fix the off-by-one in pager" });
    expect(posts[0].body.source.kind).toBe(issue ? "issue" : "free_text");
    expect(posts[0].body.source.issue_number).toBe(issue);
    expect(posts[0].body.source.use_run_scoped_key).toBe(issue ? true : undefined);
    expect(posts[0].body.preview_digest).toBe(preview.preview_digest);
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
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url === "/api/v1/repositories") return json({ repositories: [repository] });
      if (url === "/api/v1/credentials") return json({ credentials: [] });
      if (url === previewPath) {
        return json({ code: "public_admission_disabled", message: "Task admission is not open yet.", retryable: true, request_id: "req-1" }, 503);
      }
      return json({ runs: [] });
    }));
    renderPage();

    await user.selectOptions(await screen.findByLabelText("Repository"), "7");
    await user.type(screen.getByLabelText("Task"), "Do something small");
    await user.click(screen.getByRole("button", { name: "Review task" }));

    expect(await screen.findByRole("alert", { name: "Could not preview task" })).toHaveTextContent("public_admission_disabled");
    expect(screen.getByRole("button", { name: "Review task" })).toBeEnabled();
  });

  it("asks the user to review a changed preview instead of automatically submitting", async () => {
    const user = userEvent.setup();
    let previews = 0;
    const posts: Array<{ preview_digest: string; source: { request_id: string } }> = [];
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url === "/api/v1/repositories") return json({ repositories: [repository] });
      if (url === "/api/v1/credentials") return json({ credentials: [] });
      if (url === previewPath) return json(++previews === 1 ? preview : {
        ...preview, source_sha: "e".repeat(40), preview_digest: "d".repeat(64),
      });
      if (url === "/api/v1/runs" && init?.method === "POST") {
        posts.push(JSON.parse(String(init.body)));
        return json({ code: "admission_preview_stale", message: "Review the current revision.", retryable: false, request_id: "req-2" }, 409);
      }
      return json({ runs: [] });
    }));
    renderPage();

    await user.selectOptions(await screen.findByLabelText("Repository"), "7");
    await user.type(screen.getByLabelText("Task"), "Do something small");
    await user.click(screen.getByRole("button", { name: "Review task" }));
    await user.click(await screen.findByRole("button", { name: "Submit task" }));
    expect(await screen.findByRole("alert", { name: "Could not submit task" })).toHaveTextContent("admission_preview_stale");
    await user.click(screen.getByRole("button", { name: "Review task" }));
    expect(await screen.findByText("e".repeat(40))).toBeInTheDocument();
    expect(posts).toHaveLength(1);
    await user.click(screen.getByRole("button", { name: "Submit task" }));
    await waitFor(() => expect(posts).toHaveLength(2));
    expect(posts[1].preview_digest).toBe("d".repeat(64));
    expect(posts[1].source.request_id).not.toBe(posts[0].source.request_id);
  });

  it("offers GitHub sign-in when unauthenticated", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => json({ code: "authentication_required", message: "Sign in", retryable: false, request_id: "r" }, 401)));
    renderPage();
    expect(await screen.findByRole("link", { name: "Sign in with GitHub" })).toHaveAttribute("href", "/api/v1/auth/github/start");
  });
});
