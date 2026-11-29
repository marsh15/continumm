import { useEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "react-router";
import {
  ApiError,
  getAdmissionPreview,
  getRepositories,
  getRepositoryCredentials,
  getRuns,
  githubSignInPath,
  submitRun,
  type AdmissionPreview,
  type RepositoryCredential,
  type RepositoryRegistration,
} from "../api/client";
import { ErrorDisplay } from "./ErrorDisplay";
import { formatTimestamp, humanize, statusTone } from "./RunDetailPage";

const runsKey = ["runs"] as const;
const MAX_TASK_BYTES = 16_384;
const RUN_SCOPED_KEY = "run-scoped-key";
const previewConflicts = new Set(["admission_preview_stale", "repository_defaults_changed", "repository_eligibility_stale"]);

function isUnauthenticated(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

function newAttempt() {
  const id = crypto.randomUUID();
  return { requestId: id, idempotencyKey: `console-${id}` };
}

function TaskPreview({ preview, headingRef }: {
  preview: AdmissionPreview;
  headingRef: React.RefObject<HTMLHeadingElement | null>;
}) {
  const provider = preview.provider === "openai" ? "OpenAI" : "Anthropic";
  const limits = preview.limits;
  return (
    <section aria-labelledby="task-preview-title">
      <h3 id="task-preview-title" ref={headingRef} tabIndex={-1}>Review task inputs</h3>
      <dl className="run-facts">
        <div><dt>Repository and branch</dt><dd>{preview.repository} · {preview.base_branch}</dd></div>
        <div><dt>Base revision</dt><dd><code>{preview.source_sha}</code></dd></div>
        <div><dt>Profile and test command</dt><dd>{preview.profile_id} v{preview.profile_version} · <code>{preview.test_command}</code></dd></div>
        <div><dt>Provider and model</dt><dd>{provider} · {preview.model_id}</dd></div>
        <div><dt>Run limits</dt><dd>{limits.model_requests.toLocaleString()} model requests, {limits.input_tokens.toLocaleString()} input tokens, {limits.output_tokens.toLocaleString()} output tokens, and {limits.sandbox_seconds.toLocaleString()} sandbox seconds</dd></div>
        <div><dt>Retention</dt><dd>Active for up to {limits.active_days} days. Run content expires {limits.retention_days_after_completion} days after the run ends.</dd></div>
      </dl>
      <p className="repository-section-copy">Continumm sends your task and relevant repository inputs to {provider}. Model usage can be billed to the account that owns the API key. The provider applies its own data retention policy.</p>
    </section>
  );
}

function NewTaskForm({
  repositories,
  credentials,
}: {
  repositories: RepositoryRegistration[];
  credentials: RepositoryCredential[];
}) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [registrationId, setRegistrationId] = useState("");
  const [credentialId, setCredentialId] = useState("");
  const [issueNumber, setIssueNumber] = useState("");
  const [task, setTask] = useState("");
  const [formError, setFormError] = useState<{ field: string; message: string } | null>(null);
  const repositoryRef = useRef<HTMLSelectElement>(null);
  const issueRef = useRef<HTMLInputElement>(null);
  const taskRef = useRef<HTMLTextAreaElement>(null);
  const previewHeading = useRef<HTMLHeadingElement>(null);
  // Resubmitting unchanged content reuses the identities so a lost response is adopted; any edit starts a new request.
  const attempt = useRef(newAttempt());
  const preview = useMutation({ mutationFn: getAdmissionPreview });
  const mutation = useMutation({
    mutationFn: ({ issue, previewDigest, ...input }: {
      registration_id: number; task: string; credential_id?: string; issue?: number;
      previewDigest: string; use_run_scoped_key?: true;
    }) => {
      const base = { ...input, request_id: attempt.current.requestId };
      return submitRun(issue === undefined ? { ...base, kind: "free_text" } : {
        ...base, kind: "issue", issue_number: issue,
      }, attempt.current.idempotencyKey, previewDigest);
    },
    onSuccess: async (result) => {
      attempt.current = newAttempt();
      await queryClient.invalidateQueries({ queryKey: runsKey });
      navigate(`/runs/${result.run_id}`);
    },
    onError: (error) => {
      if (error instanceof ApiError && previewConflicts.has(error.body.code)) {
        attempt.current = newAttempt();
        preview.reset();
      }
    },
  });
  useEffect(() => {
    if (preview.data) previewHeading.current?.focus();
  }, [preview.data]);
  const isPending = mutation.isPending || preview.isPending;
  const selected = repositories.find((repository) => String(repository.id) === registrationId);
  const matchingCredentials = credentials.filter((credential) => (
    credential.provider === selected?.provider &&
    (!credential.expires_at || Date.parse(credential.expires_at) > Date.now())
  ));
  const selectedCredential = matchingCredentials.find((key) => key.credential_id === credentialId);
  const useRunScopedKey = credentialId === RUN_SCOPED_KEY;

  function edit(field: string) {
    attempt.current = newAttempt();
    preview.reset();
    mutation.reset();
    if (formError?.field === field) setFormError(null);
  }

  function errorProps(field: string) {
    return formError?.field === field
      ? { "aria-invalid": true, "aria-describedby": "task-form-error" }
      : {};
  }

  function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (isPending) return;
    if (!selected) {
      setFormError({ field: "repository", message: "Choose a registered repository." });
      repositoryRef.current?.focus();
      return;
    }
    const issueText = issueNumber.trim();
    const issue = Number(issueText);
    if (issueText && (!/^[1-9][0-9]*$/.test(issueText) || issue > 2_147_483_647)) {
      setFormError({ field: "issue", message: "Enter a valid GitHub issue number." });
      issueRef.current?.focus();
      return;
    }
    if (credentialId && !selectedCredential && !useRunScopedKey) {
      setFormError({ field: "credential", message: "Choose an active saved credential or use the repository default." });
      return;
    }
    const trimmed = task.trim();
    if (!trimmed) {
      setFormError({ field: "task", message: "Describe the task you want done." });
      taskRef.current?.focus();
      return;
    }
    if (new TextEncoder().encode(trimmed).length > MAX_TASK_BYTES) {
      setFormError({ field: "task", message: "Keep the task description within 16 KiB." });
      taskRef.current?.focus();
      return;
    }
    setFormError(null);
    if (!preview.data) {
      mutation.reset();
      preview.mutate(selected.id);
      return;
    }
    mutation.mutate({
      registration_id: selected.id,
      task: trimmed,
      issue: issueText ? issue : undefined,
      credential_id: selectedCredential?.credential_id,
      use_run_scoped_key: useRunScopedKey ? true : undefined,
      previewDigest: preview.data.preview_digest,
    });
  }

  return (
    <section className="repository-register-section task-composer" aria-labelledby="new-task-title">
      <div className="repository-section-heading">
        <div><h2 id="new-task-title">Submit a task</h2></div>
      </div>
      <p className="repository-section-copy">
        Describe a small, bounded change. The repository, test profile and provider come from its registration.
        Review the pinned repository revision and run limits before submitting.
      </p>
      {repositories.length === 0 ? (
        <p className="repository-message">
          Register a repository first in <Link to="/settings/repositories">Repositories</Link>.
        </p>
      ) : (
        <form className="repository-register-form" onSubmit={submit} noValidate>
          <div className="repository-form-grid">
            <div className="field-group">
              <label htmlFor="task-repository">Repository</label>
              <select
                id="task-repository"
                ref={repositoryRef}
                value={registrationId}
                {...errorProps("repository")}
                onChange={(event) => { edit("repository"); setRegistrationId(event.target.value); setCredentialId(""); }}
                disabled={isPending}
              >
                <option value="">Choose a repository</option>
                {repositories.map((repository) => (
                  <option key={repository.id} value={repository.id}>
                    {repository.full_name} · {repository.eligibility.status}
                  </option>
                ))}
              </select>
            </div>
            <div className="field-group">
              <label htmlFor="task-credential">Saved credential</label>
              <select id="task-credential" value={credentialId} {...errorProps("credential")} onChange={(event) => { edit("credential"); setCredentialId(event.target.value); }} disabled={isPending || !selected}>
                <option value="">Use the repository default</option>
                <option value={RUN_SCOPED_KEY}>Enter a key for this run after admission</option>
                {credentialId && !selectedCredential && !useRunScopedKey ? <option value={credentialId} disabled>Selected credential unavailable</option> : null}
                {matchingCredentials.map((credential) => (
                  <option key={credential.credential_id} value={credential.credential_id}>
                    {credential.provider} · {credential.credential_id.slice(0, 8)}…
                  </option>
                ))}
              </select>
            </div>
            <div className="field-group">
              <label htmlFor="task-issue">GitHub issue number (optional)</label>
              <input
                id="task-issue"
                ref={issueRef}
                inputMode="numeric"
                value={issueNumber}
                {...errorProps("issue")}
                onChange={(event) => { edit("issue"); setIssueNumber(event.target.value); }}
                disabled={isPending}
              />
            </div>
          </div>
          <div className="field-group task-field">
            <label htmlFor="task-text">Task</label>
            <textarea
              ref={taskRef}
              id="task-text"
              rows={6}
              maxLength={MAX_TASK_BYTES}
              value={task}
              {...errorProps("task")}
              onChange={(event) => { edit("task"); setTask(event.target.value); }}
              disabled={isPending}
            />
          </div>
          {formError ? <p className="field-error" id="task-form-error" role="alert">{formError.message}</p> : null}
          {preview.data ? (
            <>
              <TaskPreview preview={preview.data} headingRef={previewHeading} />
              <button className="text-button repository-primary-action" type="submit" disabled={isPending}>
                {mutation.isPending ? "Submitting task…" : "Submit task"}
              </button>
            </>
          ) : (
            <button className="text-button repository-primary-action" type="submit" disabled={isPending}>
              {preview.isPending ? "Loading preview…" : "Review task"}
            </button>
          )}
        </form>
      )}
      {preview.isError ? <ErrorDisplay error={preview.error} title="Could not preview task" /> : null}
      {mutation.isError ? <ErrorDisplay error={mutation.error} title="Could not submit task" /> : null}
    </section>
  );
}

export function RunsPage() {
  const runsQuery = useQuery({ queryKey: runsKey, queryFn: ({ signal }) => getRuns(signal), retry: false });
  const repositoriesQuery = useQuery({
    queryKey: ["repositories"],
    queryFn: ({ signal }) => getRepositories(signal),
    retry: false,
  });
  const credentialsQuery = useQuery({
    queryKey: ["repository-credentials"],
    queryFn: ({ signal }) => getRepositoryCredentials(signal),
    retry: false,
  });
  const unauthenticated = [runsQuery, repositoriesQuery, credentialsQuery].some((query) => isUnauthenticated(query.error));
  const taskSetupError = repositoriesQuery.error ?? credentialsQuery.error;

  return (
    <main id="main-content" tabIndex={-1} className="page-shell repositories-page">
      <section className="repositories-intro" aria-labelledby="runs-title">
        <h1 id="runs-title">Tasks</h1>
        <p className="intro-copy">Submit a bounded coding task, follow its progress, and review the result before anything is published.</p>
      </section>

      {unauthenticated ? (
        <section className="repository-signin" aria-labelledby="runs-signin-title">
          <h2 id="runs-signin-title">Sign in with GitHub to submit tasks</h2>
          <p>Tasks belong to your connected GitHub account.</p>
          <a className="text-button" href={githubSignInPath}>Sign in with GitHub</a>
        </section>
      ) : (
        <>
          {taskSetupError ? (
            <section className="repository-register-section" aria-label="Task setup">
              <ErrorDisplay error={taskSetupError} title="Could not load task setup" />
              <button className="text-button" type="button" onClick={() => void Promise.all([
                repositoriesQuery.refetch(), credentialsQuery.refetch(),
              ])}>Retry loading task setup</button>
            </section>
          ) : repositoriesQuery.data && credentialsQuery.data ? (
            <NewTaskForm repositories={repositoriesQuery.data.repositories} credentials={credentialsQuery.data.credentials} />
          ) : <p className="repository-message" role="status">Loading task setup…</p>}
          <section className="repository-list-section" aria-labelledby="run-list-title">
            <div className="repository-section-heading">
              <div><h2 id="run-list-title">Recent tasks</h2></div>
              <button className="text-button" type="button" onClick={() => void runsQuery.refetch()} disabled={runsQuery.isFetching}>
                {runsQuery.isFetching ? "Refreshing…" : "Refresh list"}
              </button>
            </div>
            {runsQuery.isPending ? <p className="repository-message" role="status">Loading tasks…</p> : null}
            {runsQuery.isError ? (
              <div className="repository-load-error">
                <ErrorDisplay error={runsQuery.error} title="Could not load tasks" />
                <button className="text-button" type="button" onClick={() => void runsQuery.refetch()}>Retry loading tasks</button>
              </div>
            ) : null}
            {runsQuery.data && runsQuery.data.runs.length === 0 ? (
              <p className="repository-message">No tasks yet. Submit one above.</p>
            ) : null}
            {runsQuery.data && runsQuery.data.runs.length > 0 ? (
              <ul className="repository-list run-ledger" aria-label="Recent tasks">
                <li className="run-ledger-header" aria-hidden="true">
                  <span>Task</span><span>Status</span><span>Created</span><span />
                </li>
                {runsQuery.data.runs.map((run) => (
                  <li key={run.run_id} className="run-list-item">
                    <span className="run-ledger-name">
                      <Link to={`/runs/${run.run_id}`}>{run.repository ?? "Repository unavailable"}{run.issue_number ? ` #${run.issue_number}` : ""}</Link>
                      <code className="run-ledger-id">{run.run_id.slice(0, 8)}</code>
                    </span>
                    <span className={`run-status run-status-${statusTone(run.status)}`}>{humanize(run.status)}</span>
                    <time dateTime={run.created_at}>{formatTimestamp(run.created_at)}</time>
                    {run.status === "waiting_approval" ? <Link className="run-ledger-action" to={`/runs/${run.run_id}/review`}>Review</Link> : <span />}
                  </li>
                ))}
              </ul>
            ) : null}
          </section>
        </>
      )}
    </main>
  );
}
