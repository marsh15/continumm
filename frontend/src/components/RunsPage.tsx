import { useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "react-router";
import {
  ApiError,
  getRepositories,
  getRepositoryCredentials,
  getRuns,
  githubSignInPath,
  submitRun,
  type RepositoryCredential,
  type RepositoryRegistration,
} from "../api/client";
import { ErrorDisplay } from "./ErrorDisplay";
import { formatTimestamp, humanize, statusTone } from "./RunDetailPage";

const runsKey = ["runs"] as const;
const MAX_TASK_LENGTH = 16_000;

function isUnauthenticated(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

function newAttempt() {
  const id = crypto.randomUUID();
  return { requestId: id, idempotencyKey: `console-${id}` };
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
  const [task, setTask] = useState("");
  const [formError, setFormError] = useState("");
  const taskRef = useRef<HTMLTextAreaElement>(null);
  // Resubmitting unchanged content reuses the identities so a lost response is adopted; any edit starts a new request.
  const attempt = useRef(newAttempt());
  const mutation = useMutation({
    mutationFn: (input: { registration_id: number; task: string; credential_id?: string }) =>
      submitRun({ ...input, request_id: attempt.current.requestId }, attempt.current.idempotencyKey),
    onSuccess: async (result) => {
      attempt.current = newAttempt();
      await queryClient.invalidateQueries({ queryKey: runsKey });
      navigate(`/runs/${result.run_id}`);
    },
  });
  const selected = repositories.find((repository) => String(repository.id) === registrationId);
  const matchingCredentials = credentials.filter((credential) => !selected?.provider || credential.provider === selected.provider);

  function submit(event: React.FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!selected) {
      setFormError("Choose a registered repository.");
      return;
    }
    const trimmed = task.trim();
    if (!trimmed) {
      setFormError("Describe the task you want done.");
      taskRef.current?.focus();
      return;
    }
    setFormError("");
    const input: { registration_id: number; task: string; credential_id?: string } = {
      registration_id: selected.id,
      task: trimmed,
    };
    if (credentialId) input.credential_id = credentialId;
    mutation.mutate(input);
  }

  return (
    <section className="repository-register-section" aria-labelledby="new-task-title">
      <div className="repository-section-heading">
        <div><p className="eyebrow">Task</p><h2 id="new-task-title">Submit a task</h2></div>
      </div>
      <p className="repository-section-copy">
        Describe a small, bounded change. The repository, test profile and provider come from its registration.
        Your task text and repository source are sent to the chosen provider.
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
                value={registrationId}
                onChange={(event) => { attempt.current = newAttempt(); setRegistrationId(event.target.value); setCredentialId(""); }}
                disabled={mutation.isPending}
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
              <select id="task-credential" value={credentialId} onChange={(event) => { attempt.current = newAttempt(); setCredentialId(event.target.value); }} disabled={mutation.isPending || !selected}>
                <option value="">Use the repository default</option>
                {matchingCredentials.map((credential) => (
                  <option key={credential.credential_id} value={credential.credential_id}>
                    {credential.provider} · {credential.credential_id.slice(0, 8)}…
                  </option>
                ))}
              </select>
            </div>
          </div>
          <div className="field-group task-field">
            <label htmlFor="task-text">Task</label>
            <textarea
              ref={taskRef}
              id="task-text"
              rows={6}
              maxLength={MAX_TASK_LENGTH}
              value={task}
              aria-invalid={formError ? "true" : undefined}
              aria-describedby={formError ? "task-error" : undefined}
              onChange={(event) => { attempt.current = newAttempt(); setTask(event.target.value); }}
              disabled={mutation.isPending}
            />
            {formError ? <span className="field-error" id="task-error" role="alert">{formError}</span> : null}
          </div>
          <button className="text-button repository-primary-action" type="submit" disabled={mutation.isPending}>
            {mutation.isPending ? "Submitting task…" : "Submit task"}
          </button>
        </form>
      )}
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

  return (
    <main id="main-content" tabIndex={-1} className="page-shell repositories-page">
      <section className="repositories-intro" aria-labelledby="runs-title">
        <p className="eyebrow">Workspace</p>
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
          <NewTaskForm
            repositories={repositoriesQuery.data?.repositories ?? []}
            credentials={credentialsQuery.data?.credentials ?? []}
          />
          <section className="repository-list-section" aria-labelledby="run-list-title">
            <div className="repository-section-heading">
              <div><p className="eyebrow">Your account</p><h2 id="run-list-title">Recent tasks</h2></div>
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
              <ul className="repository-list" aria-label="Recent tasks">
                {runsQuery.data.runs.map((run) => (
                  <li key={run.run_id} className="run-list-item">
                    <Link to={`/runs/${run.run_id}`}>{run.repository ?? "Repository unavailable"}{run.issue_number ? ` #${run.issue_number}` : ""}</Link>
                    <span className={`run-status run-status-${statusTone(run.status)}`}>{humanize(run.status)}</span>
                    <time dateTime={run.created_at}>{formatTimestamp(run.created_at)}</time>
                    {run.status === "waiting_approval" ? <Link to={`/runs/${run.run_id}/review`}>Review</Link> : null}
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
