import { useEffect, useMemo, useRef, useState } from "react";
import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useParams } from "react-router";
import {
  ApiError,
  cancelRun,
  deleteRun,
  getRepositoryCredentials,
  getRunEventPage,
  getRunExternalEffects,
  getRunSnapshot,
  reconcileRunExternalEffect,
  replaceRunCredential,
  RUN_EVENT_PAGE_SIZE,
  type ExternalEffect,
  type ExternalEffectReconcileResponse,
  type RunEvent,
  type RunSnapshot,
} from "../api/client";
import { mergeBySequence } from "../api/sequence";
import { ErrorDisplay } from "./ErrorDisplay";
import { RunArtifactDownloads } from "./RunArtifactDownloads";
import { latestReason, RECENT_EVENTS, statusGuidance } from "./runGuidance";
import { useAccessDenied } from "./useAccessDenied";
import {
  runEventPagesQueryKey,
  runSnapshotQueryKey,
  useRunEventStream,
} from "./useRunEventStream";

const MAX_EVENT_PAGES = 10;
const githubPullRequestUrl = /^https:\/\/github\.com\/[A-Za-z0-9-]+\/[A-Za-z0-9_.-]+\/pull\/[1-9][0-9]*$/;

const externalEffectsQueryKey = (runId: string) => ["run", runId, "external-effects"] as const;

function externalEffectKindLabel(effect: ExternalEffect): string {
  switch (effect.kind) {
    case "external_operation": return "External operation";
    case "dispatch_intent": return "Dispatch intent";
    case "resource_reservation": return "Resource reservation";
    case "cleanup_intent": return "Cleanup intent";
  }
}

function externalEffectStatusLabel(status: ExternalEffect["status"]): string {
  switch (status) {
    case "prepared": return "Dispatch not confirmed";
    case "dispatching": return "Dispatch may still be in progress";
    case "unknown": return "Outcome unknown";
    case "conflict": return "Conflicting evidence";
    case "reserved": return "Reservation unresolved";
    case "pending": return "Cleanup pending";
  }
}

function reconcileMessage(result: ExternalEffectReconcileResponse): string {
  switch (result.status) {
    case "adopted": return "Matching outcome found and recorded as evidence.";
    case "closed": return "The matching pull request is closed; evidence was recorded.";
    case "merged": return "The matching pull request is merged; evidence was recorded.";
    case "unknown": return "The outcome is still unknown. No matching result was confirmed.";
    case "unavailable": return "The outcome could not be checked. The effect remains unresolved.";
    case "conflict": return "Conflicting evidence was found. The effect remains unresolved.";
    case "not_dispatched": return "No dispatch was recorded for this effect.";
    case "not_started": return "This effect did not start.";
    case "definitely_failed": return "The effect is confirmed as failed.";
  }
}

function ExternalEffectResult({ result }: { result: ExternalEffectReconcileResponse }) {
  const message = reconcileMessage(result);
  const link = result.pr_url && githubPullRequestUrl.test(result.pr_url)
    ? result.pr_url
    : undefined;

  return (
    <div className="external-effect-result" role="status" aria-live="polite">
      <p className="external-effect-result-id">Investigation result for effect <code>{result.effect_id}</code></p>
      <p>{message}</p>
      {link && result.pr_number ? (
        <a href={link} target="_blank" rel="noreferrer">View pull request #{result.pr_number}</a>
      ) : null}
    </div>
  );
}

function ExternalEffectsSection({ runId }: { runId: string }) {
  const queryClient = useQueryClient();
  const effectsQuery = useQuery({
    queryKey: externalEffectsQueryKey(runId),
    queryFn: ({ signal }) => getRunExternalEffects(runId, signal),
    retry: false,
    staleTime: 0,
    refetchOnMount: "always",
  });
  const reconcileMutation = useMutation({
    mutationFn: (effectId: string) => reconcileRunExternalEffect(runId, effectId),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: externalEffectsQueryKey(runId) }),
  });

  return (
    <section className="external-effects-section" aria-labelledby="external-effects-heading">
      <div className="run-section-heading external-effects-heading">
        <div>
          <h2 id="external-effects-heading">Unresolved effects</h2>
        </div>
        <button
          className="text-button"
          type="button"
          onClick={() => void effectsQuery.refetch()}
          disabled={effectsQuery.isFetching}
        >
          {effectsQuery.isFetching ? "Refreshing…" : "Refresh effects"}
        </button>
      </div>
      <p className="external-effects-intro">
        These effects are tracked separately from the run status. Investigation reads the remote outcome and records matching evidence. Recorded PR state shows the last observation and may have changed since.
      </p>

      {effectsQuery.isPending ? (
        <p className="timeline-message" role="status">Checking for unresolved external effects…</p>
      ) : effectsQuery.isError ? (
        <div>
          <p className="external-effects-error" role="alert">
            Could not load external effect status. The run remains unchanged.
          </p>
          <button className="text-button retry-button" type="button" onClick={() => void effectsQuery.refetch()}>
            Retry loading effects
          </button>
        </div>
      ) : effectsQuery.data?.effects.length === 0 ? (
        <p className="timeline-message" role="status">
          {effectsQuery.data.truncated
            ? "No unresolved effects are visible in the partial result. The full list is not available."
            : "No unresolved external effects."}
        </p>
      ) : (
        <>
          <ul className="external-effects-list" aria-label="Unresolved external effects">
            {effectsQuery.data?.effects.map((effect) => {
              const isInvestigating = reconcileMutation.isPending && reconcileMutation.variables === effect.effect_id;
              const hasError = reconcileMutation.isError && reconcileMutation.variables === effect.effect_id;
              const evidenceUrl = effect.evidence.pr_url && githubPullRequestUrl.test(effect.evidence.pr_url)
                ? effect.evidence.pr_url
                : undefined;

              return (
                <li key={effect.effect_id} className="external-effect-item">
                  <div className="external-effect-topline">
                    <div>
                      <h3>{externalEffectKindLabel(effect)}</h3>
                      <p className="external-effect-id">Effect ID <code>{effect.effect_id}</code></p>
                    </div>
                    <span className="external-effect-status">{externalEffectStatusLabel(effect.status)}</span>
                  </div>
                  <dl className="external-effect-facts">
                    <div><dt>Created</dt><dd><time dateTime={effect.created_at}>{formatTimestamp(effect.created_at)}</time></dd></div>
                    {effect.updated_at ? <div><dt>Last updated</dt><dd><time dateTime={effect.updated_at}>{formatTimestamp(effect.updated_at)}</time></dd></div> : null}
                    {effect.evidence.pr_number ? <div><dt>Pull request</dt><dd>{evidenceUrl ? <a href={evidenceUrl} target="_blank" rel="noreferrer">#{effect.evidence.pr_number}</a> : `#${effect.evidence.pr_number}`}</dd></div> : null}
                    {effect.evidence.pr_state ? <div><dt>Recorded PR state</dt><dd>{humanize(effect.evidence.pr_state)}</dd></div> : null}
                  </dl>
                  <div className="external-effect-actions">
                    {effect.can_reconcile ? (
                      <>
                        <button
                          className="text-button"
                          type="button"
                          onClick={() => reconcileMutation.mutate(effect.effect_id)}
                          disabled={reconcileMutation.isPending}
                          aria-describedby={`external-effect-help-${effect.effect_id}`}
                        >
                          {isInvestigating ? "Investigating…" : "Investigate outcome"}
                        </button>
                        <p id={`external-effect-help-${effect.effect_id}`}>
                          Check for an existing matching result and record it as evidence if found.
                        </p>
                      </>
                    ) : (
                      <p>This effect needs service-side review. No investigation action is available here.</p>
                    )}
                  </div>
                  {hasError ? (
                    <p className="external-effects-error" role="alert">
                      Could not investigate this effect. It remains unresolved; you can try again later.
                    </p>
                  ) : null}
                </li>
              );
            })}
          </ul>
          {effectsQuery.data?.truncated ? (
            <p className="timeline-limit" role="status">The list is incomplete. More unresolved effects may exist.</p>
          ) : null}
        </>
      )}
      {reconcileMutation.data ? (
        <ExternalEffectResult result={reconcileMutation.data} />
      ) : null}
    </section>
  );
}

export function humanize(value: string): string {
  return value
    .replace(/[._]+/g, " ")
    .replace(/\b\w/g, (letter) => letter.toUpperCase());
}

export function formatTimestamp(value: string): string {
  const date = new Date(value);
  return Number.isNaN(date.valueOf())
    ? value
    : new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" }).format(date);
}

export function statusTone(status: RunSnapshot["status"]): string {
  if (status === "succeeded") return "positive";
  if (status === "failed" || status === "cancelled" || status === "expired" || status === "needs_attention") {
    return "negative";
  }
  if (status.startsWith("waiting_")) return "waiting";
  return "active";
}

const humanizedEventValues = new Set(["status", "target_run_status", "failure_class", "replay_policy"]);

function RunTimelineEvent({ event }: { event: RunEvent }) {
  const details = Object.entries(event.data).filter(([, value]) =>
    ["string", "number", "boolean"].includes(typeof value),
  );

  return (
    <li className="timeline-event">
      <span className="timeline-marker" aria-hidden="true" />
      <article>
        <div className="timeline-event-heading">
          <h3>{humanize(event.type)}</h3>
          <time dateTime={event.occurred_at} title={event.occurred_at}>
            {formatTimestamp(event.occurred_at)}
          </time>
        </div>
        <p className="timeline-sequence">
          Event <code>#{event.sequence}</code>
        </p>
        {details.length > 0 ? (
          <dl className="timeline-details">
            {details.map(([key, value]) => (
              <div key={key}>
                <dt>{humanize(key)}</dt>
                <dd>
                  {key.endsWith("_id") && typeof value === "string" ? (
                    <code>{value}</code>
                  ) : typeof value === "boolean" ? (
                    value ? "Yes" : "No"
                  ) : typeof value === "string" && humanizedEventValues.has(key) ? (
                    humanize(value)
                  ) : (
                    String(value)
                  )}
                </dd>
              </div>
            ))}
          </dl>
        ) : null}
      </article>
    </li>
  );
}

function StreamStatus({
  connection,
  notice,
  reconnect,
  historyPending,
  historyError,
  terminal,
}: {
  connection: ReturnType<typeof useRunEventStream>["connection"];
  notice: string | null;
  reconnect: () => void;
  historyPending: boolean;
  historyError: boolean;
  terminal: boolean;
}) {
  const statusText = historyError
    ? "Live updates paused"
    : historyPending
    ? "Checking event history"
    : connection === "connected"
      ? "Live updates connected"
      : connection === "reconnecting"
        ? "Reconnecting to live updates"
        : connection === "syncing"
          ? "Refreshing run history"
          : connection === "ended"
          ? "Live updates ended"
          : connection === "disconnected"
            ? "Live updates disconnected"
            : "Connecting to live updates";

  return (
    <div className="stream-status-row">
      <p className={`stream-status stream-status-${connection}`} role="status" aria-live="polite">
        <span className="status-dot" aria-hidden="true" />
        <span>{statusText}</span>
        {terminal ? <span className="stream-terminal-note"> · terminal run</span> : null}
      </p>
      {notice ? <p className="stream-notice">{notice}</p> : null}
      {connection === "disconnected" && !historyPending ? (
        <button className="text-button" type="button" onClick={reconnect}>
          Reconnect
        </button>
      ) : null}
    </div>
  );
}

function DeleteRunSection({ runId }: { runId: string }) {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [confirming, setConfirming] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);
  const confirm = useRef<HTMLButtonElement>(null);
  const mutation = useMutation({
    mutationFn: () => deleteRun(runId),
    onSuccess: async () => {
      navigate("/runs");
      queryClient.removeQueries({ predicate: (query) => query.queryKey.includes(runId) });
      await queryClient.invalidateQueries({ queryKey: ["runs"], exact: true });
    },
  });
  return (
    <section className="run-delete-section" aria-labelledby="run-delete-heading">
      <h2 id="run-delete-heading">Delete this run</h2>
      <p className="timeline-message">
        Deleting stops the run if it is still active and makes its task content inaccessible immediately.
        Effects already sent to GitHub are not reversed.
      </p>
      <div className="run-delete-actions">
        <button
          className="text-button is-danger-quiet"
          type="button"
          ref={trigger}
          hidden={confirming}
          onClick={() => {
            setConfirming(true);
            requestAnimationFrame(() => confirm.current?.focus());
          }}
        >Delete run</button>
        {confirming ? (
          <>
            <button className="text-button is-danger" type="button" ref={confirm} onClick={() => mutation.mutate()} disabled={mutation.isPending}>
              {mutation.isPending ? "Deleting…" : "Confirm delete"}
            </button>
            <button className="text-button" type="button" disabled={mutation.isPending} onClick={() => {
              setConfirming(false);
              requestAnimationFrame(() => trigger.current?.focus());
            }}>Keep run</button>
          </>
        ) : null}
      </div>
      {mutation.isError ? <ErrorDisplay error={mutation.error} title="Could not delete run" /> : null}
    </section>
  );
}

function CancelRunSection({ runId, refresh }: { runId: string; refresh: () => Promise<void> }) {
  const queryClient = useQueryClient();
  const [confirming, setConfirming] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);
  const confirm = useRef<HTMLButtonElement>(null);
  const mutation = useMutation({
    mutationFn: () => cancelRun(runId),
    onSuccess: async () => {
      await Promise.all([
        refresh(),
        queryClient.invalidateQueries({ queryKey: externalEffectsQueryKey(runId) }),
      ]);
    },
  });

  return (
    <section className="run-delete-section" aria-labelledby="run-cancel-heading">
      <h2 id="run-cancel-heading">Cancel this run</h2>
      <p className="timeline-message">
        Cancellation stops new work and keeps the run history. Actions already sent to GitHub may still need investigation.
      </p>
      <div className="run-delete-actions">
        <button
          className="text-button is-danger-quiet"
          type="button"
          ref={trigger}
          hidden={confirming}
          onClick={() => {
            setConfirming(true);
            requestAnimationFrame(() => confirm.current?.focus());
          }}
        >Cancel run</button>
        {confirming ? (
          <>
            <button className="text-button is-danger" type="button" ref={confirm} onClick={() => mutation.mutate()} disabled={mutation.isPending}>
              {mutation.isPending ? "Cancelling…" : "Confirm cancellation"}
            </button>
            <button className="text-button" type="button" disabled={mutation.isPending} onClick={() => {
              mutation.reset();
              setConfirming(false);
              requestAnimationFrame(() => trigger.current?.focus());
            }}>Keep run active</button>
          </>
        ) : null}
      </div>
      {mutation.isError ? <ErrorDisplay error={mutation.error} title="Could not cancel run" /> : null}
    </section>
  );
}

function RunCredentialSection({ runId, provider, credentialRevision, refresh }: {
  runId: string;
  provider: RunSnapshot["provider"];
  credentialRevision: number | null;
  refresh: () => Promise<void>;
}) {
  const [credentialId, setCredentialId] = useState("");
  const runKeyInput = useRef<HTMLInputElement>(null);
  const credentials = useQuery({
    queryKey: ["repository-credentials"],
    queryFn: ({ signal }) => getRepositoryCredentials(signal),
    retry: false,
  });
  const mutation = useMutation({
    mutationFn: (id: string | null) => {
      if (credentialRevision === null) throw new Error("Credential revision unavailable");
      if (id !== null) {
        return replaceRunCredential(runId, { credential_id: id, credential_revision: credentialRevision });
      }
      const input = runKeyInput.current;
      if (!input?.value) throw new Error("Provider key required");
      const apiKey = input.value;
      input.value = "";
      return replaceRunCredential(runId, { api_key: apiKey, credential_revision: credentialRevision });
    },
    onSuccess: refresh,
    onError: (error) => {
      if (error instanceof ApiError && error.body.code === "credential_binding_changed") return refresh();
    },
  });
  const providerName = provider === "openai" ? "OpenAI" : provider === "anthropic" ? "Anthropic" : null;
  const matching = credentials.data?.credentials.filter((credential) => (
    (!provider || credential.provider === provider) &&
    (!credential.expires_at || Date.parse(credential.expires_at) > Date.now())
  )) ?? [];
  const selected = matching.find((credential) => credential.credential_id === credentialId);
  const disabled = credentialRevision === null || mutation.isPending;

  return (
    <section className="run-delete-section" aria-labelledby="run-credential-heading">
      <h2 id="run-credential-heading">Resume with a saved key</h2>
      <p className="timeline-message">
        {providerName ? `This run needs an active ${providerName} key.` : "This run needs an active key for its selected provider."}{" "}
        Save a new key in <Link to="/settings/repositories">Repositories</Link> if needed, then return here to resume this run.
      </p>
      {credentials.isPending ? <p className="repository-message" role="status">Loading saved keys…</p> : null}
      {credentials.isError ? (
        <>
          <ErrorDisplay error={credentials.error} title="Could not load saved keys" />
          <button className="text-button" type="button" onClick={() => void credentials.refetch()} disabled={credentials.isFetching}>
            Retry loading keys
          </button>
        </>
      ) : null}
      {credentials.isSuccess && matching.length === 0 ? <p className="repository-message">No matching saved keys.</p> : null}
      {credentials.isSuccess && matching.length > 0 ? (
        <form className="repository-register-form" onSubmit={(event) => {
          event.preventDefault();
          if (selected && !disabled) mutation.mutate(selected.credential_id);
        }}>
          <div className="field-group">
            <label htmlFor="run-credential">Saved API key</label>
            <select id="run-credential" value={selected?.credential_id ?? ""} onChange={(event) => {
              mutation.reset();
              setCredentialId(event.target.value);
            }} disabled={disabled}>
              <option value="">Choose a saved key</option>
              {matching.map((credential) => (
                <option key={credential.credential_id} value={credential.credential_id}>
                  {credential.provider === "openai" ? "OpenAI" : "Anthropic"} · {credential.credential_id.slice(0, 8)}…
                </option>
              ))}
            </select>
          </div>
          <button className="text-button" type="submit" disabled={!selected || disabled}>
            {mutation.isPending && mutation.variables !== null ? "Resuming…" : "Resume run"}
          </button>
        </form>
      ) : null}
      <form className="repository-register-form" onSubmit={(event) => {
        event.preventDefault();
        if (!disabled) mutation.mutate(null);
      }}>
        <div className="field-group">
          <label htmlFor="run-scoped-key">API key for this run only</label>
          <input id="run-scoped-key" type="password" ref={runKeyInput} required maxLength={4096}
            autoComplete="off" spellCheck={false} disabled={disabled} aria-describedby="run-scoped-key-help" />
          <p id="run-scoped-key-help" className="timeline-message">This key expires with the run and is excluded from saved keys.</p>
        </div>
        <button className="text-button" type="submit" disabled={disabled}>
          {mutation.isPending && mutation.variables === null ? "Resuming…" : "Use key for this run"}
        </button>
      </form>
      {credentialRevision === null ? <p className="timeline-message" role="status">Credential replacement is unavailable for this run.</p> : null}
      {mutation.isError ? <ErrorDisplay error={mutation.error} title="Could not resume run" /> : null}
    </section>
  );
}

function RunDetailForRun({ runId }: { runId: string }) {
  const queryClient = useQueryClient();
  async function refreshRun() {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: runSnapshotQueryKey(runId) }),
      queryClient.invalidateQueries({ queryKey: ["runs"], exact: true }),
    ]);
  }
  const snapshotQuery = useQuery({
    queryKey: runSnapshotQueryKey(runId),
    queryFn: ({ signal }) => getRunSnapshot(runId, signal),
    retry: false,
    staleTime: 0,
    refetchOnMount: "always",
  });
  const eventPagesQuery = useInfiniteQuery({
    queryKey: runEventPagesQueryKey(runId),
    queryFn: ({ pageParam, signal }) => getRunEventPage(runId, pageParam, signal),
    initialPageParam: "0" as string,
    getNextPageParam: (lastPage) => lastPage.next_cursor ?? undefined,
    enabled: snapshotQuery.data !== undefined,
    retry: false,
    staleTime: 0,
    refetchOnMount: "always",
  });
  const reconciledGaps = useRef(new Set<string>());
  const [reconcilingHistory, setReconcilingHistory] = useState(false);
  const pendingGapCursor = eventPagesQuery.data?.pages.find(
    (page) => page.history_gap && !reconciledGaps.current.has(page.after_sequence),
  )?.after_sequence;

  useEffect(() => {
    if (pendingGapCursor === undefined) return;
    reconciledGaps.current.add(pendingGapCursor);
    setReconcilingHistory(true);
    // Snapshot first: pages read after it cannot miss an event its watermark counts.
    void snapshotQuery.refetch().then(() => eventPagesQuery.refetch()).finally(() => {
      setReconcilingHistory(false);
    });
  }, [eventPagesQuery.refetch, pendingGapCursor, snapshotQuery.refetch]);

  const streamEnabled =
    snapshotQuery.isFetchedAfterMount &&
    eventPagesQuery.isFetchedAfterMount &&
    eventPagesQuery.isSuccess &&
    !reconcilingHistory &&
    pendingGapCursor === undefined;
  const stream = useRunEventStream(
    runId,
    snapshotQuery.data?.event_watermark ?? "0",
    streamEnabled,
  );
  const status = snapshotQuery.data?.status;
  const previousStatus = useRef(status);
  useEffect(() => {
    if (!status) return;
    if (previousStatus.current && previousStatus.current !== status) {
      void queryClient.invalidateQueries({ queryKey: externalEffectsQueryKey(runId) });
    }
    previousStatus.current = status;
  }, [queryClient, runId, status]);
  const snapshotDenied = useAccessDenied(snapshotQuery);
  const historyDenied = useAccessDenied(eventPagesQuery);
  const accessDenied = snapshotDenied || historyDenied;
  // A long history loads oldest first, so a stopped run's last events are read separately.
  const watermark = snapshotQuery.data?.event_watermark ?? "0";
  const latestEventsQuery = useQuery({
    queryKey: ["runs", runId, "latest-events", watermark],
    queryFn: ({ signal }) => {
      const after = BigInt(watermark) - BigInt(RECENT_EVENTS);
      return getRunEventPage(runId, String(after > 0n ? after : 0n), signal);
    },
    enabled: eventPagesQuery.hasNextPage && status !== undefined && status !== "queued" && status !== "running",
    retry: false,
  });
  const historyEvents = eventPagesQuery.data?.pages.flatMap((page) => page.events) ?? [];
  const events = useMemo(
    () => mergeBySequence(historyEvents, stream.liveEvents),
    [historyEvents, stream.liveEvents],
  );
  const hasHistoryGap = eventPagesQuery.data?.pages.some((page) => page.history_gap) ?? false;
  const hasLoadedMaximum = (eventPagesQuery.data?.pages.length ?? 0) >= MAX_EVENT_PAGES;
  const canLoadMore = eventPagesQuery.hasNextPage && !hasLoadedMaximum;
  const snapshot = snapshotQuery.data;
  const historyUnavailable = eventPagesQuery.isPending || reconcilingHistory || pendingGapCursor !== undefined;
  const terminal = snapshot?.status === "succeeded" || snapshot?.status === "failed" || snapshot?.status === "cancelled" || snapshot?.status === "expired";

  if (snapshotQuery.isPending || !snapshotQuery.isFetchedAfterMount) {
    return (
      <main id="main-content" tabIndex={-1} className="page-shell run-page">
        <h1>Loading run</h1>
        <p className="run-loading" role="status">Loading the current run snapshot…</p>
      </main>
    );
  }

  if (accessDenied || !snapshot) {
    return (
      <main id="main-content" tabIndex={-1} className="page-shell run-page">
        <h1>Run unavailable</h1>
        <ErrorDisplay error={snapshotQuery.error ?? eventPagesQuery.error} title="Could not load this run" />
        <button className="text-button retry-button" type="button" onClick={() => {
          void snapshotQuery.refetch();
          if (eventPagesQuery.isError) void eventPagesQuery.refetch();
        }}>
          Retry loading run
        </button>
      </main>
    );
  }

  const guidance = statusGuidance(snapshot.status);
  const newestEvents = eventPagesQuery.hasNextPage
    ? mergeBySequence(latestEventsQuery.data?.events ?? [], stream.liveEvents)
    : events;
  const reason = latestReason(snapshot.status, newestEvents);

  return (
    <main id="main-content" tabIndex={-1} className="page-shell run-page">
      <nav className="breadcrumb" aria-label="Breadcrumb">
        <Link to="/runs">Tasks</Link>
        <span aria-hidden="true">/</span>
        <span aria-current="page"><code>{snapshot.run_id.slice(0, 8)}</code></span>
      </nav>
      <div className="run-page-heading">
        <div>
          <h1>Current run</h1>
        </div>
        <div className="run-heading-links">
          {snapshot.status === "waiting_approval" ? (
            <Link to={`/runs/${encodeURIComponent(runId)}/review`} className="review-route-link">Review candidate</Link>
          ) : null}
          {snapshot.status === "succeeded" && snapshot.pull_request_url && githubPullRequestUrl.test(snapshot.pull_request_url) ? (
            <a href={snapshot.pull_request_url} className="review-route-link" target="_blank" rel="noreferrer">Open published pull request</a>
          ) : null}
        </div>
      </div>

      <p className="run-id-line">
        <span>Run ID</span>
        <code>{snapshot.run_id}</code>
      </p>

      {snapshotQuery.isError ? (
        <>
          <ErrorDisplay error={snapshotQuery.error} title="Could not refresh this run" />
          <button className="text-button retry-button" type="button" onClick={() => void snapshotQuery.refetch()}>
            Retry refreshing run
          </button>
        </>
      ) : null}

      <section className="run-snapshot" aria-labelledby="run-snapshot-heading">
        <div className="run-section-heading">
          <div>
            <h2 id="run-snapshot-heading">Current state</h2>
          </div>
          <button
            className="text-button"
            type="button"
            onClick={() => void snapshotQuery.refetch()}
            disabled={snapshotQuery.isFetching}
          >
            {snapshotQuery.isFetching ? "Refreshing…" : "Refresh status"}
          </button>
        </div>
        <dl className="run-facts">
          <div>
            <dt>Status</dt>
            <dd>
              <span className={`run-status run-status-${statusTone(snapshot.status)}`} role="status">
                {humanize(snapshot.status)}
              </span>
            </dd>
          </div>
          <div><dt>Revision</dt><dd>{snapshot.revision}</dd></div>
          <div>
            <dt>Created</dt>
            <dd><time dateTime={snapshot.created_at}>{formatTimestamp(snapshot.created_at)}</time></dd>
          </div>
          <div>
            <dt>Deadline</dt>
            <dd>
              {snapshot.deadline_at ? (
                <time dateTime={snapshot.deadline_at}>{formatTimestamp(snapshot.deadline_at)}</time>
              ) : "No deadline recorded"}
            </dd>
          </div>
          <div>
            <dt>Content access expires</dt>
            <dd>{snapshot.content_expires_at ? (
              <time dateTime={snapshot.content_expires_at}>{formatTimestamp(snapshot.content_expires_at)}</time>
            ) : "Not recorded for this run"}</dd>
          </div>
          <div><dt>Latest event sequence</dt><dd><code>{snapshot.event_watermark}</code></dd></div>
        </dl>
        {guidance ? <p className="review-notice">{guidance}</p> : null}
        {reason ? <p className="review-notice">{reason}</p> : null}
      </section>

      {snapshot.status === "waiting_credentials" ? (
        <RunCredentialSection key={snapshot.credential_revision ?? "unknown"} runId={runId} provider={snapshot.provider}
          credentialRevision={snapshot.credential_revision ?? null} refresh={refreshRun} />
      ) : null}
      {snapshot.status === "succeeded" ? <RunArtifactDownloads runId={runId} /> : null}

      <section className="timeline-section" aria-labelledby="event-history-heading">
        <div className="run-section-heading timeline-section-heading">
          <div>
            <h2 id="event-history-heading">Event history</h2>
          </div>
          <StreamStatus
            connection={stream.connection}
            notice={stream.notice}
            reconnect={stream.reconnect}
            historyPending={historyUnavailable}
            historyError={eventPagesQuery.isError}
            terminal={terminal}
          />
        </div>

        {hasHistoryGap ? (
          <p className="history-gap" role="status">
            Earlier event history is unavailable. This view shows the events the service still retains.
          </p>
        ) : null}
        {eventPagesQuery.isError ? (
          <>
            <ErrorDisplay error={eventPagesQuery.error} title="Could not load event history" />
            <button
              className="text-button retry-button"
              type="button"
              onClick={() => void Promise.all([snapshotQuery.refetch(), eventPagesQuery.refetch()])}
            >
              Retry event history
            </button>
          </>
        ) : null}
        {eventPagesQuery.isPending || reconcilingHistory ? (
          <p className="timeline-message" role="status">
            {reconcilingHistory ? "Checking the current snapshot and retained events…" : "Loading committed events…"}
          </p>
        ) : events.length === 0 ? (
          eventPagesQuery.isError ? null : (
            <p className="timeline-message">
              {hasHistoryGap
                ? "No events are available in the retained history."
                : "No events have been recorded for this run yet."}
            </p>
          )
        ) : (
          <ol className="run-timeline" aria-label="Run event history">
            {events.map((event) => <RunTimelineEvent key={event.sequence} event={event} />)}
          </ol>
        )}

        {canLoadMore ? (
          <button
            className="text-button load-more-button"
            type="button"
            onClick={() => void eventPagesQuery.fetchNextPage()}
            disabled={eventPagesQuery.isFetchingNextPage}
          >
            {eventPagesQuery.isFetchingNextPage ? "Loading more events…" : "Load more events"}
          </button>
        ) : null}
        {eventPagesQuery.hasNextPage && hasLoadedMaximum ? (
          <p className="timeline-limit" role="status">
            This view keeps at most {MAX_EVENT_PAGES * RUN_EVENT_PAGE_SIZE} saved events. The live buffer is also bounded.
          </p>
        ) : null}
        {eventPagesQuery.isFetchingNextPage ? (
          <p className="visually-hidden" role="status">Loading the next event page…</p>
        ) : null}
      </section>

      <ExternalEffectsSection runId={runId} />

      {!terminal ? <CancelRunSection runId={runId} refresh={refreshRun} /> : null}
      <DeleteRunSection runId={runId} />
    </main>
  );
}

export function RunDetailPage() {
  const { runId } = useParams();
  if (!runId) {
    return (
      <main id="main-content" tabIndex={-1} className="page-shell run-page">
        <h1>Run unavailable</h1>
        <p className="timeline-message">A run ID is required to open this page.</p>
      </main>
    );
  }
  return <RunDetailForRun key={runId} runId={runId} />;
}
