import { useId } from "react";
import { useMutation, useQuery } from "@tanstack/react-query";
import { ApiError } from "../api/client";
import { ErrorDisplay } from "./ErrorDisplay";

type DownloadKind = "patch" | "evidence";
type PublishedArtifacts = { artifact_id: string; expires_at: string };

const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/;

async function requestArtifact(path: string, signal?: AbortSignal): Promise<Response> {
  const response = await fetch(path, { credentials: "same-origin", signal });
  if (response.ok) return response;
  const body: unknown = await response.json().catch(() => null);
  if (typeof body === "object" && body !== null &&
    "code" in body && typeof body.code === "string" &&
    "message" in body && typeof body.message === "string" &&
    "retryable" in body && typeof body.retryable === "boolean" &&
    "request_id" in body && typeof body.request_id === "string") {
    throw new ApiError(response.status, {
      code: body.code, message: body.message, retryable: body.retryable, request_id: body.request_id,
    });
  }
  throw new ApiError(response.status, {
    code: "artifact_request_failed",
    message: "The service could not complete the artifact request.",
    retryable: response.status === 429 || response.status >= 500,
    request_id: response.headers.get("X-Request-ID") ?? "unavailable",
  });
}

async function findArtifacts(runId: string, signal: AbortSignal): Promise<PublishedArtifacts> {
  const response = await requestArtifact(`/api/v1/runs/${encodeURIComponent(runId)}/artifacts`, signal);
  const value: unknown = await response.json();
  if (typeof value !== "object" || value === null ||
    !("artifact_id" in value) || typeof value.artifact_id !== "string" || !uuid.test(value.artifact_id) ||
    !("expires_at" in value) || typeof value.expires_at !== "string" || !Number.isFinite(Date.parse(value.expires_at))) {
    throw new Error("Invalid published artifact metadata.");
  }
  return { artifact_id: value.artifact_id, expires_at: value.expires_at };
}

async function downloadArtifact(artifactId: string, runId: string, kind: DownloadKind): Promise<void> {
  const response = await requestArtifact(`/api/v1/artifacts/${artifactId}/download?kind=${kind}`);
  const expectedType = kind === "patch" ? "text/x-diff" : "application/json";
  if (response.headers.get("content-type")?.split(";")[0] !== expectedType ||
    !response.headers.get("content-disposition")?.startsWith("attachment;")) {
    throw new Error("Invalid artifact download response.");
  }
  const file = await response.blob();
  const uri = URL.createObjectURL(file);
  const link = document.createElement("a");
  link.href = uri;
  link.download = `continumm-${runId}-${kind}.${kind === "patch" ? "patch" : "json"}`;
  document.body.append(link);
  try {
    link.click();
  } finally {
    link.remove();
    window.setTimeout(() => URL.revokeObjectURL(uri), 0);
  }
}

export function RunArtifactDownloads({ runId }: { runId: string }) {
  const headingId = useId();
  const artifacts = useQuery({
    queryKey: ["published-artifacts", runId],
    queryFn: ({ signal }) => findArtifacts(runId, signal),
    retry: false,
  });
  const download = useMutation({
    mutationFn: ({ id, kind }: { id: string; kind: DownloadKind }) => downloadArtifact(id, runId, kind),
  });
  const visible = artifacts.isError ? undefined : artifacts.data;
  return (
    <section className="run-delete-section" aria-labelledby={headingId}>
      <h2 id={headingId}>Published artifacts</h2>
      {artifacts.isPending ? <p role="status">Checking for published artifacts…</p> : null}
      {artifacts.isError ? (
        <>
          <ErrorDisplay error={artifacts.error} title="Could not find published artifacts" />
          <button className="text-button" type="button" onClick={() => void artifacts.refetch()}>
            Check again
          </button>
        </>
      ) : null}
      {visible ? (
        <>
          <p>Available until <time dateTime={visible.expires_at}>
            {new Date(visible.expires_at).toLocaleString()}
          </time>.</p>
          <div className="run-delete-actions">
            <button
              className="text-button"
              type="button"
              disabled={download.isPending}
              onClick={() => download.mutate({ id: visible.artifact_id, kind: "patch" })}
            >Download approved patch</button>
            <button
              className="text-button"
              type="button"
              disabled={download.isPending}
              onClick={() => download.mutate({ id: visible.artifact_id, kind: "evidence" })}
            >Download validation evidence</button>
          </div>
        </>
      ) : null}
      {download.isPending ? <p role="status">Preparing the requested download…</p> : null}
      {download.isError ? <ErrorDisplay error={download.error} title="Could not download artifact" /> : null}
    </section>
  );
}
