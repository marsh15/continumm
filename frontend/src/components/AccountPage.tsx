import { useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router";
import { ApiError, deleteAccount, getSession, githubSignInPath, type SessionInfo } from "../api/client";
import { ErrorDisplay } from "./ErrorDisplay";

export const sessionKey = ["session"] as const;

/** React Query keeps the previous account when a refetch fails, so a 401 has to be data. */
export async function fetchSession(signal: AbortSignal): Promise<SessionInfo | null> {
  try {
    return await getSession(signal);
  } catch (error) {
    if (error instanceof ApiError && error.status === 401) return null;
    throw error;
  }
}

export function AccountPage() {
  const queryClient = useQueryClient();
  const session = useQuery({ queryKey: sessionKey, queryFn: ({ signal }) => fetchSession(signal), retry: false, staleTime: 60_000 });
  const [confirming, setConfirming] = useState(false);
  const trigger = useRef<HTMLButtonElement>(null);
  const confirm = useRef<HTMLButtonElement>(null);
  const mutation = useMutation({
    mutationFn: deleteAccount,
    onSuccess: async () => {
      await queryClient.cancelQueries();
      queryClient.removeQueries({ predicate: (query) => query.queryKey[0] !== sessionKey[0] });
      queryClient.setQueryData<SessionInfo | null>(sessionKey, null);
    },
  });

  return (
    <main id="main-content" tabIndex={-1} className="page-shell repositories-page">
      <h1>Account</h1>
      {mutation.isSuccess ? (
        <section className="run-delete-section" aria-labelledby="account-deletion-result">
          <h2 id="account-deletion-result">Account deletion accepted</h2>
          <p role="status">{mutation.data.state === "complete"
            ? "Your account access has been revoked and service cleanup is complete."
            : "Your account access has been revoked. Service cleanup is pending."}</p>
          <Link to="/" className="text-link">Return to service status</Link>
        </section>
      ) : session.data || mutation.isPending ? (
        <section className="run-delete-section" aria-labelledby="account-deletion-title">
          <h2 id="account-deletion-title">Delete account</h2>
          <p>Deleting your account revokes access to runs and saved keys and schedules content cleanup. GitHub and model providers may retain copies under their own policies.</p>
          <div className="run-delete-actions">
            <button className="text-button is-danger-quiet" type="button" ref={trigger} hidden={confirming} onClick={() => {
              setConfirming(true);
              requestAnimationFrame(() => confirm.current?.focus());
            }}>Delete account</button>
            {confirming ? (
              <>
                <button className="text-button is-danger" type="button" ref={confirm} disabled={mutation.isPending} onClick={() => mutation.mutate()}>
                  {mutation.isPending ? "Deleting…" : "Confirm account deletion"}
                </button>
                <button className="text-button" type="button" disabled={mutation.isPending} onClick={() => {
                  mutation.reset();
                  setConfirming(false);
                  requestAnimationFrame(() => trigger.current?.focus());
                }}>Keep account</button>
              </>
            ) : null}
          </div>
          {mutation.isError ? <ErrorDisplay error={mutation.error} title="Could not delete account" /> : null}
        </section>
      ) : session.isPending ? <p role="status">Loading account…</p> :
        session.error instanceof ApiError && session.error.status !== 401 ? (
          <ErrorDisplay error={session.error} title="Could not load account" />
        ) : <a href={githubSignInPath}>Sign in with GitHub to manage your account</a>}
    </main>
  );
}
