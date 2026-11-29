import type { UseQueryResult } from "@tanstack/react-query";
import type { HealthBody } from "../api/client";
import { ErrorDisplay } from "./ErrorDisplay";

type ServiceCheckProps = {
  label: string;
  endpoint: string;
  query: UseQueryResult<HealthBody, Error>;
};

function formatCheckedAt(timestamp: number): string {
  return new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" }).format(timestamp);
}

export function ServiceCheck({ label, endpoint, query }: ServiceCheckProps) {
  return (
    <section className="service-check" aria-labelledby={`${label}-heading`}>
      <div className="service-check-heading">
        <h3 id={`${label}-heading`}>{label}</h3>
        <code className="check-endpoint">{endpoint}</code>
      </div>
      {query.isPending ? (
        <p className="check-message" role="status">
          Checking the service…
        </p>
      ) : query.isError ? (
        <ErrorDisplay error={query.error} title={`${label} check failed`} />
      ) : (
        <p className="check-result">
          <span className="status-dot" aria-hidden="true" />
          <span>{query.data.status === "ok" ? "Available" : "Ready"}</span>
          <code>{query.data.status}</code>
        </p>
      )}
      {query.dataUpdatedAt > 0 || query.errorUpdatedAt > 0 ? (
        <p className="check-time">
          {query.isFetching ? "Checking now…" : (
            <>Checked <time dateTime={new Date(Math.max(query.dataUpdatedAt, query.errorUpdatedAt)).toISOString()}>
              {formatCheckedAt(Math.max(query.dataUpdatedAt, query.errorUpdatedAt))}
            </time></>
          )}
        </p>
      ) : null}
    </section>
  );
}
