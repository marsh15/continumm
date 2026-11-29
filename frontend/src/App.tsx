import { useQuery } from "@tanstack/react-query";
import { Link, NavLink, Route, Routes, useLocation } from "react-router";
import React, { useEffect, useRef } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { getLiveness, getReadiness, getSession, githubSignInPath, logout } from "./api/client";
import { AccountPage, sessionKey } from "./components/AccountPage";
import { RunsPage } from "./components/RunsPage";
import { RunDetailPage } from "./components/RunDetailPage";
import { ReviewPage } from "./components/ReviewPage";
import { ServiceCheck } from "./components/ServiceCheck";
import { RepositoriesPage } from "./components/RepositoriesPage";
import { OperatorPage } from "./components/OperatorPage";

function FoundationPage() {
  const live = useQuery({
    queryKey: ["health", "live"],
    queryFn: getLiveness,
    retry: false,
    refetchInterval: 30_000,
  });
  const ready = useQuery({
    queryKey: ["health", "ready"],
    queryFn: getReadiness,
    retry: false,
    refetchInterval: 30_000,
  });

  const summary = live.isError || ready.isError
    ? { tone: "negative", text: "A service check is failing" }
    : live.isPending || ready.isPending
      ? { tone: "pending", text: "Running service checks" }
      : { tone: "positive", text: "Process and database checks passing" };

  return (
    <main id="main-content" tabIndex={-1} className="page-shell status-page">
      <section className="intro" aria-labelledby="page-title">
        <h1 id="page-title">The foundation is taking shape.</h1>
        <p className="intro-copy">
          Continumm is building a service that helps developers turn bounded coding tasks into
          reviewed pull requests. The public service has not launched.
        </p>
        <p className="intro-copy">
          The local demonstration uses fixture-supplied changes and simulated publication;
          it does not generate code with a model or create a GitHub pull request.
        </p>
      </section>

      <section className="status-section" aria-labelledby="status-title">
        <div className="section-heading">
          <div className="status-summary">
            <h2 id="status-title">Live checks</h2>
            <p className={`status-summary-line tone-${summary.tone}`} aria-live="polite">
              <span className="status-summary-dot" aria-hidden="true" />
              {summary.text}
            </p>
          </div>
          <span className="refresh-note">Refreshes every 30 seconds</span>
        </div>
        <div className="checks-grid">
          <ServiceCheck label="Process" endpoint="GET /health/live" query={live} />
          <ServiceCheck label="Readiness" endpoint="GET /health/ready" query={ready} />
        </div>
        <p className="checks-note">Readiness checks database connectivity; it does not mean task submission or publication is available.</p>
      </section>

      <footer className="page-footer">
        <span>Continumm</span>
        <span>Foundation status · {new Date().getFullYear()}</span>
      </footer>
    </main>
  );
}

function SessionControls() {
  const queryClient = useQueryClient();
  const session = useQuery({ queryKey: sessionKey, queryFn: ({ signal }) => getSession(signal), retry: false, staleTime: 60_000 });
  const signOut = useMutation({
    mutationFn: logout,
    onSuccess: () => {
      queryClient.clear();
      window.location.assign("/");
    },
  });
  if (session.data) {
    const login = session.data.login;
    return (
      <div className="session-controls">
        <div className="session-identity">
          <span className="session-avatar" aria-hidden="true">{login.slice(0, 1).toUpperCase()}</span>
          <span className="session-name">
            <span className="session-caption">Signed in as</span> <strong>{login}</strong>
          </span>
        </div>
        <div className="session-actions">
          <NavLink to="/settings/account" className="session-link">Account</NavLink>
          <button className="session-signout" type="button" onClick={() => signOut.mutate()} disabled={signOut.isPending}>
            {signOut.isPending ? "Signing out…" : "Sign out"}
          </button>
        </div>
        {signOut.isError && (
          <span className="session-error" role="alert">Could not sign out. Try again.</span>
        )}
      </div>
    );
  }
  if (session.isError || session.data === null) {
    return <a className="session-signin" href={githubSignInPath}><GitHubIcon />Sign in with GitHub</a>;
  }
  return null;
}

function Icon({ children }: { children: React.ReactNode }) {
  return (
    <svg className="nav-icon" viewBox="0 0 20 20" width="18" height="18" fill="none" stroke="currentColor"
      strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true" focusable="false">
      {children}
    </svg>
  );
}

const StatusIcon = () => <Icon><path d="M2.5 10h3l2-5 4 10 2-5h4" /></Icon>;
const TasksIcon = () => <Icon><rect x="3" y="3" width="14" height="14" rx="3" /><path d="m6.5 10 2.2 2.2L13.5 7.5" /></Icon>;
const ReposIcon = () => <Icon><path d="M5 3.5h9.5v13H5a1.5 1.5 0 0 1-1.5-1.5V5A1.5 1.5 0 0 1 5 3.5Z" /><path d="M3.5 14.5A1.5 1.5 0 0 1 5 13h9.5" /><path d="M7 6.5h4.5" /></Icon>;

function GitHubIcon() {
  return (
    <svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true" focusable="false" fill="currentColor">
      <path d="M8 0a8 8 0 0 0-2.53 15.59c.4.07.55-.17.55-.38v-1.33c-2.23.48-2.7-1.07-2.7-1.07-.36-.92-.89-1.17-.89-1.17-.73-.5.06-.49.06-.49.8.06 1.23.83 1.23.83.71 1.22 1.87.87 2.33.66.07-.52.28-.87.5-1.07-1.78-.2-3.65-.89-3.65-3.95 0-.87.31-1.59.83-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82a7.6 7.6 0 0 1 4 0c1.53-1.03 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.28.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48v2.2c0 .21.15.46.55.38A8 8 0 0 0 8 0Z" />
    </svg>
  );
}

function BrandMark() {
  return (
    <svg className="brand-mark" viewBox="0 0 24 24" width="24" height="24" aria-hidden="true" focusable="false">
      <rect width="24" height="24" rx="6.5" fill="var(--brand-tile)" />
      <path d="M16.6 8.2a5.6 5.6 0 1 0 0 7.6" fill="none" stroke="var(--brand-glyph)" strokeWidth="2.1" strokeLinecap="round" />
      <circle cx="16.6" cy="12" r="1.55" fill="var(--brand-dot)" />
    </svg>
  );
}

function UnknownPage() {
  return (
    <main id="main-content" tabIndex={-1} className="page-shell not-found">
      <p className="not-found-code" aria-hidden="true">404</p>
      <h1>This page is not part of the current foundation.</h1>
      <Link to="/" className="text-link">
        Return to service status
      </Link>
    </main>
  );
}

export function App() {
  const { pathname } = useLocation();
  const previousPath = useRef(pathname);
  useEffect(() => {
    const title = pathname.endsWith("/review") ? "Candidate review"
      : pathname.startsWith("/runs/") ? "Run"
      : pathname === "/runs" ? "Tasks"
      : pathname === "/settings/repositories" ? "Repositories"
      : pathname === "/settings/account" ? "Account"
      : pathname === "/operations" ? "Operations"
      : pathname === "/" ? "Service status" : "Page not found";
    document.title = `${title} · Continumm`;
    if (previousPath.current !== pathname) {
      document.getElementById("main-content")?.focus();
      previousPath.current = pathname;
    }
  }, [pathname]);
  return (
    <div className="app-frame">
      <a className="skip-link" href="#main-content">Skip to main content</a>
      <header className="app-sidebar">
        <div className="sidebar-top">
          <Link to="/" className="brand">
            <BrandMark />
            <span className="brand-name">Continumm</span>
          </Link>
          <span className="not-launched">Not launched</span>
        </div>
        <nav className="app-navigation" aria-label="Main navigation">
          <NavLink to="/" end><StatusIcon /><span>Status</span></NavLink>
          <NavLink to="/runs"><TasksIcon /><span>Tasks</span></NavLink>
          <NavLink to="/settings/repositories"><ReposIcon /><span>Repositories</span></NavLink>
        </nav>
        <div className="sidebar-session">
          <SessionControls />
        </div>
      </header>
      <div className="app-main">
      <Routes>
        <Route path="/" element={<FoundationPage />} />
        <Route path="/settings/repositories" element={<RepositoriesPage />} />
        <Route path="/settings/account" element={<AccountPage />} />
        <Route path="/operations" element={<OperatorPage />} />
        <Route path="/runs" element={<RunsPage />} />
        <Route path="/runs/:runId" element={<RunDetailPage />} />
        <Route path="/runs/:runId/review" element={<ReviewPage />} />
        <Route path="*" element={<UnknownPage />} />
      </Routes>
      </div>
    </div>
  );
}
