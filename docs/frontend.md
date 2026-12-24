# Frontend console

The root route is a status page. It does not imply that sign-in, run creation, or publication are configured. Its live checks read `/health/live` and `/health/ready`; readiness checks runtime database connectivity and displays an API error and request ID when it fails.

The console routes are `/runs` (task list and task submission), `/runs/:runId` (snapshot and committed event history), `/runs/:runId/review`, `/settings/repositories` (saved provider keys and repository defaults), `/settings/account` (sign-out and account deletion) and `/operations` (operators only). The header reads `GET /api/v1/auth/session` and shows either the signed-in GitHub login with a CSRF-protected sign-out, or a link to `/api/v1/auth/github/start`. GitHub sign-in needs server configuration; without it the API answers 401 and every page shows an access error or a sign-in prompt. After sign-in the console opens at its start page, not at the link that was first requested.

If a sign-out request fails, the header announces the failure and keeps the
sign-out button available for retry. The console clears its session cache after
the API confirms sign-out.

Provider keys are submitted through `POST /api/v1/credentials` with an explicit saved-key opt-in and revoked through `DELETE /api/v1/credentials/{id}`. The key is encrypted before storage, never returned, and the form field is cleared after saving. Task submission calls `POST /api/v1/runs` with a stable `Idempotency-Key` and request ID that are reused when unchanged content is resubmitted, so a lost response is adopted rather than duplicated. While `CONTINUUM_ENABLE_PUBLIC_ADMISSION=0` the API answers `public_admission_disabled` and the form shows that error. Deleting a run (`DELETE /api/v1/runs/{id}`) cancels it if active and makes its content inaccessible; effects already sent to GitHub are not reversed.

## Reference lock and decision ledger

Refero MCP research was unavailable for this task. The direct-build reference is the product direction in [plan §10.5](process/plan.md#105-screens-and-interaction), supported by the bundled Refero craft guidance on work-tool typography, restrained color, focus states, semantic controls, and async status announcements.

| Decision | Source and role | Application |
|---|---|---|
| "Precision instrument" direction: warm paper canvas, ink text, one indigo-ink accent | Chosen in the 2026-11 console redesign; extends plan §10.5's restrained work-tool direction | Accent appears only on primary actions, links, the active nav icon and keyboard focus |
| Left sidebar app shell with active navigation state | Console redesign; scanability for a multi-page work tool | `NavLink` sets `aria-current="page"`; below 860px the sidebar becomes a sticky top bar with a scrollable nav row |
| Semantic tokens with light and dark palettes | Console redesign | `styles.css` defines `--canvas`, `--surface`, `--ink`, `--accent`, and positive/warning/danger triplets, with a `prefers-color-scheme: dark` palette; legacy names (`--blue`, `--red`) alias them |
| Instrument Sans (bundled from `@fontsource-variable/instrument-sans`, OFL) at compact 13–15px; system monospace only for IDs, digests and diffs | Console redesign; plan §10.5 work-tool typography | No runtime font requests. Headings use weight and size, never section labels above headings; tabular numerals in data |
| Breadcrumbs on run and review pages | Console redesign; wayfinding between task, run and review | `Tasks / <short run ID> / Review`, with `aria-current` on the current page |
| Structured diff viewer | Console redesign; review is the product's core decision | Each diff line is classified (file, meta, hunk, add, delete, context) with old and new line numbers drawn by CSS, so copied text is unchanged |
| Task ledger and composer | Console redesign | Recent tasks render as one panel with column headers, short run IDs and a whole-row link; task submission sits in its own composer panel |
| Run page order: state, history, effects, then irreversible controls | Console redesign; information architecture | Cancel and delete sit last, behind a two-step confirmation |
| Hairline structure; panels only where data is grouped | Plan §10.5 | Facts and metrics render as one hairline-divided panel; sections are separated by spacing and a single rule |
| Status as a tinted pill with a colored dot plus text | Plan §10.5 accessibility requirement | Color is never the only signal; active runs pulse unless reduced motion is requested |
| Three button tiers | Console redesign | Primary (accent fill), secondary (neutral outline), destructive (red text trigger, solid red confirm step) |
| Keyboard focus, labelled structure, responsive stacking, reduced motion | Plan §10.5 | Visible focus rings from the accent; one page-enter motion, removed under `prefers-reduced-motion` |
| No bitmap imagery | No image-led reference or product evidence | Brand mark and nav icons are authored inline SVG |

The status page keeps its compact live-check row. Run detail shows a causal timeline only for the run ID supplied in the URL and only from API responses. It must not gain sample runs, timeline entries, aggregate metrics, or success wording without corresponding API evidence.

## Frontend and API contract

The app uses React, TypeScript, Vite, React Router, and TanStack Query. `frontend/openapi.json` is exported from the FastAPI app by `scripts/export_openapi.py`; `frontend/src/api/generated.ts` is generated from that committed schema with `openapi-typescript`. Application code imports endpoint and error types from the generated file. Do not maintain a second handwritten API model.

API errors use `code`, `message`, `retryable`, and `request_id`; the server also returns the request ID in `X-Request-ID`. The typed client validates health, run snapshot, event page, and event payload responses against the generated types before rendering them. An unexpected HTML page or unknown status cannot appear as available, and the timeline displays only the backend's allowlisted event metadata.

Run event sequence numbers and cursors stay as decimal strings. The client uses `BigInt` to order and deduplicate them without losing PostgreSQL `int8` precision. Event history loads in pages of 50, with a maximum of 10 saved pages and a bounded 500-event live buffer. The “Load more events” control advances the history cursor; the run snapshot remains the source of current status.

The same-origin `EventSource` uses the session cookie and listens for `run.event`, `history.reset`, and `stream.error`. A committed event advances the timeline and triggers a run snapshot refetch. Duplicate replay is ignored. A sequence gap or reset closes the current source, refetches the snapshot and then the loaded event pages, and starts a replacement stream at the refreshed watermark. Native reconnects preserve `Last-Event-ID`; new sources start from the latest snapshot watermark. The server ends every stream after 60 seconds; the client renews such a stream quietly, and stops with “Live updates ended” once a finished run's last event has arrived. Streams that fail early use bounded exponential delays, stop after three failed attempts, and then require a user retry. A closed stream rechecks the run but keeps loaded data on screen if that check fails. An authentication event, or a 401 or 404 answer when the page reads the run, its history, or its review, removes the private details. Unmounting or changing the run closes the stream.

FastAPI serves the Vite production output from `frontend/dist` in a local checkout and `/app/static` in the container. Only files resolved within that static directory are served. Extensionless browser routes receive the SPA shell; missing `/api`, `/auth`, and `/health` routes remain JSON errors.

From Tasks, select a registered repository and optionally enter its GitHub issue
number. Review the current branch, commit, test command, provider, limits and
retention before submitting. If the admission inputs change, review the new preview.

When a run stops or pauses, its page explains the state and, for a known
`reason_code`, the cause. When a long history is not fully loaded, the page reads
a stopped run's last events separately to find it. The recent task list shows the newest runs only; it has
no paging.

A run waiting for a provider key can resume with an active saved key or a key
provided for that run. The run page also supports cancellation and displays
unresolved external effects. After confirmed publication, it links to the observed
GitHub PR and offers the approved patch and validation evidence until expiry.
Downloads require current repository access and may be rate-limited.
Signed-in owners can request account deletion from Account. The deletion response
distinguishes revoked access from pending service cleanup.

## Local commands

Run the API and Vite in separate terminals:

```sh
make bootstrap
make dev
```

```sh
make dev-web
```

Vite proxies health and API requests to `127.0.0.1:8000`. To refresh the checked-in schema and types after a backend contract change, run `make openapi`. `make frontend-openapi-check` detects schema or generated type drift; `make test-ui` also runs the frontend type check and component tests. `make build` compiles the frontend and creates the production Docker image with the built assets.
