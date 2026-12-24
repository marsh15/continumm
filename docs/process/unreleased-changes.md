# Changes since v1.0.1

These changes are not part of a tagged release. All evidence is local: no live
provider, sandbox, or GitHub publication was exercised.

**Apply migration `20261223_35`** with the migration identity before running this
code. It adds functions and replaces one; it rewrites no rows.

## Runs that got stuck

- A handler failure is now recorded when it happens. Before, the job kept its
  lease, and the run stayed `running` until the lease expired and then repeated
  the same failure or ended without a reason.
- Overdue runs and approvals expire during a normal wake. Before, only the
  retention command expired them, so an unanswered approval held its account and
  admission seat, and the wake dispatcher kept waking for jobs that could no
  longer start.
- A sandbox abandoned by a crashed worker no longer blocks the single slot for
  every account. The next validation stops it after its lease ends.
- A wake drain may run for 300 seconds instead of 60, because one validation can
  need more than 60. Work that would not fit waits for the next drain.
- A candidate with no changes fails with a reason instead of reaching validation.
- A failed first source download is retried, and so is a GitHub read that fails
  before a publication write. Before, either one stopped the run in
  `needs_attention` with nothing sent.
- One account whose work cannot be expired no longer holds up the others.
- Deliveries that expire unprocessed are closed, so they no longer hide newer ones.

## Review and console

- Diffs carry `diff --git` headers and the missing-final-newline marker, so the
  review page can show one file at a time. A change cannot forge such a header,
  and hidden characters are spelled out.
- After a decision the page keeps the reviewed candidate and shows the result.
- A failed refresh no longer hides loaded data; a lost session or run does.
- The run page explains why a run stopped, and event streams renew quietly.
- The approval of a finished run keeps its `approved` record.
- Finished runs no longer list sandbox cleanup when no sandbox is pending.

## Models

- Revision feedback is sent once per revision, not on every turn.
- Tool results and the task are no longer repeated in every message.
- Anthropic tool schemas use only keywords that strict tool use accepts.

## GitHub and operations

- Replayed GitHub decisions report the recorded outcome, and commands that can
  never succeed are not retried.
- Owners can reject a candidate after the base branch moved.
- PR lists follow GitHub's numeric repository links.
- A recovery page with an unreadable delivery fails instead of being skipped.
- A sandbox stop cut off by its deadline is recorded as unknown.
- Forwarded headers are trusted from private proxy addresses only.
- The retention drain sweeps only accounts that are being deleted.
