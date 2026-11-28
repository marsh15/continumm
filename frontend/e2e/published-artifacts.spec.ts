import { readFile } from "node:fs/promises";
import { expect, test } from "@playwright/test";

const runId = "fa13c461-3396-4778-9471-5145a1b49e35";
const artifactId = "4f2a9d15-aadf-4100-ad87-f353b77cad18";
const runPath = `/api/v1/runs/${runId}`;
const patch = "diff --git a/main.py b/main.py\n--- a/main.py\n+++ b/main.py\n@@ -1 +1 @@\n-before\n+after\n";

test("downloads the complete published patch in Chromium", async ({ page }) => {
  await page.route("**/api/v1/auth/session", (route) => route.fulfill({
    json: { user_id: runId, github_user_id: 7, login: "fixture-owner", expires_at: "2099-01-01T00:00:00Z" },
  }));
  await page.route(`**${runPath}`, (route) => route.fulfill({ json: {
    run_id: runId,
    status: "succeeded",
    revision: 0,
    created_at: "2026-11-27T08:00:00Z",
    deadline_at: null,
    event_watermark: "0",
  } }));
  await page.route(`**${runPath}/events?**`, (route) => route.fulfill({ json: {
    run_id: runId, after_sequence: "0", events: [], next_cursor: null,
    high_watermark: "0", history_gap: false,
  } }));
  await page.route(`**${runPath}/external-effects`, (route) => route.fulfill({
    json: { run_id: runId, effects: [], truncated: false },
  }));
  await page.route(`**${runPath}/artifacts`, (route) => route.fulfill({
    json: { artifact_id: artifactId, expires_at: "2099-01-01T00:00:00Z" },
  }));
  await page.route(`**/api/v1/artifacts/${artifactId}/download?kind=patch`, (route) => route.fulfill({
    body: patch,
    headers: {
      "Content-Type": "text/x-diff",
      "Content-Disposition": 'attachment; filename="approved.patch"',
    },
  }));

  await page.goto(`/runs/${runId}`);
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    page.getByRole("button", { name: "Download approved patch" }).click(),
  ]);
  expect(download.suggestedFilename()).toBe(`continumm-${runId}-patch.patch`);
  expect(await readFile(await download.path(), "utf-8")).toBe(patch);
});
