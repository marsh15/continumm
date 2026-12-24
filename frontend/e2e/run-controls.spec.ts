import { expect, test } from "@playwright/test";

const runId = "f48f3a9a-5f95-4efa-8a67-b6eecafc9120";

test("a confirmation replaces its trigger instead of sitting beside it", async ({ page }) => {
  await page.route("**/health/**", (route) => route.fulfill({ json: { status: "ok" } }));
  await page.route("**/api/v1/**", (route) => route.fulfill({
    status: 404,
    json: { code: "not_found", message: "Not found", retryable: false, request_id: "fixture" },
  }));
  await page.route("**/api/v1/auth/session", (route) => route.fulfill({
    json: { user_id: "account-id", github_user_id: 42, login: "octocat", expires_at: "2099-12-31T23:59:59Z" },
  }));
  await page.route(`**/api/v1/runs/${runId}`, (route) => route.fulfill({ json: {
    run_id: runId, status: "running", revision: 0, created_at: "2026-10-12T08:00:00Z", deadline_at: null, event_watermark: "0",
  } }));
  await page.route(`**/api/v1/runs/${runId}/events?*`, (route) => route.fulfill({ json: {
    run_id: runId, after_sequence: "0", events: [], next_cursor: null, high_watermark: "0", history_gap: false,
  } }));

  await page.goto(`/runs/${runId}`);
  for (const [trigger, confirm, keep] of [
    ["Cancel run", "Confirm cancellation", "Keep run active"],
    ["Delete run", "Confirm delete", "Keep run"],
  ]) {
    const button = page.getByRole("button", { name: trigger, exact: true });
    await button.click();
    await expect(page.getByRole("button", { name: confirm, exact: true })).toBeFocused();
    await expect(page.locator("button", { hasText: new RegExp(`^${trigger}$`) })).toBeHidden();
    await page.getByRole("button", { name: keep, exact: true }).click();
    await expect(button).toBeFocused();
  }

  await page.goto("/settings/account");
  await page.getByRole("button", { name: "Delete account", exact: true }).click();
  await expect(page.locator("button", { hasText: /^Delete account$/ })).toBeHidden();
  await expect(page.getByRole("button", { name: "Confirm account deletion" })).toBeVisible();
});
