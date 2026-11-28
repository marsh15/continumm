import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, expect, it, vi } from "vitest";
import { RunArtifactDownloads } from "./RunArtifactDownloads";

const runId = "fa13c461-3396-4778-9471-5145a1b49e35";
const artifactId = "4f2a9d15-aadf-4100-ad87-f353b77cad18";

function renderDownloads() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } });
  render(<QueryClientProvider client={client}><RunArtifactDownloads runId={runId} /></QueryClientProvider>);
}

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

it("downloads the approved patch through the same-origin authorized endpoint", async () => {
  const createObjectURL = vi.fn(() => "blob:verified-patch");
  const revokeObjectURL = vi.fn();
  vi.stubGlobal("URL", class extends URL {
    static createObjectURL = createObjectURL;
    static revokeObjectURL = revokeObjectURL;
  });
  const delivered: string[] = [];
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    delivered.push(this.download);
  });
  const fetchRequest = vi.fn(async (path: string) => path.endsWith("/artifacts") ?
    Response.json({ artifact_id: artifactId, expires_at: "2030-01-01T00:00:00Z" }) :
    new Response("diff --git a/main.py b/main.py\n", { headers: {
      "Content-Type": "text/x-diff; charset=utf-8",
      "Content-Disposition": 'attachment; filename="approved.patch"',
    } }));
  vi.stubGlobal("fetch", fetchRequest);
  renderDownloads();

  fireEvent.click(await screen.findByRole("button", { name: "Download approved patch" }));
  await waitFor(() => expect(delivered).toEqual([`continumm-${runId}-patch.patch`]));
  expect(fetchRequest).toHaveBeenCalledWith(
    `/api/v1/artifacts/${artifactId}/download?kind=patch`,
    expect.objectContaining({ credentials: "same-origin" }),
  );
  expect(createObjectURL).toHaveBeenCalledOnce();
  await waitFor(() => expect(revokeObjectURL).toHaveBeenCalledWith("blob:verified-patch"));
});
