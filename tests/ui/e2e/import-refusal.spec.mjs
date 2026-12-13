// The Admin view's import form against an instance whose disk is below
// its reserve, so every import is refused with disk_full (#287), the
// logpond-diskfull service (tests/ui/diskfull287/). An upload larger
// than 256KB used to end in ERR_CONNECTION_RESET with no message: the
// server answered before reading the body, and the browser, still
// sending it, never read the answer.
import { expect, test, waitForSwap } from "../fixtures.mjs";

const DISKFULL_URL = process.env.DISKFULL_URL;

test.skip(!DISKFULL_URL, "needs the logpond-diskfull service (make ui-test)");

// 24MB: well past the socket buffers, so without the fix the browser is
// still sending when the server closes.
const PARQUET_BYTES = 24 << 20;

async function openImport(page) {
  await page.goto(`${DISKFULL_URL}/admin/segments`);
  await page.getByRole("button", { name: "+ Import segment" }).click();
  const dialog = page.getByRole("dialog", { name: "Import segment" });
  await expect(dialog).toBeVisible();
  const filler = Buffer.alloc(PARQUET_BYTES, "p");
  filler.write("PAR1", 0);
  filler.write("PAR1", PARQUET_BYTES - 4);
  await dialog.locator("input[name='parquet']").setInputFiles({
    name: "segment.parquet",
    mimeType: "application/octet-stream",
    buffer: filler,
  });
  await dialog.locator("input[name='manifest']").setInputFiles({
    name: "manifest.json",
    mimeType: "application/json",
    buffer: Buffer.from("{}"),
  });
  return dialog;
}

test("a refused upload shows the refusal", async ({ page }) => {
  // Skip the check before uploading, so the upload itself is refused.
  await page.route("**/ui/admin/import/check*", (route) => route.fulfill({ status: 204 }));
  const dialog = await openImport(page);
  await waitForSwap(page, "#import-result", () => dialog.getByRole("button", { name: "Upload" }).click());
  const error = page.locator("#import-result .inline-error");
  await expect(error).toContainText("Import failed:");
  await expect(error).toContainText("disk is nearly full");
});

test("the check before uploading refuses at once", async ({ page, consoleErrors }) => {
  const requests = [];
  page.on("request", (req) => requests.push(`${req.method()} ${new URL(req.url()).pathname}`));
  const dialog = await openImport(page);
  await waitForSwap(page, "#import-result", () => dialog.getByRole("button", { name: "Upload" }).click());
  const error = page.locator("#import-result .inline-error");
  await expect(error).toContainText("Import failed:");
  await expect(error).toContainText("disk is nearly full");
  expect(requests.filter((r) => r === "GET /ui/admin/import/check")).toHaveLength(1);
  expect(requests.filter((r) => r === "POST /ui/admin/import")).toHaveLength(0);
  // The refused check answers 409, which the browser logs as a console
  // error.
  for (let i = consoleErrors.length - 1; i >= 0; i--) {
    if (/status of 409 .*\/ui\/admin\/import\/check/.test(consoleErrors[i])) consoleErrors.splice(i, 1);
  }
});
