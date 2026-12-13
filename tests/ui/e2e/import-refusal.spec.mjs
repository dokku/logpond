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
  const dialog = await openImport(page);
  await waitForSwap(page, "#import-result", () => dialog.getByRole("button", { name: "Upload" }).click());
  const error = page.locator("#import-result .inline-error");
  await expect(error).toContainText("Import failed:");
  await expect(error).toContainText("disk is nearly full");
});
