import { expect, test } from "@playwright/test";

test("renders a truthful cold search", async ({ page }) => {
  const query = "missing launch artifact";
  await page.goto(`/search?tab=notes&q=${encodeURIComponent(query)}`);
  await expect(page.getByText(`No matches for "${query}".`)).toBeVisible();
});

test("hydrates the accepted note after search recovery", async ({ page }) => {
  const query = "forest recovery rehearsal";
  const eventID = process.env.CUTOVER_REHEARSAL_EVENT_ID ?? "";
  expect(eventID).toMatch(/^[a-f0-9]{64}$/);
  await page.goto(`/search?tab=notes&sort=latest&q=${encodeURIComponent(query)}`);
  await expect(page.locator(`a[href*="${eventID}"]`).first()).toBeVisible();
});
