import { test, expect } from "@playwright/test";

test("AC-606 Share a specific attempt and return to the filtered batch", async ({
  page,
  context,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true }).first();
  const key = process.env["QC_" + info.project.name]!;
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", {
      value: {
        writeText: async (value: string) => {
          document.body.dataset.copied = value;
        },
      },
    });
  });
  await page.goto("/?private=omit");
  await page.getByLabel("API key").fill(key);
  await button("Sign in").click();
  await page.getByLabel("Workflow", { exact: true }).fill("batch");
  await button("Apply").click();
  await button("With errors").click();
  const batch = page.getByRole("row").filter({ hasText: "3 failed" }).first();
  await batch.getByRole("button", { name: "Expand" }).click();
  await expect(page.getByTestId("child")).toHaveCount(3);
  await batch.getByRole("button", { name: "Open" }).click();
  await button("A · attempt 1").click();
  await expect(page.getByTestId("attempt")).toContainText("UNAVAILABLE");
  await button("Copy link").click();
  await expect(button("Link copied")).toBeVisible();
  const shared = (await page.locator("body").getAttribute("data-copied"))!;
  expect(shared).not.toContain("private");
  expect(shared).toContain("attempt=");
  expect(shared).not.toContain(key);
  expect(shared).not.toContain("UNAVAILABLE");
  const other = await context.newPage();
  await other.goto(shared);
  await expect(other.getByTestId("attempt")).toContainText("UNAVAILABLE");
  await other.close();
  await page.goBack();
  await expect(page.getByTestId("attempt")).toHaveCount(0);
  await page.goBack();
  await expect(page.getByLabel("Workflow", { exact: true })).toHaveValue(
    "batch",
  );
  await expect(page.getByTestId("child")).toHaveCount(3);
  await page.goForward();
  await expect(button("A · attempt 1")).toBeVisible();
  await button("History").click();
  await page.reload();
  await expect(page.getByRole("list", { name: "Run history" })).toBeVisible();
  await button("← All runs").click();
  await expect(page.getByTestId("child")).toHaveCount(3);
  await button("Attention").click();
  await button("Needs review").click();
  await page.reload();
  await expect(
    page.getByRole("heading", { level: 1, name: "Needs review" }),
  ).toBeVisible();
});
test("AC-606 Inspect the failed step and next retry without loading the input", async ({
  page,
}, info) => {
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await page.getByRole("button", { name: "Sign in" }).click();
  await page
    .getByRole("row")
    .filter({ hasText: "cloud.prepare_snapshot.v1" })
    .getByRole("button", { name: "Open" })
    .click();
  await expect(page.getByText("Latest error · delivery")).toBeVisible();
  await expect(page.getByText(/Next retry/)).toBeVisible();
  await page.getByRole("button", { name: "View attempt" }).click();
  await expect(page.getByTestId("attempt")).toContainText("RETRY_TEST");
});

test("AC-606 Back restores view defaults and dates keep the same instant", async ({
  page,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  const errors = button("With errors");
  await errors.click();
  await expect(errors).toHaveAttribute("aria-pressed", "true");
  await page.goBack();
  await expect(errors).toHaveAttribute("aria-pressed", "false");
  await page.getByText("Period", { exact: true }).click();
  const value = "2025-01-01T04:05";
  await page.getByLabel("From", { exact: true }).fill(value);
  await button("Apply").click();
  const instant = new URLSearchParams(new URL(page.url()).hash.slice(1)).get(
    "since",
  );
  expect(instant).toBe(
    await page.evaluate((v) => new Date(v).toISOString(), value),
  );
  await page.reload();
  await page.getByText("Period set", { exact: true }).click();
  await expect(page.getByLabel("From", { exact: true })).toHaveValue(value);
});
