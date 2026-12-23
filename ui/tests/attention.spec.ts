import { test, expect } from "@playwright/test";

test("AC-606 Attention loads one page and returns to it from run details", async ({
  page,
}, info) => {
  const browser = info.project.name;
  const out = process.env.QC_REPORT + "/" + browser;
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/");
  await page.getByLabel("API key").fill(process.env["QC_" + browser]!);
  await button("Sign in").click();
  await button("Attention").waitFor();
  const requests: string[] = [];
  page.on("request", (req) => requests.push(new URL(req.url()).pathname));
  await button("Attention").click();
  const menu = page.getByRole("navigation", { name: "Attention pages" });
  await expect(menu.getByRole("button")).toHaveCount(7);
  const title = (name: string) =>
    page.getByRole("heading", { level: 1, name, exact: true });
  await expect(title("Run errors")).toBeVisible();
  await expect(button("Run errors")).toHaveAccessibleDescription("1");
  const batch = page.getByRole("row").filter({ hasText: "batch" }).first();
  await expect(batch).toContainText("3 failed");
  expect(
    requests.some((p) => /\/(reviews|queues|workers|notifications)$/.test(p)),
  ).toBe(false);
  await page.screenshot({ path: out + "-attention.png" });
  await batch.getByRole("button", { name: "Open" }).click();
  await button("← Run errors").click();
  await expect(batch).toBeVisible();
  await button("Attention").click();
  await expect(menu).toBeHidden();
  await button("Attention").click();
  for (const [name, empty] of [
    ["Needs review", "No runs are waiting for review."],
    ["History divergence", "No replay mismatches."],
    ["Effect reviews", "No external effects need a decision."],
    ["Delivery failures", "No notifications have exhausted their retries."],
    ["Overdue drains", "No workers are past their drain deadline."],
  ]) {
    await menu.getByRole("button", { name, exact: true }).click();
    await expect(title(name)).toBeVisible();
    await expect(page.getByText(empty)).toBeVisible();
    await expect(
      page.getByRole("table", { name: "Workflow runs" }),
    ).toHaveCount(0);
  }
  await button("No executor").click();
  await expect(title("No executor")).toBeVisible();
  await expect(
    page.getByText("No queues are missing an executor."),
  ).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  const select = page.getByRole("combobox", { name: "Attention page" });
  await select.selectOption({ value: "Run errors" });
  await expect(batch).toBeVisible();
  await page.screenshot({
    path: out + "-mobile-attention.png",
    fullPage: true,
  });
});

test("AC-606 Attention hides actions and infrastructure for a project reader", async ({
  page,
}) => {
  await page.goto("/");
  await page.getByLabel("API key").fill(process.env.QC_READER!);
  await page.getByRole("button", { name: "Sign in" }).click();
  await page.getByRole("button", { name: "Attention" }).click();
  await expect(
    page.getByRole("button", { name: "Infrastructure" }),
  ).toHaveCount(0);
  const menu = page.getByRole("navigation", { name: "Attention pages" });
  await expect(menu.getByRole("button")).toHaveText([
    "Run errors",
    "Needs review",
    "History divergence",
  ]);
  await expect(page.getByText("No requests with errors.")).toBeVisible();
});
