import { test, expect } from "@playwright/test";

test("AC-606 Infrastructure separates namespace pages and keeps the selected page", async ({
  page,
}, info) => {
  const out = process.env.QC_REPORT + "/" + info.project.name;
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  await button("Infrastructure").waitFor();
  const requests: URL[] = [];
  page.on("request", (r) => {
    const url = new URL(r.url());
    if (/\/(deployments\/cloud|workers|limits|queues)$/.test(url.pathname))
      requests.push(url);
  });
  await button("Infrastructure").click();
  const menu = page.getByRole("navigation", { name: "Infrastructure pages" });
  await expect(menu.getByRole("button")).toHaveText([
    "Active build",
    "Workers",
    "Capacity",
    "Queues",
    "Limits",
    "Log storage",
  ]);
  await expect(page.getByText("Generation", { exact: true })).toBeVisible();
  expect(requests.length).toBeGreaterThan(0);
  expect(requests.every((r) => r.pathname.endsWith("/deployments/cloud"))).toBe(
    true,
  );
  await expect(page.getByRole("progressbar")).toHaveCount(0);
  await button("Workers").click();
  const sessions = page.getByRole("group", { name: "Worker sessions" });
  const current = sessions.getByRole("button", { name: /^Current/ });
  await expect(current).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByText("DRAINED", { exact: true })).toHaveCount(0);
  await expect(button("Drain").first()).toBeVisible();
  await page.mouse.move(0, 0);
  await page.screenshot({ path: out + "-infrastructure.png" });
  await button("Drain").and(page.locator(":enabled")).first().click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toContainText("Drain replica");
  await dialog.getByRole("button", { name: "Close" }).click();
  await button("Activate").and(page.locator(":enabled")).first().click();
  await expect(dialog).toContainText("Switch build");
  await page.keyboard.press("Escape");
  await sessions.getByRole("button", { name: /^Drained/ }).click();
  await expect(page.getByText("SERVING", { exact: true })).toHaveCount(0);
  await expect(button("Drain")).toHaveCount(0);
  await expect(button("Activate")).toHaveCount(0);
  await current.click();
  await expect(button("Drain").first()).toBeVisible();
  await button("Capacity").click();
  await expect(
    page.getByRole("progressbar", { name: "Busy slots" }).first(),
  ).toBeVisible();
  await expect(
    page.getByRole("img", { name: /Pending commands/ }).first(),
  ).toBeVisible();
  await button("Queues").click();
  await expect(
    page.getByRole("table", { name: "Queue diagnostics" }),
  ).toBeVisible();
  await expect(button("Drain")).toHaveCount(0);
  await button("Infrastructure").click();
  await expect(menu).toBeHidden();
  await button("Attention").click();
  await button("No executor").click();
  await button("Infrastructure").click();
  await expect(
    page.getByRole("heading", { level: 1, name: "Queues" }),
  ).toBeVisible();
  await expect(
    page.getByRole("table", { name: "Queue diagnostics" }),
  ).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  const select = page.getByRole("combobox", { name: "Infrastructure page" });
  await select.selectOption({ label: "Limits" });
  await expect(page.getByRole("region", { name: "Limits" })).not.toContainText(
    "Loading…",
  );
  await expect(page.getByRole("alert")).toHaveCount(0);
  expect(requests.some((r) => r.pathname.endsWith("/limits"))).toBe(true);
  expect(
    requests.every(
      (r) =>
        r.searchParams.get("namespace") === "cloud" &&
        !r.searchParams.has("tenant_id"),
    ),
  ).toBe(true);
  await select.selectOption({ label: "Log storage" });
  await expect(
    page.getByRole("progressbar", { name: "Log storage usage" }),
  ).toBeVisible();
  await page.screenshot({
    path: out + "-mobile-infrastructure.png",
    fullPage: true,
  });
  await button("Attention").click();
  await expect(
    page.getByRole("heading", { level: 1, name: "No executor" }),
  ).toBeVisible();
});
