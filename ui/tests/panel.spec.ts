import { execFileSync } from "node:child_process";
import { test, expect } from "@playwright/test";
import { writeFileSync } from "node:fs";

test("AC-604–607: live production panel", async ({ page, request }, info) => {
  const browser = info.project.name;
  const out = process.env.QC_REPORT + "/" + browser;
  const notices: string[] = [],
    net: string[] = [];
  page.on("pageerror", (e) => notices.push(e.message));
  page.on("dialog", async (d) => {
    notices.push(d.message());
    await d.dismiss();
  });
  page.on("request", (r) => {
    if (new URL(r.url()).origin !== process.env.QC_URL) notices.push(r.url());
    net.push(r.method() + " " + r.url());
  });
  await page.exposeFunction("reportCSP", (v: string) => notices.push(v));
  await page.addInitScript(() =>
    document.addEventListener("securitypolicyviolation", (e) =>
      (window as any).reportCSP(e.violatedDirective),
    ),
  );
  const a = await request.get("/"),
    b = await request.get("/");
  expect(a.status()).toBe(200);
  expect(a.headers()["content-security-policy"]).not.toBe(
    b.headers()["content-security-policy"],
  );
  for (const r of [a, b])
    expect(await r.text()).toContain(
      r.headers()["content-security-policy"].match(/nonce-([^']+)/)![1],
    );
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true }).first();
  const login = async () => {
    await page.getByLabel("API key").fill(process.env["QC_" + browser]!);
    await button("Sign in").click();
  };
  await page.goto("/");
  await login();
  await expect(page.getByLabel("Scope")).toBeVisible();
  expect(
    await page.evaluate(() =>
      JSON.stringify([localStorage, sessionStorage, document.cookie]),
    ),
  ).not.toContain(process.env["QC_" + browser]!);
  const sessionCookie = (await page.context().cookies()).find(
    (v) => v.name === "__Host-qc_session",
  );
  expect(sessionCookie?.httpOnly).toBe(true);
  expect(sessionCookie?.secure).toBe(true);
  await page.getByLabel("Scope").selectOption("1");
  await expect(
    page.getByText("Cluster unavailable", { exact: true }),
  ).toBeVisible();
  await button("Catalog").click();
  await expect(
    page.getByText("Cluster unavailable", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("Scope").selectOption("0");
  await button("With errors").click();
  const row = page.getByRole("row").filter({ hasText: "batch" }).first();
  await expect(row).toContainText("97");
  await expect(row).toContainText("3");
  await expect(row).toContainText("SUCCEEDED");
  await row.getByRole("button", { name: "Expand" }).click();
  await expect(page.getByTestId("child")).toHaveCount(3);
  await page.screenshot({ path: out + "-light.png" });
  const desktop = page.viewportSize()!;
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(row.getByText("3 failed")).toBeInViewport();
  await expect(page.getByTestId("child").first()).toBeInViewport();
  await page.screenshot({ path: out + "-mobile-runs.png", fullPage: true });
  await page.setViewportSize(desktop);
  await button("Flat list").click();
  await page.reload();
  await expect(button("Flat list")).toHaveAttribute("aria-pressed", "true");
  await button("Requests").click();
  await page.getByLabel("Workflow", { exact: true }).fill("batch");
  await button("Apply").click();
  await row.getByRole("button", { name: "Open" }).click();
  await expect(page.locator("canvas").first()).toBeVisible();
  await expect(page.getByText("7.00 s", { exact: true }).first()).toBeVisible();
  await expect(
    page.getByText("<img src=x onerror=alert(1)>", { exact: true }).first(),
  ).toBeVisible();
  const chart = page.locator("canvas").first();
  await chart.hover({ position: { x: 775, y: 32 } });
  await chart.click({ position: { x: 775, y: 32 } });
  await expect(page.getByTestId("attempt")).toContainText(
    "<img src=x onerror=alert(1)>",
  );
  await button("Close attempt").click();
  await expect(page.getByText(/Revision 8 ·/)).toBeVisible();
  const fresh = page.waitForResponse(
    (r) => r.url().includes("/graph?") && r.status() === 200,
  );
  execFileSync(
    "python3",
    ["-m", "tests.observability.update", "gap", browser],
    {
      cwd: "..",
    },
  );
  await fresh;
  await expect(page.getByText(/Revision 10 ·/)).toBeVisible();
  const afterReconnect = page.waitForResponse(
    (r) => r.url().includes("/graph?") && r.status() === 200,
  );
  execFileSync("python3", ["-m", "tests.observability.update", "reconnect"], {
    cwd: "..",
  });
  expect((await (await afterReconnect).json()).revision).toBe(10);
  await page.evaluate(() => {
    Object.defineProperty(document, "hidden", {
      value: true,
      configurable: true,
    });
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await page.evaluate(() => {
    Reflect.deleteProperty(document, "hidden");
    document.dispatchEvent(new Event("visibilitychange"));
  });
  await button("Zoom in").click();
  await expect(button("A · attempt 1")).toContainText("UNAVAILABLE");
  const second = button("A · attempt 2");
  await expect(second).not.toContainText("UNAVAILABLE");
  await second.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByTestId("attempt")).toContainText("trace");
  await expect(page.getByTestId("attempt")).toContainText(
    "<img src=x onerror=alert(1)>",
  );
  await button("Close attempt").click();
  await expect(second).toBeFocused();
  await button("Zoom out").click();
  await button("Theme").click();
  await page.screenshot({ animations: "disabled", path: out + "-dark.png" });
  await button("View failed children").click();
  await expect(page.getByTestId("child")).toHaveCount(3);
  await button("History").click();
  await expect(page.getByRole("list", { name: "Run history" })).toBeVisible();
  await page.screenshot({ path: out + "-history.png" });
  await button("← All runs").click();
  await expect(page.getByLabel("Workflow", { exact: true })).toHaveValue(
    "batch",
  );
  await button("Clear filters").click();
  await expect(button("With errors")).toHaveAttribute("aria-pressed", "false");
  await expect(page.getByLabel("Workflow", { exact: true })).toHaveValue("");
  await button("With errors").click();
  await row.getByRole("button", { name: "Open" }).click();
  let dropped = false;
  const keys: string[] = [];
  await page.route("**/reruns?*", async (route) => {
    keys.push(route.request().headers()["idempotency-key"]);
    if (!dropped) {
      dropped = true;
      await route.fetch();
      await route.abort();
    } else await route.continue();
  });
  await button("Retry failed items").click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await expect(page.getByLabel("Reason")).toHaveCount(0);
  await button("Confirm").dblclick();
  await button("Retry request").click();
  await expect(page.getByRole("status").first()).toContainText("Accepted");
  expect(keys).toHaveLength(2);
  expect(keys[0]).toBe(keys[1]);
  await button("Catalog").click();
  const search = page.getByLabel("Search workflows");
  await search.fill("missing");
  await expect(page.getByText("No workflows match this search.")).toBeVisible();
  await search.fill("SNAPSHOT");
  const launch = button("Run cloud.prepare_snapshot.v1");
  await launch.click();
  await page.getByLabel("volume_id").fill("vol-17");
  await button("JSON").click();
  const raw = page.getByLabel("Workflow input JSON");
  expect(JSON.parse(await raw.inputValue())).toEqual({ volume_id: "vol-17" });
  await raw.fill('{"volume_id":');
  await button("Start").click();
  await expect(page.getByRole("alert")).toContainText("Invalid JSON");
  await expect(page.getByRole("dialog")).toHaveCount(1);
  await raw.fill('{"volume_id":17}');
  await button("Form").click();
  await expect(page.getByRole("alert")).toContainText("volume_id");
  await expect(raw).toHaveValue('{"volume_id":17}');
  await raw.fill('{"volume_id":"vol-17"}');
  await button("Form").click();
  await expect(page.getByLabel("volume_id")).toHaveValue("vol-17");
  const submissions: string[] = [];
  await page.route("**/runs?*", async (route) => {
    const req = route.request();
    if (req.method() !== "POST") return route.continue();
    submissions.push(req.headers()["idempotency-key"]);
    expect(req.postDataJSON()).not.toHaveProperty("reason");
    if (submissions.length === 1) {
      expect((await route.fetch()).status()).toBe(201);
      return route.abort();
    }
    await route.continue();
  });
  await button("Start").click();
  await button("Retry request").click();
  await expect(page.getByRole("status").first()).toContainText("Run found");
  expect(submissions).toHaveLength(2);
  expect(submissions[0]).toBe(submissions[1]);
  await expect(button("Audit")).toHaveCount(0);
  await button("Infrastructure").click();
  await expect(
    page.getByText("Generation", { exact: false }).first(),
  ).toBeVisible();
  await button("Log storage").click();
  await expect(
    page.getByRole("progressbar", { name: "Log storage usage" }),
  ).toBeVisible();
  await button("Queues").click();
  const queues = page.getByRole("table", { name: "Queue diagnostics" });
  const delayed = queues.getByRole("row").filter({ hasText: "Rate limit" });
  await expect(
    delayed.getByRole("cell", { name: "0 s", exact: true }),
  ).toBeVisible();
  await expect(delayed).toContainText("RATE");
  await queues.screenshot({
    animations: "disabled",
    path: out + "-queues.png",
  });
  await button("Schedules").click();
  await expect(button("Create schedule")).toBeVisible();
  await button("Runs").click();
  await button("With errors").click();
  const large = page.getByRole("row").filter({ hasText: "2500" }).first();
  const response = page.waitForResponse(
    (r) => r.url().includes("/graph?") && r.status() === 200,
  );
  await large.getByRole("button", { name: "Open" }).click();
  const graph = await (await response).json();
  expect(graph.nodes.length).toBe(20);
  expect(graph.next_cursor).toBeTruthy();
  await button("Next →").click();
  await expect(button("← Back")).toBeVisible();
  const script = await page.locator("script[src]").first().getAttribute("src");
  const previous = (await page.context().cookies()).find(
    (v) => v.name === "__Host-qc_session",
  )!;
  execFileSync("python3", ["-m", "tests.observability.update"], { cwd: ".." });
  expect(
    (
      await request.get("/api/v1/session", {
        headers: { cookie: previous.name + "=" + previous.value },
      })
    ).status(),
  ).toBe(401);
  expect((await request.get(script!)).status()).toBe(404);
  await expect
    .poll(async () => page.locator("script[src]").first().getAttribute("src"), {
      timeout: 12000,
    })
    .not.toBe(script);
  await page.getByLabel("API key").fill(process.env["QC_" + browser]!);
  await button("Sign in").click();
  await expect(page.locator("canvas").first()).toBeVisible();
  await button("← All runs").click();
  await button("With errors").click();
  await row.getByRole("button", { name: "Open" }).click();
  await expect(page.locator("canvas").first()).toBeVisible();
  await button("Catalog").click();
  await launch.click();
  await expect(page.getByLabel("volume_id")).toBeVisible();
  await button("Close workflow").click();
  await button("Sign out").click();
  await expect(page.getByLabel("API key")).toBeVisible();
  await page.reload();
  await expect(page.getByLabel("API key")).toBeVisible();
  writeFileSync(
    out + ".json",
    JSON.stringify({
      net,
      notices,
      keyboard: "A/2",
      reused: keys[0] === keys[1],
    }),
  );
  expect(notices).toEqual([]);
});
