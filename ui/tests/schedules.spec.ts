import { test, expect } from "@playwright/test";
test("AC-606 Schedule preview shares typed and JSON input without saving", async ({
  page,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  const writes: string[] = [];
  page.on("request", (r) => {
    if (r.method() === "POST" && r.url().includes("/schedules?"))
      writes.push(r.url());
  });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  await button("Schedules").click();
  await button("Create schedule").click();
  const dialog = page.getByRole("dialog", { name: "Create schedule" });
  await dialog.getByLabel("Schedule ID").fill("nightly");
  await dialog.getByLabel("volume_id").fill("vol-17");
  await button("JSON").click();
  await expect(dialog.getByLabel("Workflow input JSON")).toHaveValue(/vol-17/);
  await button("Form").click();
  const preview = dialog.getByRole("list", { name: "Upcoming runs" });
  await expect(preview.getByRole("listitem")).toHaveCount(5);
  await dialog.getByLabel("Time zone").fill("Asia/Tokyo");
  await dialog.getByLabel("Frequency").selectOption("cron");
  await dialog.getByLabel("Cron expression").fill("0 10 * * *");
  await expect(preview.getByRole("listitem").first()).toContainText("10:00:00");
  await page.screenshot({
    path: process.env.QC_REPORT + "/" + info.project.name + "-schedule.png",
  });
  await button("Review schedule").click();
  await expect(
    page.getByRole("heading", { name: "Apply schedule" }),
  ).toBeVisible();
  await button("Close").click();
  await expect(dialog.getByLabel("volume_id")).toHaveValue("vol-17");
  await dialog.getByLabel("Frequency").selectOption("at");
  await dialog.getByLabel("Timestamp").fill("2035-09-10T12:00:00Z");
  await expect(preview.getByRole("listitem")).toHaveCount(1);
  await dialog.getByLabel("Time zone").fill("Missing");
  await expect(dialog.getByRole("alert")).toBeVisible();
  await expect(button("Review schedule")).toBeDisabled();
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  expect(writes).toHaveLength(0);
});

test("AC-606 Edit an API schedule without exposing saved input", async ({
  page,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  await button("Schedules").click();
  await button("Create schedule").click();
  const id = "daily-" + info.project.name;
  await page.getByLabel("Schedule ID").fill(id);
  await page.getByLabel("volume_id").fill("private-one");
  await page.getByLabel("Frequency").selectOption("cron");
  await page.getByLabel("Time zone").fill("Asia/Tokyo");
  await page.getByLabel("Cron expression").fill("0 11 * * *");
  const submit = async () => {
    await button("Review schedule").click();
    const saved = page.waitForResponse(
      (r) => r.request().method() === "POST" && r.url().includes("/schedules?"),
    );
    await button("Confirm").click();
    expect((await saved).status()).toBe(202);
    await expect(page.getByRole("dialog")).toHaveCount(0);
  };
  await submit();
  const row = page
    .locator("div")
    .filter({ has: page.getByText(id, { exact: true }) })
    .filter({ has: button("Edit") })
    .last();
  await row.getByRole("button", { name: "Edit" }).click();
  await expect(page.getByLabel("Time zone")).toHaveValue("Asia/Tokyo");
  await expect(page.getByLabel("Cron expression")).toHaveValue("0 11 * * *");
  await expect(page.getByLabel("volume_id")).toHaveValue("");
  await page.getByLabel("volume_id").fill("private-two");
  await page.getByLabel("Cron expression").fill("0 12 * * *");
  await button("Review schedule").click();
  await expect(
    page.getByRole("heading", { name: "Apply schedule" }),
  ).toHaveCount(0);
  await page.getByLabel(/Replace the saved input/).check();
  await submit();
  await expect(row).toContainText("0 12 * * *");
  await expect(row).not.toContainText("private-two");
});

test("AC-606 Schedule drafts survive catalog pagination and workflow changes", async ({
  page,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  await page.route("**/workflows?*", async (route) => {
    const next = new URL(route.request().url()).searchParams.get("cursor");
    const field = next ? "shipment_id" : "volume_id";
    await route.fulfill({
      json: {
        next_cursor: next ? undefined : "next",
        items: [
          {
            workflow: next ? "pack.v1" : "prepare.v1",
            version: "1",
            manual_start: true,
            input_schema: {
              type: "object",
              properties: { [field]: { type: "string" } },
              required: [field],
            },
          },
        ],
      },
    });
  });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  await button("Schedules").click();
  await button("Create schedule").click();
  const workflow = page.getByRole("combobox", {
    name: "Workflow",
    exact: true,
  });
  await page.getByLabel("volume_id").fill("box-17");
  await button("Load more workflows").click();
  await workflow.selectOption("pack.v1");
  await page.getByLabel("shipment_id").fill("ship-21");
  await workflow.selectOption("prepare.v1");
  await expect(page.getByLabel("volume_id")).toHaveValue("box-17");
  await page.keyboard.press("Escape");
});
