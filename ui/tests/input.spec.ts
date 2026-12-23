import { test, expect } from "@playwright/test";

test("AC-606 form and JSON submit the same nested parameters", async ({
  page,
}, info) => {
  const button = (name: string) =>
    page.getByRole("button", { name, exact: true });
  const sent: string[] = [];
  await page.route("**/workflows?*", (route) =>
    route.fulfill({
      json: {
        items: [
          {
            workflow: "warehouse.shipment.v1",
            version: "1",
            manual_start: true,
            input_schema: {
              type: "object",
              additionalProperties: false,
              required: ["order_id", "insured", "items"],
              properties: {
                insured: { type: "boolean" },
                note: { type: "string" },
                order_id: { type: "string" },
                items: {
                  type: "array",
                  items: {
                    type: "object",
                    additionalProperties: false,
                    required: ["sku", "units", "weight"],
                    properties: {
                      sku: { type: "string" },
                      units: { type: "integer" },
                      weight: { type: "number" },
                    },
                  },
                },
              },
            },
          },
        ],
      },
    }),
  );
  await page.route("**/runs?*", (route) => {
    if (route.request().method() !== "POST") return route.continue();
    sent.push(route.request().postData()!);
    if (sent.length === 3)
      return route.fulfill({ status: 409, json: { code: "CONFLICT" } });
    return route.fulfill({ json: { outcome: "created", run_id: "preview" } });
  });
  await page.goto("/");
  await page
    .getByLabel("API key")
    .fill(process.env["QC_" + info.project.name]!);
  await button("Sign in").click();
  await button("Catalog").click();
  const launch = button("Run warehouse.shipment.v1");
  await launch.click();
  await expect(page.locator("form label").first()).toContainText("order_id");
  await page.getByLabel("order_id").fill("ORD-1052");
  await page.getByLabel("insured").selectOption("false");
  await page.getByRole("button", { name: /Add note/ }).click();
  await page.getByLabel("note", { exact: true }).fill("Do not bend");
  await button("Use default for note").click();
  await button("+ Add item").click();
  await page.getByLabel("sku", { exact: true }).fill("BX-01");
  await page.getByLabel("units").fill("2");
  await page.getByLabel("weight").fill("1");
  await button("+ Add item").click();
  await button("Remove items 2").click();
  const panel = page.getByRole("dialog");
  await page.keyboard.press("Escape");
  await expect(panel).toHaveCount(0);
  await expect(launch).toBeFocused();
  await launch.click();
  await expect(page.getByLabel("sku", { exact: true })).toHaveValue("BX-01");
  const out = process.env.QC_REPORT + "/" + info.project.name;
  await panel.screenshot({ path: out + "-form.png" });
  await page.setViewportSize({ width: 390, height: 844 });
  await panel.screenshot({ path: out + "-mobile-form.png" });
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  await page.setViewportSize({ width: 1440, height: 940 });
  const submit = async (count: number) => {
    await button("Start").click();
    await expect.poll(() => sent.length).toBe(count);

    await expect(page.getByRole("dialog")).toHaveCount(0);
  };
  await submit(1);
  await launch.click();
  await button("JSON").click();
  const raw = page.getByLabel("Workflow input JSON");
  const input = {
    order_id: "ORD-1052",
    insured: false,
    items: [{ sku: "BX-01", units: 2, weight: 1 }],
  };
  expect(JSON.parse(await raw.inputValue())).toEqual(input);
  await raw.fill(
    '{"order_id":"ORD-1052","insured":false,"items":[{"sku":"BX-01","units":2,"weight":1.0}]}',
  );
  await button("Format JSON").click();
  expect(await raw.inputValue()).toContain('"weight": 1.0');
  await submit(2);
  await launch.click();
  expect(sent).toHaveLength(2);
  for (const body of sent) {
    expect(JSON.parse(body)).not.toHaveProperty("reason");
    expect(JSON.parse(body).input).toEqual(input);
    expect(body).toContain('"weight":1.0');
  }
  await raw.fill('{"order_id":"ORD-999","insured":true,"items":[]}');
  await button("Form").click();
  await expect(page.getByLabel("order_id")).toHaveValue("ORD-999");
  await expect(page.getByLabel("insured")).toHaveValue("true");
  await expect(page.getByLabel("sku", { exact: true })).toHaveCount(0);
  await page.setViewportSize({ width: 390, height: 844 });
  await button("JSON").click();
  await panel.screenshot({ path: out + "-json.png" });
  await button("Start").click();
  await expect(panel.getByRole("alert")).toContainText("CONFLICT");
  await expect(raw).toHaveValue(/ORD-999/);
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
});
