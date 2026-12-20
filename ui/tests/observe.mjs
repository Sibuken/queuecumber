import { chromium } from "@playwright/test";
import { createInterface } from "node:readline";
const browser = await chromium.launch();
const lines = createInterface({input: process.stdin});
try {
  const pages = await Promise.all(JSON.parse(process.env.QC_CODES).map(async code => {
    const page = await browser.newPage();
    await page.goto(process.env.QC_URL);
    await page.getByLabel("Одноразовый код").fill(code);
    await page.getByRole("button", {name: "Войти",exact:true}).click();
    await page.getByRole("row").filter({hasText:process.env.QC_RUN.slice(0,12)}).getByRole("button",{name:"Открыть"}).click();
    await page.getByText(/Ревизия \d+ ·/).first().waitFor();
    return page;
  }));
  console.log("ready");
  for await (const rev of lines) {
    const stamps = await Promise.all(pages.map(page => page.evaluate(async revision => {
      const until = performance.now() + 15000;
      while (!document.body.innerText.includes("Ревизия " + revision + " ·")) {
        if (performance.now() > until) throw Error("revision timeout " + revision);
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      return Date.now();
    },rev)));
    console.log(JSON.stringify(stamps));
  }
} finally {
  await browser.close();
}
