import { defineConfig } from "@playwright/test";
export default defineConfig({
  testDir: "tests",
  testMatch: "*.spec.ts",
  workers: 1,
  timeout: 45000,
  expect: { timeout: 10000 },
  use: {
    actionTimeout: 10000,
    baseURL: process.env.QC_URL,
    viewport: { width: 1440, height: 940 },
  },
  projects: [
    {
      name: "chromium",
      use: { actionTimeout: 10000, browserName: "chromium" },
    },
    { name: "firefox", use: { actionTimeout: 10000, browserName: "firefox" } },
  ],
});
