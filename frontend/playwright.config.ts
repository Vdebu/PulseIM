import { defineConfig } from "@playwright/test";

const baseURL = process.env.PULSE_E2E_URL;
if (!baseURL) throw new Error("Set PULSE_E2E_URL for a dedicated test server.");
const url = new URL(baseURL);
if (
  url.protocol !== "http:" ||
  !["127.0.0.1", "localhost"].includes(url.hostname)
) {
  throw new Error("E2E must use a local disposable test server.");
}

export default defineConfig({
  testDir: "./e2e",
  timeout: 60_000,
  expect: { timeout: 12_000 },
  workers: 1,
  use: {
    baseURL,
    browserName: "chromium",
    channel: process.env.PULSE_E2E_BROWSER || undefined,
    headless: true,
  },
});
