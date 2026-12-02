import { defineConfig, devices } from "@playwright/test";

const port = 4317;

// The fixture server needs USER_INTELLIGENCE_TEST_URL: a PostgreSQL database it
// may create and drop a schema in.
export default defineConfig({
  testDir: "e2e",
  fullyParallel: false,
  workers: 1,
  forbidOnly: Boolean(process.env.CI),
  retries: 0,
  reporter: process.env.CI ? [["list"], ["github"]] : "list",
  use: { baseURL: `http://127.0.0.1:${port}`, trace: "retain-on-failure", ...devices["Desktop Chrome"] },
  webServer: {
    command: `cd ../.. && go run ./sdk/ui/e2e/server -addr 127.0.0.1:${port} -static sdk/ui/e2e/.app`,
    url: `http://127.0.0.1:${port}/`,
    reuseExistingServer: false,
    // The server drops its schema on SIGTERM.
    gracefulShutdown: { signal: "SIGTERM", timeout: 10_000 },
    timeout: 120_000,
    stdout: "pipe",
    stderr: "pipe",
  },
});
