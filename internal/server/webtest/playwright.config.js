const { defineConfig, devices } = require('@playwright/test');

// browsers run at the same time need a port each
const port = process.env.RIPWINKLE_BROWSER_PORT || '7301';

module.exports = defineConfig({
  testDir: '.',
  outputDir: 'test-results/' + port,
  testMatch: '*.spec.js', // *.test.mjs is for node --test
  // the tests share one server and database, and run in order
  workers: 1,
  forbidOnly: !!process.env.CI,
  timeout: 60000,
  expect: { timeout: 15000 }, // the dashboard polls every 10 s
  reporter: 'list',
  use: { baseURL: 'http://127.0.0.1:' + port, trace: 'retain-on-failure' },
  projects: [
    { name: 'chromium', use: devices['Desktop Chrome'] },
    { name: 'firefox', use: devices['Desktop Firefox'] },
    { name: 'webkit', use: devices['Desktop Safari'] },
  ],
});
