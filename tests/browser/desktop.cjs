/* Tests bundled recovery UI with a mocked native bridge. Native acceptance runs on Windows. */
"use strict";
const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");

(async () => {
  const files = {
    "/": ["index.html", "text/html"],
    "/titlebar.html": ["titlebar.html", "text/html"],
    "/titlebar.js": ["titlebar.js", "text/javascript"],
    "/titlebar.css": ["titlebar.css", "text/css"],
    "/setup.js": ["setup.js", "text/javascript"],
    "/setup.css": ["setup.css", "text/css"],
    "/assets/airvote-icon.svg": ["assets/airvote-icon.svg", "image/svg+xml"],
  };
  const server = http.createServer((req, res) => {
    const asset = files[req.url];
    if (!asset) { res.writeHead(404).end(); return; }
    res.setHeader("Content-Type", asset[1]);
    res.end(fs.readFileSync(path.join(__dirname, "../../desktop/ui", asset[0])));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  let browser;
  try {
    browser = await chromium.launch({
      headless: true,
      args: ["--no-sandbox"],
      ...(process.env.CHROMIUM_PATH
        ? { executablePath: process.env.CHROMIUM_PATH }
        : {}),
    });
    const url = `http://127.0.0.1:${server.address().port}`;
    async function pageFor(error = "") {
      const page = await browser.newPage({ viewport: { width: 780, height: 660 } });
      await page.addInitScript((error) => {
        window.calls = [];
        window.connectionError = error;
        window.__TAURI__ = {
          core: {
            invoke: async (command, args) => {
              window.calls.push({ command, args });
              await new Promise((resolve) => setTimeout(resolve, 80));
              if (command === "connect_server" && window.connectionError)
                throw window.connectionError;
            },
          },
        };
      }, error);
      await page.goto(url);
      return page;
    }

    const automatic = await pageFor();
    await automatic.getByText("Workspace opened.").waitFor();
    assert.deepEqual(await automatic.evaluate(() => window.calls.map(x => x.command)), ["connect_server"]);
    assert.equal(await automatic.locator("input").count(), 0);
    await automatic.close();

    const offline = await pageFor("Network error at https://station.example/");
    await offline.getByRole("button", { name: "Retry connection" }).waitFor();
    assert.equal(await offline.getByText("station.example", {exact: false}).count(), 0);
    assert.equal(await offline.getByRole("button", {name:"Connection settings"}).count(), 0);
    assert.deepEqual((await offline.evaluate(() => window.calls)).map(x => x.command),
      ["connect_server", "reveal_setup"]);
    await offline.evaluate(() => { window.connectionError = ""; });
    await offline.getByRole("button", { name: "Retry connection" }).click();
    await offline.getByText("Workspace opened.", { exact: false }).waitFor();
    assert.equal((await offline.evaluate(() => window.calls))
      .filter(x => x.command === "connect_server").length, 2);
    await offline.close();

    const titlebar = await browser.newPage({ viewport: { width: 900, height: 40 } });
    await titlebar.addInitScript(() => {
      window.calls = [];
      let maximized = false;
      const frame = {
        isMaximized: async () => maximized,
        toggleMaximize: async () => { maximized = !maximized; },
        minimize: async () => window.calls.push("minimize"),
        close: async () => window.calls.push("close"),
      };
      window.__TAURI__ = {
        window: { getCurrentWindow: () => frame },
        core: { invoke: async (command, args) => window.calls.push([command, args.name]) },
      };
    });
    await titlebar.goto(url + "/titlebar.html");
    assert.equal(await titlebar.locator("#caption").innerText(), "");
    assert.deepEqual(await titlebar.locator("nav button").allTextContents(), [
      "Edit", "View", "Stations", "Votes", "Songs", "Charts", "Reports", "Tools", "Help",
    ]);
    await titlebar.getByRole("button", { name: "Votes", exact: true }).click();
    await titlebar.getByRole("button", { name: "Maximize", exact: true }).click();
    await titlebar.getByRole("button", { name: "Restore down" }).click();
    await titlebar.getByRole("button", { name: "Minimize", exact: true }).click();
    await titlebar.getByRole("button", { name: "Close", exact: true }).click();
    assert.deepEqual(await titlebar.evaluate(() => window.calls), [
      ["open_title_menu", "Votes"], "minimize", "close",
    ]);
    assert.ok(await titlebar.evaluate(() =>
      document.querySelector("#caption").offsetWidth > 0 && document.body.scrollWidth <= innerWidth
    ));
    await titlebar.close();

    const ordinary = await browser.newPage();
    await ordinary.goto(url);
    await ordinary.getByText("Open AirVote from the installed Windows application.").waitFor();
    await ordinary.close();

    console.log("Desktop UI passed: automatic startup, private offline retry, native menus, window controls and missing bridge.");
  } finally {
    if (browser) await browser.close();
    await new Promise((resolve) => server.close(resolve));
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
