/* Against an isolated, seeded development database. Never point at production. */
const { chromium } = require("playwright");
const assert = require("node:assert/strict");
(async () => {
  const browser = await chromium.launch({
    headless: true,
    ...(process.env.CHROMIUM_PATH
      ? { executablePath: process.env.CHROMIUM_PATH }
      : {}),
    args: ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"],
  });
  const page = await browser.newPage({
    viewport: { width: 1440, height: 1000 },
    reducedMotion: "reduce",
  });
  const errors = [];
  page.on("pageerror", (e) => errors.push(e.message));
  await page.goto(process.env.TEST_BASE_URL || "http://127.0.0.1:8765");
  assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
  await page.getByRole("button", { name: "Switch to dark mode" }).click();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  await page.getByRole("button", { name: "Switch to light mode" }).click();
  await page.getByLabel("Username").fill("ui-operator");
  await page
    .getByLabel("Password", { exact: true })
    .fill("local-browser-test-only");
  await page.getByRole("button", { name: "Sign in", exact: true }).click();
  await page
    .locator("#connection")
    .getByText("Connected", { exact: true })
    .waitFor();
  assert.equal(await page.locator(".metric").count(), 4);
  // A strict Content Security Policy blocks inline error handlers. The
  // station logo must still recover if a remote or configured image fails.
  const stationLogo = page.locator("img[data-logo-fallback]").first();
  const fallbackLogo = await stationLogo.getAttribute("data-logo-fallback");
  assert.ok(fallbackLogo, "A local station-logo fallback must be available");
  assert.equal(await stationLogo.getAttribute("onerror"), null);
  await stationLogo.evaluate(img => { img.src = "/static/missing-station-logo.png"; });
  await page.waitForFunction(() => {
    const img = document.querySelector("img[data-logo-fallback]");
    return img && img.getAttribute("src") === img.dataset.logoFallback;
  });
  assert.equal(await stationLogo.getAttribute("src"), fallbackLogo);
  // Both themes must work without changing navigation or voting state.
  assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
  assert.equal(
    await page.locator(".panel").first().evaluate(el => getComputedStyle(el).backgroundColor),
    "rgb(255, 255, 255)",
  );
  await page.getByRole("button", { name: "Switch to dark mode" }).click();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  assert.equal(
    await page.locator(".panel").first().evaluate(el => getComputedStyle(el).backgroundColor),
    "rgb(26, 43, 64)",
  );
  assert.equal(
    await page.evaluate(() => localStorage.getItem("airvote.appearance.theme." + document.documentElement.dataset.account)),
    "dark",
  );
  await page.screenshot({ path: "/tmp/airvote-dark-overview.png", fullPage: true });
  const destinations = page.locator('#sidebar nav .nav-item');
  const icons = await destinations.evaluateAll(items => items.map(item => {
    const ref = item.querySelector('svg use')?.getAttribute('href');
    return ref && document.getElementById(ref.slice(1)) ? ref : null;
  }));
  assert.ok(icons.every(Boolean), "Each sidebar destination has a defined icon.");
  assert.equal(new Set(icons).size, icons.length, "Sidebar icons are distinct.");
  const divider = page.getByRole("separator", { name: "Navigation width" });
  const edge = await divider.boundingBox();
  await page.mouse.move(edge.x + edge.width / 2, 160);
  await page.mouse.down();
  await page.mouse.move(64, 160, { steps: 10 });
  await page.mouse.up();
  assert.equal(await divider.getAttribute("aria-valuenow"), "64");
  assert.equal(await page.locator("#sidebar .station-logo img").isVisible(), true);
  assert.equal(await page.locator('#sidebar img[src*="airvote/"]').count(), 0);
  assert.equal(await page.locator("#sidebar").evaluate(el => el.offsetWidth), 64);
  await page.getByRole("link", { name: "Create accounts", exact: true }).click();
  await page.waitForFunction(() => document.querySelector("#sidebar-divider")?.getAttribute("aria-valuenow") === "64");
  await divider.press("ArrowRight");
  assert.equal(await divider.getAttribute("aria-valuenow"), "160");
  await page.locator('.role-grid a[href="?role=director"]').click();
  const password = page.getByLabel("Password", { exact: true });
  assert.equal(await password.getAttribute("type"), "password");
  const usernameBox = await page.getByLabel("Username", { exact: true }).boundingBox();
  const passwordBox = await password.boundingBox();
  for (const axis of ["y", "width", "height"])
    assert.ok(Math.abs(usernameBox[axis] - passwordBox[axis]) <= 1, "Credential geometry: " + axis);
  await password.fill("Mavhunga@TM");
  await page.getByRole("button", { name: "Show password" }).click();
  assert.equal(await password.getAttribute("type"), "text");
  await page.getByRole("button", { name: "Hide password" }).click();
  assert.equal(await password.getAttribute("type"), "password");
  assert.equal(await password.inputValue(), "Mavhunga@TM");
  // The same appearance preference follows staff onto the profile screen.
  await page.goto(new URL("/accounts/profile/", page.url()).href);
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  assert.equal(
    await page.locator(".profile-page .panel").first().evaluate(el => getComputedStyle(el).backgroundColor),
    "rgb(26, 43, 64)",
  );
  await page.getByRole("link", { name: "Back to workspace" }).click();
  await page.locator("#connection").getByText("Connected", { exact: true }).waitFor();
  for (const section of ["review", "catalogue", "shows", "eligibility"]) {
    await page.locator('nav [data-page="' + section + '"]').click();
    await page.locator('#page-content[aria-busy="false"]').waitFor();
    assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
    const surface = await page.locator(".panel").first()
      .evaluate(el => getComputedStyle(el).backgroundColor);
    assert.ok(
      ["rgb(26, 43, 64)", "rgb(32, 51, 75)"].includes(surface),
      "Dark panel in " + section + ": " + surface,
    );
  }
  await page.locator('nav [data-page="administration"]').click();
  await page.getByRole("button", { name: /Connections & queues/ }).click();
  await page.getByRole("heading", { name: "SMS gateways" }).waitFor();
  await page.getByLabel("Enable SMS voting").check();
  await page.getByRole("button", { name: "Save SMS settings" }).click();
  await page.getByRole("button", { name: "Generate pairing code" }).click();
  await page.getByLabel("Gateway name").fill("Browser test device");
  await page.locator("#modal-submit").click();
  const pairing = page.locator("#page-content [role=status] code");
  await pairing.waitFor();
  assert.match(await pairing.textContent(), /^[a-f0-9]{32}$/);
  await page.locator('nav [data-page="incoming"]').click();
  await page.getByLabel("Source", { exact: true }).selectOption("sms");
  await page.getByRole("heading", { name: "Voting channels" }).waitFor();
  assert.equal(await page.getByLabel("Source", { exact: true }).inputValue(), "sms");
  await page.reload();
  await page.locator("#connection").getByText("Connected", { exact: true }).waitFor();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  await page.locator("#appearance-open").click();
  await page.locator("#appearance-dialog").waitFor({ state: "visible" });
  await page.locator('#appearance-dialog input[value="light"]').check();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
  await page.getByRole("button", { name: "Done" }).click();
  await page.locator("#appearance-dialog").waitFor({ state: "hidden" });
  await page.reload();
  await page.locator("#connection").getByText("Connected", { exact: true }).waitFor();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
  assert.equal(
    await page.locator(".panel").first().evaluate(el => getComputedStyle(el).backgroundColor),
    "rgb(255, 255, 255)",
  );
  await page.screenshot({ path: "/tmp/rz-overview.png", fullPage: true });
  for (const section of [
    "incoming",
    "review",
    "catalogue",
    "archives",
    "activity",
    "connections",
  ]) {
    if (["activity", "connections"].includes(section)) {
      await page.locator('nav [data-page="administration"]').click();
      await page.locator('#page-content[aria-busy="false"]').waitFor();
      await page.locator(`#page-content [data-page="${section}"]`).click();
    } else {
      await page.locator(`nav [data-page="${section}"]`).click();
    }
    await page.locator('#page-content[aria-busy="false"]').waitFor();
    assert.equal(
      await page.locator("#page-content .loading").count(),
      0,
      section,
    );
    assert.equal(
      await page.locator("#offline-banner").isVisible(),
      false,
      section,
    );
  }
  await page.locator('nav [data-page="catalogue"]').click();
  await page.getByRole("button", { name: "Add song", exact: true }).click();
  await page.getByLabel("Main artist", { exact: true }).fill("Browser Test Artist");
  await page
    .getByLabel("Song title", { exact: true })
    .fill("Browser Test Song " + Date.now());
  await page.locator('#modal input[name="featured_artists"]').fill("Test Guest");
  await page.getByRole("button", { name: "+ Add featured artist" }).click();
  assert.equal(await page.locator('#modal input[name="featured_artists"]').count(), 2);
  await page.locator('#modal input[name="featured_artists"]').nth(1).fill("Second Guest");
  await page.getByRole("button", { name: "Save changes" }).click();
  await page.locator("#modal").waitFor({ state: "hidden" });
  // Main catalogue search must update without submitting the form, preserve
  // focus and restore the full catalogue when the query is cleared.
  const liveSearch = page.getByRole("searchbox", { name: "Search records" });
  await liveSearch.fill("no-such-record-in-the-catalogue-999");
  await page.locator("#page-content .panel .empty").waitFor({state:"visible"});
  assert.equal(await liveSearch.inputValue(), "no-such-record-in-the-catalogue-999");
  await liveSearch.fill("Browser Test Artist");
  await page.locator("tbody tr").filter({hasText:"Browser Test Artist"}).first().waitFor();
  await page.waitForFunction(() => document.querySelector("#page-content .table-footer")?.textContent.includes("1 record"));
  assert.equal(await liveSearch.evaluate(el=>document.activeElement===el), true);
  await liveSearch.fill("");
  await page.waitForFunction(() => {
    const rows = document.querySelectorAll("#page-content tbody tr");
    return rows.length >= 3 && document.querySelector("#page-content[aria-busy='false']");
  });
  await liveSearch.fill("Browser Test Artist");
  await page.waitForFunction(() =>
    document.querySelector("#page-content .table-footer")?.textContent.includes("1 record") &&
    document.querySelector("#page-content[aria-busy='false']")
  );
  const row = page.locator("tbody tr").first();
  assert.ok((await row.innerText()).includes("Browser Test Artist feat. Test Guest, Second Guest"));
  await row.getByRole("button", { name: "Edit", exact: true }).click();
  assert.equal(await page.getByLabel("Main artist", { exact: true }).inputValue(), "Browser Test Artist");
  assert.deepEqual(
    await page.locator('#modal input[name="featured_artists"]').evaluateAll(
      nodes => nodes.map(node => node.value)
    ),
    ["Test Guest", "Second Guest"],
  );
  await page.locator('#modal input[name="featured_artists"]').nth(1).fill("New Guest");
  await page.getByRole("button", { name: "Save changes" }).click();
  await page.locator("#modal").waitFor({ state: "hidden" });
  await page.locator("tbody tr").filter({hasText:"New Guest"}).first().waitFor();
  assert.ok((await row.innerText()).includes("verified"));
  assert.equal(await row.getByRole("button", {name: "Verify", exact: true}).count(), 0);
  await row.getByRole("button", { name: "Merge", exact: true }).click();
  await page.getByLabel("Search artist or title").fill("Example");
  await page
    .locator("#merge-target option")
    .filter({ hasText: "Morning Light" })
    .waitFor({ state: "attached" });
  await page.getByLabel("Search artist or title").fill("");
  assert.equal(await page.locator("#merge-target option").count(), 1);
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  const studioUrl = page.url();
  await page.getByRole("link", {name:"Import Excel", exact:true}).click();
  await page.getByRole("link", {name:"Download Excel template"}).waitFor();
  const workbook = require("node:child_process").execFileSync("python", ["-c", [
    "from openpyxl import Workbook", "from io import BytesIO", "import sys",
    "book = Workbook()", "sheet = book.active", "sheet.append(('Artist', 'Song title'))",
    "sheet.append(('Import test band', 'Test single'))",
    "sheet.append(('Import test band', 'TEST single'))",
    "out = BytesIO()", "book.save(out)", "sys.stdout.buffer.write(out.getvalue())",
  ].join("\n")]);
  await page.getByLabel("Excel workbook (.xlsx)").setInputFiles({
    name:"songs.xlsx", mimeType:"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    buffer:workbook,
  });
  await page.getByRole("button", {name:"Preview songs"}).click();
  assert.deepEqual(await page.locator(".import-preview dd").allTextContents(), ["1","0","1","0","0"]);
  await page.getByRole("button", {name:"Add verified songs", exact:true}).click();
  await page.getByText("1 new song added and verified.", {exact:true}).waitFor();
  await page.goto(studioUrl);
  await page.locator('nav [data-page="overview"]').click();
  await page.locator('#page-content[aria-busy="false"]').waitFor();
  const downloadPromise = page.waitForEvent("download");
  await page.getByRole("link", { name: "Save Excel sheet", exact: true }).click();
  const download = await downloadPromise;
  assert.ok(download.suggestedFilename().endsWith(".xlsx"));
  await page.locator('nav [data-page="incoming"]').click();
  await page.locator('#page-content[aria-busy="false"]').waitFor();
  const voteSearch = page.getByRole("searchbox", { name: "Search records" });
  await voteSearch.fill("unmatched-vote-search-999");
  await page.locator("#page-content .panel .empty").waitFor({state:"visible"});
  await voteSearch.fill("Example Artist");
  await page.locator("tbody tr").filter({hasText:"Example Artist"}).first().waitFor();
  assert.equal(await voteSearch.inputValue(),"Example Artist");
  // The search filters while typing; a separate Search button is not needed.
  assert.equal(await page.locator("#search-form button[type=submit]").count(), 0);
  // Incoming-vote cards show their labels and fit the phone viewport without
  // hiding the incoming channel, listener or vote text.
  await page.setViewportSize({ width: 390, height: 844 });
  const incomingCards = page.locator("#page-content .table-wrap--cards").first();
  assert.equal(await incomingCards.count(), 1);
  assert.ok(await incomingCards.locator('td[data-label="Vote"]').count() > 0);
  assert.ok(await incomingCards.locator('td[data-label="Source"]').count() > 0);
  assert.equal(await incomingCards.evaluate(el =>
    el.querySelector("table").getBoundingClientRect().width <=
    el.getBoundingClientRect().width + 1
  ), true, "incoming vote cards must not overflow their panel");
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  const submissions = page.locator("#page-content .panel").filter({
    has: page.getByRole("heading", { name: "Recent submissions" }),
  });
  if (await submissions.count()) {
    assert.ok(await submissions.locator('td.submission-result[data-label="Result"]').count() > 0);
    assert.equal(await submissions.locator(".table-wrap--cards").count(), 1);
  }
  await page.evaluate(() => navigator.serviceWorker.ready);
  await page.waitForFunction(() => !!navigator.serviceWorker.controller);
  await page.context().setOffline(true);
  await page.getByRole("dialog", { name: "Connection interrupted" }).waitFor();
  await page.locator("#offline-banner").waitFor({ state: "visible" });
  await page.context().setOffline(false);
  await page
    .locator("#connection")
    .getByText("Connected", { exact: true })
    .waitFor();
  await page.locator(".av-recovery-dialog").waitFor({state: "hidden"});
  // Simulate an unreachable origin for the worker as well as the page.
  const http = require("node:http");
  const upstream = new URL(page.url()).origin;
  let reachable = true;
  const gateway = http.createServer((request, response) => {
    if (!reachable) return request.socket.destroy();
    const forwarded = http.request(new URL(request.url, upstream), {method: request.method}, result => {
      response.writeHead(result.statusCode, result.headers);
      result.pipe(response);
    });
    forwarded.on("error", () => response.destroy());
    request.pipe(forwarded);
  });
  await new Promise(resolve => gateway.listen(0, "127.0.0.1", resolve));
  const offlineContext = await browser.newContext({viewport: {width: 360, height: 740}});
  try {
    const recovery = await offlineContext.newPage();
    const origin = "http://127.0.0.1:" + gateway.address().port;
    await recovery.goto(origin + "/accounts/login/");
    await recovery.waitForFunction(() => !!navigator.serviceWorker.controller);
    reachable = false;
    await recovery.goto(origin + "/accounts/staff/");
    await recovery.getByRole("heading", {name: "Connection interrupted"}).waitFor();
    await recovery.getByRole("button", {name: "Retry connection"}).click();
    await recovery.getByRole("status").filter({hasText:"Still unable to connect"}).waitFor();
    const paths = await recovery.evaluate(async () =>
      (await (await caches.open("airvote-recovery-v1")).keys()).map(req => new URL(req.url).pathname).sort());
    assert.deepEqual(paths, ["/airvote-offline/", "/static/images/airvote/app-icon.png", "/static/workspace/connection.css", "/static/workspace/connection.js"]);
    reachable = true;
    await recovery.getByRole("button", {name: "Retry connection"}).click();
    await recovery.getByRole("button", {name:"Sign in", exact:true}).waitFor();
  } finally {
    await offlineContext.close();
    gateway.closeAllConnections();
    await new Promise(resolve => gateway.close(resolve));
  }
  // Mobile must be usable at real Android WebView viewport sizes.
  for (const width of [320, 360, 390, 430, 700]) {
    await page.setViewportSize({ width, height: 640 });
    const toggle = page.getByRole("button", { name: "Toggle navigation" });
    await toggle.click();
    assert.equal(await toggle.getAttribute("aria-expanded"), "true");
    assert.equal(await page.locator("#sidebar-backdrop").isVisible(), true);
    assert.equal(await page.evaluate(() => document.body.classList.contains("nav-open")), true);
    assert.equal(await page.locator("#sidebar nav").evaluate(el => getComputedStyle(el).overflowY), "auto");
    await page.locator("#sidebar-close").click();
    assert.equal(await toggle.getAttribute("aria-expanded"), "false");
    assert.equal(await page.locator("#sidebar-backdrop").isVisible(), false);
    assert.equal(await page.evaluate(() => document.body.classList.contains("nav-open")), false);

    // Open the current week's chart. It must not make the whole page pan.
    await toggle.click();
    await page.locator('nav [data-page="overview"]').click();
    await page.locator('#page-content[aria-busy="false"]').waitFor();
    assert.equal(await toggle.getAttribute("aria-expanded"), "false");
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false, "overview width " + width);
    const chartScroll = page.locator(".content-grid .table-wrap").first();
    if (await chartScroll.count()) {
      const dimensions = await chartScroll.evaluate(el => ({ container: el.clientWidth, table: el.querySelector("table")?.scrollWidth || 0, scrolling: el.scrollWidth > el.clientWidth }));
      if (dimensions.table > dimensions.container) assert.equal(dimensions.scrolling, true, "chart should scroll inside card at " + width);
    }
    await toggle.click();
    await page.locator('#sidebar-backdrop').click({position: {x: width - 12, y: 140}});
    assert.equal(await toggle.getAttribute("aria-expanded"), "false");
  }
  await page.setViewportSize({ width: 390, height: 844 });
  await page.getByRole("button", { name: "Toggle navigation" }).click();
  await page.locator('nav [data-page="review"]').click();
  await page.locator('#page-content[aria-busy="false"]').waitFor();
  assert.equal(
    await page.evaluate(() => document.documentElement.scrollWidth > innerWidth),
    false,
  );
  await page.screenshot({ path: "/tmp/rz-mobile.png", fullPage: true });
  // Dark remains usable in a compact Android WebView. Appearance is reachable
  // from the drawer and switching it closes the drawer before opening dialog.
  await page.getByRole("button", { name: "Switch to dark mode" }).click();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "dark");
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > innerWidth), false);
  await page.getByRole("button", { name: "Toggle navigation" }).click();
  await page.locator("#appearance-open").click();
  await page.locator("#appearance-dialog").waitFor({ state: "visible" });
  assert.equal(await page.locator("#sidebar-backdrop").isVisible(), false);
  assert.equal(await page.locator("#appearance-dialog input[value='dark']").isChecked(), true);
  await page.locator("#appearance-close").click();
  await page.screenshot({ path: "/tmp/airvote-dark-mobile.png", fullPage: true });
  await page.getByRole("button", { name: "Switch to light mode" }).click();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "light");
  assert.deepEqual(errors, []);
  console.log(
    "Browser checks passed: login, seven sections, add/verify/merge search, Excel, offline/reconnect and mobile layout.",
  );
  await browser.close();
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
