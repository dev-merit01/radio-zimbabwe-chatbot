"use strict";
(() => {
  const form = document.getElementById("report-filters");
  if (form) {
    const apply = document.getElementById("apply-report");
    if (apply) apply.hidden = true;
    form.addEventListener("change", event => {
      if (event.target.name === "station" || (event.target.name === "archived" && !event.target.checked)) {
        if (form.elements.show) form.elements.show.value = "";
        if (form.elements.tab?.value === "chart") form.elements.tab.value = "overview";
      }
      form.requestSubmit();
    });
  }
  // Refresh read-only panels without disturbing programme editors or keyboard focus.
  if (!document.getElementById("report-body") || document.getElementById("scoped-eligible-editor")) return;
  const dirty = new WeakSet();
  document.addEventListener("input", event => {
    const panel = event.target.closest("#report-body");
    if (panel && event.target.closest("form")) dirty.add(panel);
  });
  const editing = panel => dirty.has(panel) || panel.contains(document.activeElement) ||
    panel.querySelector("details[open], dialog[open]");
  let pending = false;
  async function refresh() {
    const body = document.getElementById("report-body");
    if (!body || pending || document.hidden || editing(body)) return;
    pending = true;
    try {
      const response = await fetch(location.href, {headers: {"X-AirVote-Fragment": "report"}, cache: "no-store"});
      if (response.redirected || response.status === 403) { location.reload(); return; }
      if (!response.ok) {
        if (response.status >= 500) window.dispatchEvent(new Event("airvote-connection-failure"));
        return;
      }
      const content = new DOMParser().parseFromString(await response.text(), "text/html");
      const next = content.getElementById("report-body");
      if (next && !editing(body) && !document.hidden) {
        const badge = document.getElementById("workspace-queue-count");
        if (badge && next.dataset.queueCount === undefined) { location.reload(); return; }
        if (badge) badge.textContent = next.dataset.queueCount;
        body.replaceWith(next);
      }
    } catch { window.dispatchEvent(new Event("airvote-connection-failure")); }
    finally { pending = false; }
  }
  setInterval(refresh, 30000);
  document.addEventListener("visibilitychange", refresh);
  window.addEventListener("online", refresh);
})();
