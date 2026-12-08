"use strict";

document.addEventListener("DOMContentLoaded", () => {
  // Older signed clients mark the workspace but do not report their version.
  if (!document.documentElement.hasAttribute("data-airvote-desktop")) return;
  const installed = document.documentElement.dataset.airvoteDesktop;
  const interval = 5 * 60 * 1000;
  const snooze = 30 * 60 * 1000;
  const key = "airvote.update.snooze";
  let deferred = {};
  let checking = false;
  let reminderTimer;
  let offered;
  let dialog;
  try { deferred = JSON.parse(sessionStorage.getItem(key)) || {}; } catch {}

  function newer(version) {
    const parts = version.split(".").map(Number);
    const local = (installed || "2.4.4").split(".").map(Number);
    const index = parts.findIndex((value, i) => value !== local[i]);
    return index >= 0 && parts[index] > local[index];
  }

  function later() {
    deferred = { version: offered, until: Date.now() + snooze };
    try { sessionStorage.setItem(key, JSON.stringify(deferred)); } catch {}
    clearTimeout(reminderTimer);
    reminderTimer = setTimeout(check, snooze);
    dialog.close();
  }

  function show(version) {
    if (!dialog) {
      dialog = document.createElement("dialog");
      dialog.className = "appearance-dialog";
      dialog.setAttribute("aria-labelledby", "airvote-update-title");
      dialog.innerHTML = `<h2 id="airvote-update-title">AirVote update available</h2>
        <p class="release-message"></p><p class="release-instructions"></p>
        <div class="modal-actions"><button type="button" class="button secondary">Later</button></div>`;
      dialog.querySelector(".release-instructions").textContent = installed
        ? "Save your work before installing. AirVote will close during installation."
        : "To install this release, open Help and choose Check for updates.";
      dialog.querySelector("button").addEventListener("click", later);
      dialog.addEventListener("cancel", event => { event.preventDefault(); later(); });
      if (installed) {
        const install = document.createElement("button");
        install.className = "button primary";
        install.textContent = "Install update";
        install.addEventListener("click", () => {
          later();
          location.assign("/desktop/check-for-update");
        });
        dialog.querySelector(".modal-actions").append(install);
      }
      document.body.append(dialog);
    }
    offered = version;
    dialog.querySelector(".release-message").textContent = `Kuiper Data Labs has released AirVote ${version} for Windows.`;
    if (!dialog.open) dialog.showModal();
  }

  async function check() {
    if (checking || document.hidden) return;
    checking = true;
    try {
      const response = await fetch("/api/desktop/release", {
        headers: document.body.dataset.activeStation ? {"X-AirVote-Station": document.body.dataset.activeStation} : {},
        credentials: "same-origin", cache: "no-store", signal: AbortSignal.timeout(35000),
      });
      if (!response.ok) {
        if ([401, 403].includes(response.status)) dialog?.close();
        return;
      }
      const { version } = await response.json();
      if (!/^\d{1,6}(\.\d{1,6}){2}$/.test(version) || !newer(version)) {
        dialog?.close();
        return;
      }
      if (document.hidden || (deferred.version === version && Date.now() < deferred.until)) return;
      show(version);
    } catch {
      // The next check retries if the network or the release feed is unavailable.
    } finally {
      checking = false;
    }
  }

  check();
  setInterval(check, interval);
  document.addEventListener("visibilitychange", () => { if (!document.hidden) check(); });
});
