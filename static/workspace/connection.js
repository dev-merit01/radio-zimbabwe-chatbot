"use strict";
(() => {
  const panel = document.querySelector(".av-recovery-card");
  if (!panel) return;
  const dialog = panel.closest("dialog");
  const retry = panel.querySelector(".av-retry");
  const status = panel.querySelector(".av-retry-status");
  let checking = false;

  function interrupted() {
    if (dialog && !dialog.open) {
      status.textContent = "";
      dialog.showModal();
      retry.focus();
    }
  }
  async function check(manual = false) {
    if (checking || (!manual && document.hidden)) return;
    checking = true;
    retry.disabled = true;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 8000);
    try {
      const response = await fetch("/healthz/", {cache: "no-store", signal: controller.signal});
      if (!response.ok || (await response.json()).status !== "ok") throw new Error();
      status.textContent = "";
      if (!dialog) location.replace("/");
      else if (dialog.open) dialog.close();
    } catch {
      interrupted();
      if (manual) status.textContent = "Still unable to connect. Try again when your connection returns.";
    } finally {
      clearTimeout(timeout);
      checking = false;
      retry.disabled = false;
    }
  }
  retry.addEventListener("click", () => check(true));
  dialog?.addEventListener("cancel", event => event.preventDefault());
  window.addEventListener("offline", interrupted);
  window.addEventListener("online", () => check());
  window.addEventListener("airvote-connection-failure", () => check());
  if (!navigator.onLine) interrupted();
  setInterval(() => { if (!dialog || dialog.open) check(); }, 20000);
  if (dialog && "serviceWorker" in navigator && window.isSecureContext) {
    navigator.serviceWorker.register("/airvote-sw.js").catch(() => {});
  }
})();
