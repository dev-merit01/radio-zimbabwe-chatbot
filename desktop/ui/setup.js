"use strict";
(() => {
  const recovery = document.getElementById("recovery");
  const retry = document.getElementById("retry");
  const status = document.getElementById("status");
  const invoke = window.__TAURI__?.core?.invoke;

  async function connect() {
    if (retry.disabled) return;
    if (!invoke) {
      status.textContent = "Open AirVote from the installed Windows application.";
      return;
    }
    retry.disabled = true;
    recovery.hidden = true;
    status.classList.remove("error");
    status.textContent = "Connecting to AirVote securely…";
    try {
      await invoke("connect_server");
      status.textContent = "Workspace opened.";
    } catch {
      recovery.hidden = false;
      status.classList.add("error");
      status.textContent = "Your station is unavailable. You can retry here.";
      await invoke("reveal_setup");
    } finally {
      retry.disabled = false;
    }
  }
  retry.addEventListener("click", connect);
  void connect();
})();
