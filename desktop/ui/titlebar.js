"use strict";
(() => {
  const frame = window.__TAURI__.window.getCurrentWindow();
  const maximize = document.getElementById("maximize");
  async function syncMaximize() {
    const maximized = await frame.isMaximized();
    const label = maximized ? "Restore down" : "Maximize";
    maximize.toggleAttribute("data-maximized", maximized);
    maximize.setAttribute("aria-label", label);
    maximize.title = label;
  }
  document.getElementById("minimize").onclick = () => frame.minimize();
  maximize.onclick = async () => { await frame.toggleMaximize(); await syncMaximize(); };
  document.getElementById("close").onclick = () => frame.close();
  window.addEventListener("resize", syncMaximize);
  syncMaximize();
  const menus = [...document.querySelectorAll("nav button")];
  for (const [index, button] of menus.entries()) {
    button.setAttribute("aria-haspopup", "menu");
    button.onclick = () => window.__TAURI__.core.invoke("open_title_menu", {
      name: button.textContent, x: button.getBoundingClientRect().left,
    });
    button.onkeydown = event => {
      if (event.key === "ArrowDown") button.click();
      else if (event.key === "ArrowRight") menus[(index + 1) % menus.length].focus();
      else if (event.key === "ArrowLeft") menus[(index + menus.length - 1) % menus.length].focus();
      else return;
      event.preventDefault();
    };
  }
})();
