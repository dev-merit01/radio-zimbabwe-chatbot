"use strict";
(() => {
  const divider = document.getElementById("sidebar-divider");
  const sidebar = document.getElementById("sidebar");
  const desktop = matchMedia("(min-width: 701px)");
  const key = "airvote.navigation.width";
  const rail = 64;
  const minimum = 160;
  const maximum = 360;
  let width = 244;
  let expanded = width;
  let start;

  for (const item of sidebar.querySelectorAll(".nav-item")) {
    const label = Array.from(item.childNodes)
      .filter(node => node.nodeType === Node.TEXT_NODE)
      .map(node => node.textContent.trim()).join(" ").trim();
    if (label) item.title = label;
  }
  function resize(value) {
    width = value < minimum ? rail : Math.min(maximum, Math.round(value));
    document.body.style.setProperty("--sidebar-width", width + "px");
    sidebar.classList.toggle("icon-rail", desktop.matches && width === rail);
    divider.setAttribute("aria-valuenow", String(width));
    divider.setAttribute("aria-valuetext", width === rail ? "Icons only" : width + " pixels");
  }
  function save() {
    if (width > rail) expanded = width;
    try { localStorage.setItem(key, String(width)); } catch {}
  }
  try {
    const stored = Number(localStorage.getItem(key));
    if (stored >= rail && stored <= maximum) width = stored;
  } catch {}
  resize(width);
  desktop.addEventListener("change", () => resize(width));
  divider.addEventListener("pointerdown", event => {
    if (!event.isPrimary || event.button !== 0) return;
    start = { x: event.clientX, width };
    divider.setPointerCapture(event.pointerId);
    divider.classList.add("dragging");
    event.preventDefault();
    divider.focus();
  });
  divider.addEventListener("pointermove", event => {
    if (start && divider.hasPointerCapture(event.pointerId))
      resize(start.width + event.clientX - start.x);
  });
  divider.addEventListener("lostpointercapture", () => {
    start = null;
    divider.classList.remove("dragging");
    save();
  });
  divider.addEventListener("dblclick", () => { resize(width === rail ? expanded : rail); save(); });
  divider.addEventListener("keydown", event => {
    const sizes = { Home: rail, End: maximum, ArrowLeft: width - 16,
      ArrowRight: width === rail ? minimum : width + 16, Enter: width === rail ? expanded : rail };
    if (!Object.hasOwn(sizes, event.key)) return;
    event.preventDefault();
    resize(sizes[event.key]);
    save();
  });
})();
