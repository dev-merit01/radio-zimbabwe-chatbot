"use strict";
// Both the staff report and the studio submit the same numeric depth as before.
customElements.define("chart-depth", class extends HTMLElement {
  connectedCallback() {
    if (this.querySelector("select")) return;
    const input = this.querySelector("input");
    const label = input.closest("label");
    const field = document.createElement("label");
    field.append("Positions to show ");
    const select = document.createElement("select");
    select.setAttribute("aria-label", "Positions to show");
    const presets = [10, 20, 40, 50, 100];
    for (const size of presets) select.add(new Option("Top " + size, String(size)));
    select.add(new Option("Custom", "custom"));
    select.value = presets.includes(Number(input.value)) ? input.value : "custom";
    field.append(select);
    this.prepend(field);
    label.firstChild.textContent = "Custom positions ";
    label.hidden = select.value !== "custom";
    select.addEventListener("change", () => {
      label.hidden = select.value !== "custom";
      if (!label.hidden) {
        input.focus();
        input.select();
      } else {
        input.value = select.value;
        input.form.requestSubmit();
      }
    });
  }
});
