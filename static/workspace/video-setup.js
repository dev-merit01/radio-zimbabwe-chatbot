(() => {
  const content = document.getElementById("modal-content");
  if (!content) return;
  new MutationObserver(() => {
    const form = content.querySelector(".show-form");
    if (!form || form.dataset.videoSetup || form.querySelector('[name="code"]')?.value !== "VIDEO50") return;
    form.dataset.videoSetup = "true";
    const start = form.querySelector('[name="campaign_start"]');
    const end = form.querySelector('[name="campaign_end"]');
    const enabled = form.querySelector('[name="is_enabled"]');
    if (!start.value && !end.value) enabled.checked = true;
    start.required = end.required = true;
    form.querySelector('[name="name"]').readOnly = true;
    form.querySelector(".show-form-help").textContent =
      "Save with voting enabled to publish the 100-video shortlist. If the start time has passed, voting opens immediately. A future start opens automatically at that time.";
  }).observe(content, {childList: true, subtree: true});
})();
