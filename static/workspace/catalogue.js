document.addEventListener("input", event => {
  if (!event.target.matches("[data-video-search]")) return;
  const collection = event.target.closest("[data-video-collection]");
  const query = event.target.value.trim().toLocaleLowerCase();
  let count = 0;
  for (const item of collection.querySelectorAll(".video-grid li")) {
    item.hidden = !item.querySelector("div").textContent.toLocaleLowerCase().includes(query);
    if (!item.hidden) count++;
  }
  collection.querySelector("[data-result-count]").textContent = count + (count === 1 ? " video" : " videos");
  collection.querySelector("[data-video-empty]").hidden = count > 0;
});
