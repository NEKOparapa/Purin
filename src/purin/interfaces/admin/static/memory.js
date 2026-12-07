document.documentElement.classList.add("memory-interactive");

document.addEventListener("click", (event) => {
  const toggle = event.target.closest(".memory-switch");
  if (toggle) {
    toggle.setAttribute("aria-expanded", String(toggle.getAttribute("aria-expanded") !== "true"));
  }
});

const directoryStates = new WeakMap();
document.addEventListener("htmx:beforeSwap", (event) => {
  if (event.detail.target.id !== "memory-content") return;
  const directory = event.detail.target.querySelector(".memory-directory");
  if (!directory) return;
  directoryStates.set(event.detail.xhr, {
    openAreas: Array.from(directory.querySelectorAll("details[open]"), (folder) => folder.dataset.area),
    scrollTop: directory.scrollTop,
  });
});

document.addEventListener("htmx:afterSwap", (event) => {
  if (event.target.id !== "memory-content") return;
  const directory = event.target.querySelector(".memory-directory");
  if (!directory) return;
  const previous = directoryStates.get(event.detail.xhr);
  if (previous) {
    for (const folder of directory.querySelectorAll("details")) {
      if (previous.openAreas.includes(folder.dataset.area)) folder.open = true;
    }
    directory.scrollTop = previous.scrollTop;
  }
  const reader = event.target.querySelector(".memory-reader");
  reader.focus({ preventScroll: true });
  const top = reader.getBoundingClientRect().top;
  if (top < 0 || top >= window.innerHeight) reader.scrollIntoView({ block: "start" });
});
