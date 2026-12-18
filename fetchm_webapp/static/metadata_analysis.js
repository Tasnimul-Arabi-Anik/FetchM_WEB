(() => {
  const {taxon, country, snapshot, total} = document.currentScript.dataset;
  const slug = text => text.replace(/[^\p{L}\p{N}_.-]+/gu, "-").slice(0, 80);
  const activeTab = document.querySelector(".metadata-tabbar [aria-current]");
  if (activeTab && activeTab.parentElement.scrollWidth > activeTab.parentElement.clientWidth) {
    activeTab.parentElement.scrollLeft = activeTab.offsetLeft - 16;
  }
  for (const shell of document.querySelectorAll(".plot-shell[data-figure]")) {
    const chart = shell.querySelector(".plotly-graph-div");
    if (!chart) continue;
    const key = shell.dataset.figure;
    if (key === "geography_map" && shell.clientWidth < 500) {
      Plotly.relayout(chart, {height: 295, "margin.l": 4, "margin.r": 4, "margin.b": 4, "margin.t": 54});
    }
    const filename = [taxon, country, key, snapshot].map(slug).join("_");
    const tools = document.createElement("div");
    tools.className = "figure-tools";
    const status = document.createElement("span");
    status.setAttribute("role", "status");
    const label = "Selected: " + Number(total).toLocaleString() + " genomes";
    status.textContent = label;
    tools.append(status);
    for (const format of ["png", "svg"]) {
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = format.toUpperCase();
      button.setAttribute("aria-label", "Download " + key.replaceAll("_", " ") + " as " + button.textContent);
      button.title = format === "png" ? "Download high-resolution PNG" : "Download SVG (WebGL points may be rasterized)";
      button.addEventListener("click", async () => {
        for (const b of tools.querySelectorAll("button")) b.disabled = true;
        status.textContent = "Preparing " + button.textContent + "...";
        try {
          await Plotly.downloadImage(chart, {
            format, filename, width: 1200, height: 760, scale: format === "png" ? 3 : 1
          });
          status.textContent = label;
        } catch {
          status.textContent = "Could not export. Retry or select another format.";
        } finally {
          for (const b of tools.querySelectorAll("button")) b.disabled = false;
        }
      });
      tools.append(button);
    }
    shell.append(tools);
  }
})();
