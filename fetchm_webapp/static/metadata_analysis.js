(() => {
  const {taxon, country, date} = document.currentScript.dataset;
  const slug = text => (text || "").replace(/[^\p{L}\p{N}_.-]+/gu, "-").slice(0, 80);
  const narrow = window.matchMedia("(max-width: 620px)").matches;
  const plotOf = shell => shell.querySelector(".plotly-graph-div");

  const activeTab = document.querySelector(".metadata-tabbar [aria-current]");
  if (activeTab && activeTab.parentElement.scrollWidth > activeTab.parentElement.clientWidth) {
    activeTab.parentElement.scrollLeft = activeTab.offsetLeft - 16;
  }

  // Long names take most of a phone screen, so they are cut shorter there. The full name stays in the hover box.
  function fitToScreen(shell) {
    const chart = plotOf(shell);
    if (!chart || !chart.layout || shell.dataset.fitted) return;
    shell.dataset.fitted = "true";
    if (!narrow) return;
    if (shell.dataset.figure === "geography_map") {
      const height = Math.round(chart.clientWidth * 0.56) + 12;
      chart.parentElement.style.height = height + "px";
      Plotly.relayout(chart, {height, "coloraxis.showscale": false});
      return;
    }
    const labels = chart.layout.yaxis && chart.layout.yaxis.ticktext;
    if (labels) {
      Plotly.relayout(chart, {
        "yaxis.ticktext": labels.map(text => text.length > 21 ? text.slice(0, 20).trimEnd() + "…" : text), "yaxis.tickfont.size": 12, "margin.r": 34, "xaxis.nticks": 3, "xaxis.tickangle": 0
      });
    }
  }

  function show(shell) {
    shell.hidden = false;
    const chart = plotOf(shell);
    if (!chart) return;
    Plotly.Plots.resize(chart);
    fitToScreen(shell);
  }

  async function save(shell, format, status) {
    const chart = plotOf(shell);
    const width = 1200;
    const height = Math.max(520, Math.round((chart.layout.height || 450) * 1.25));
    // On the page the title stands above the chart; an image needs its own.
    const layout = {
      ...chart.layout, width, height, autosize: false, paper_bgcolor: "#ffffff",
      title: {text: `${shell.dataset.title}: ${taxon}${country ? ", " + country : ""}`, x: 0.02, xanchor: "left", y: 0.97, yanchor: "top", font: {size: 20}},
      margin: {...chart.layout.margin, t: 74, l: Math.max(20, chart.layout.margin.l || 0)}
    };
    status.textContent = "Preparing " + format.toUpperCase() + "…";
    try {
      await Plotly.downloadImage({data: chart.data, layout}, {format, width, height, scale: format === "png" ? 3 : 1, filename: [taxon, country, shell.dataset.figure, date].filter(Boolean).map(slug).join("_")});
      status.textContent = "";
    } catch {
      status.textContent = "Could not save the image. Please try again.";
    }
  }

  for (const shell of document.querySelectorAll(".plot-shell[data-figure]")) {
    const chart = plotOf(shell);
    if (!chart) continue;
    const foot = document.createElement("div");
    foot.className = "plot-foot";
    const note = shell.querySelector(".plot-note");
    const tools = document.createElement("div");
    tools.className = "figure-tools";
    const status = document.createElement("span");
    status.setAttribute("role", "status");
    tools.append(status);
    const trace = chart.data && chart.data[0];
    const sizes = trace && trace.type === "bar" && trace.orientation === "h" && chart.data.length === 1 ? Array.from(trace.x) : [];
    if (sizes.length > 2 && Math.max(...sizes) / Math.max(1, Math.min(...sizes)) >= 50) {
      const log = document.createElement("button");
      log.type = "button";
      log.textContent = "Log scale";
      log.title = "Makes small counts visible beside large ones";
      log.setAttribute("aria-pressed", "false");
      log.addEventListener("click", () => {
        const on = log.getAttribute("aria-pressed") !== "true";
        log.setAttribute("aria-pressed", String(on));
        const top = Math.max(...sizes);
        Plotly.relayout(chart, on
          ? {"xaxis.type": "log", "xaxis.range": [Math.log10(0.7), Math.log10(top) * 1.12 + 0.1], "xaxis.dtick": 1, "xaxis.title.text": "Genomes (log scale)"}
          : {"xaxis.type": "linear", "xaxis.range": [0, top * 1.12], "xaxis.dtick": null, "xaxis.title.text": "Genomes"});
      });
      tools.append(log);
    }
    for (const format of ["png", "svg"]) {
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = format.toUpperCase();
      button.setAttribute("aria-label", `Save the chart ${shell.dataset.title} as ${format.toUpperCase()}`);
      button.addEventListener("click", () => save(shell, format, status));
      tools.append(button);
    }
    if (note) foot.append(note);
    foot.append(tools);
    shell.append(foot);
    const {filter, explore} = shell.dataset;
    if (filter && explore) {
      // A bar, a country or a year leads to its genomes, with their table and sequences.
      chart.classList.add("is-clickable");
      chart.on("plotly_click", event => {
        const point = event.points && event.points[0];
        if (!point) return;
        const label = filter === "year" ? String(point.x) : point.customdata && point.customdata[0];
        if (!label) return;
        const address = new URL(explore, location.href);
        if (filter === "year") { address.searchParams.set("from", label); address.searchParams.set("to", label); }
        else address.searchParams.set("f_" + filter, "=" + label);  // that label alone, as the bar counts it
        address.hash = "genomes";
        location.assign(address);
      });
      if (note) note.insertAdjacentText("beforeend", filter === "country" && shell.dataset.figure === "geography_map" ? ", or click a country." : filter === "year" ? ", or click a year." : ", or click a bar.");
    }
    if (!shell.hidden && !shell.closest("details:not([open])")) fitToScreen(shell);
  }

  // An odd chart at the end takes the full row.
  for (const columns of document.querySelectorAll(".chart-columns")) {
    if (columns.children.length % 2) {
      columns.lastElementChild.classList.add("is-wide");
      columns.lastElementChild.querySelectorAll(".plot-shell:not([hidden])").forEach(show);
    }
  }

  for (const panel of document.querySelectorAll("[data-chart]")) {
    const shells = [...panel.querySelectorAll(".plot-shell")];
    const choose = key => {
      for (const shell of shells) if (shell.dataset.figure !== key) shell.hidden = true;
      show(shells.find(shell => shell.dataset.figure === key));
      for (const button of panel.querySelectorAll("[data-view-button]")) button.setAttribute("aria-pressed", String(button.dataset.viewButton === key));
    };
    for (const button of panel.querySelectorAll("[data-view-button]")) button.addEventListener("click", () => choose(button.dataset.viewButton));
    const select = panel.querySelector("[data-view-select]");
    if (select) {
      select.value = shells[0].dataset.figure;
      select.addEventListener("change", () => choose(select.value));
    }
  }

  for (const details of document.querySelectorAll("[data-chart-details]")) {
    details.addEventListener("toggle", () => {
      if (details.open) details.querySelectorAll(".plot-shell:not([hidden])").forEach(show);
    });
  }

  for (const button of document.querySelectorAll("[data-copy]")) {
    button.addEventListener("click", async () => {
      const source = document.getElementById(button.dataset.copy);
      try {
        await navigator.clipboard.writeText(source.textContent);
        button.textContent = "Copied";
      } catch {
        getSelection().selectAllChildren(source);
        button.textContent = "Press Ctrl+C";
      }
      setTimeout(() => { button.textContent = button.dataset.copyLabel || "Copy commands"; }, 2500);
    });
  }
  // Genome only, or with proteins, genes and annotation too.
  for (const parts of document.querySelectorAll("[data-parts]")) {
    parts.hidden = false;
    const boxes = [...parts.querySelectorAll("input")];
    parts.addEventListener("change", event => {
      const chosen = boxes.filter(box => box.checked);
      if (!chosen.length) { event.target.checked = true; return; }
      for (const link of document.querySelectorAll("[data-ncbi]")) {
        link.href = link.href.replace(/include_annotation_type=[A-Z_,&a-z=]*?(?=&filename)/, "include_annotation_type=" + chosen.map(box => box.value).join("&include_annotation_type="));
      }
      for (const word of document.querySelectorAll("[data-include]")) word.textContent = chosen.map(box => box.dataset.word).join(",");
    });
  }
  // Which parts were already started, so nobody loses count.
  for (const link of document.querySelectorAll("[data-part]")) {
    link.addEventListener("click", () => link.classList.add("is-started"));
  }

  for (const select of document.querySelectorAll("select[data-submit]")) {
    select.addEventListener("change", () => select.form.requestSubmit());
  }
})();
