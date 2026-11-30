(function () {
  "use strict";

  const demo = globalThis.DeskDemo;
  const $ = (id) => document.getElementById(id);
  const write = (id, value) => { $(id).textContent = value; };
  const money = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const amount = (cents) => cents === null ? "—" : money.format(cents / 100);
  const withUnit = (cents) => cents === null ? "—" : `${amount(cents)} U`;
  const pct = (value, digits = 2) => {
    if (value === null) return "—";
    const rounded = Number(value.toFixed(digits));
    return `${rounded > 0 ? "+" : ""}${rounded.toFixed(digits)}%`;
  };
  const tone = (value) => value > 0 ? "positive" : value < 0 ? "negative" : "neutral";

  const views = { overview: "分析工作台", watchlist: "固定样本池", t7: "T+7 情景测算", design: "设计与方案" };
  const nav = document.querySelectorAll(".sidebar a[data-view]");
  function showView(moveFocus) {
    const requested = location.hash.slice(1);
    const selected = Object.hasOwn(views, requested) ? requested : "overview";
    for (const id of Object.keys(views)) $(id).hidden = id !== selected;
    for (const link of nav) {
      if (link.dataset.view === selected) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    }
    write("crumb", views[selected]);
    document.title = `${views[selected]} · CS2 Market Desk`;
    if (moveFocus) {
      $(`${selected}-title`).focus({ preventScroll: true });
      window.scrollTo(0, 0);
    }
  }
  document.querySelector(".skip").addEventListener("click", (event) => {
    event.preventDefault();
    $("main").focus();
  });
  window.addEventListener("hashchange", () => showView(true));
  showView(false);

  function tableRows(id, rows) {
    const render = document.createDocumentFragment();
    for (const row of rows) {
      const tr = document.createElement("tr");
      const label = tr.insertCell();
      const code = document.createElement("span");
      code.className = "item-id";
      code.textContent = row.id;
      const name = document.createElement("span");
      name.className = "item-name";
      name.textContent = row.name;
      label.append(code, name);
      tr.insertCell().textContent = demo.CATEGORY_NAMES[row.category];
      for (const value of [row.ask, row.bid]) {
        const cell = tr.insertCell();
        cell.className = "number";
        cell.textContent = amount(value);
      }
      const change = tr.insertCell();
      change.className = "number";
      change.dataset.tone = tone(row.change);
      change.textContent = pct(row.change, 1);
      const state = document.createElement("span");
      state.className = "state";
      state.dataset.status = row.status;
      state.textContent = demo.STATUS_NAMES[row.status];
      tr.insertCell().append(state);
      render.append(tr);
    }
    if (!rows.length) {
      const tr = document.createElement("tr");
      const label = tr.insertCell();
      label.colSpan = 6;
      label.className = "empty-row";
      label.textContent = "没有符合条件的样本";
      render.append(tr);
    }
    $(id).replaceChildren(render);
  }

  const coverage = demo.coverage();
  const both = coverage.reduce((total, group) => total + group.both, 0);
  write("metric-coverage", (both / demo.items.length * 100).toFixed(1));
  write("metric-count", demo.items.length);
  write("coverage-note", `${both} / ${demo.items.length} 件有双边报价`);
  const onlyAsk = demo.items.filter((row) => row.status === "ask").length;
  write("missing-note", `${onlyAsk} 件仅有卖价，${demo.items.length - both - onlyAsk} 件缺测。`);
  for (const group of coverage) {
    const name = demo.CATEGORY_NAMES[group.category];
    const item = document.createElement("li");
    const info = document.createElement("div");
    info.className = "coverage-info";
    const label = document.createElement("span");
    label.textContent = name;
    const count = document.createElement("strong");
    count.className = "mono";
    count.textContent = `${group.both} / ${group.total}`;
    info.append(label, count);
    const progress = document.createElement("progress");
    progress.max = group.total;
    progress.value = group.both;
    progress.setAttribute("aria-label", `${name}双边报价覆盖`);
    item.append(info, progress);
    $("category-coverage").append(item);
  }
  const snapshotIds = new Set(["D01", "D03", "D06", "D10", "D11"]);
  tableRows("sample-rows", demo.items.filter((row) => snapshotIds.has(row.id)));

  const search = $("watch-search");
  const category = $("watch-category");
  const status = $("watch-status");
  const sort = $("watch-sort");
  for (const [key, label] of Object.entries(demo.CATEGORY_NAMES)) category.add(new Option(label, key));
  function filterWatchlist() {
    const rows = demo.selectItems({ query: search.value, category: category.value, status: status.value, sort: sort.value });
    write("watch-count", `显示 ${rows.length} / ${demo.items.length} 件样本`);
    tableRows("watch-rows", rows);
  }
  search.addEventListener("input", filterWatchlist);
  for (const select of [category, status, sort]) select.addEventListener("change", filterWatchlist);
  $("watch-reset").addEventListener("click", () => {
    search.value = "";
    category.value = "all";
    status.value = "all";
    sort.value = "id";
    filterWatchlist();
  });
  filterWatchlist();

  const scenarioKeys = ["entry", "exit", "fee", "fixed", "hours"];
  const fields = Object.fromEntries(scenarioKeys.map((key) => [key, $(key)]));
  function runScenario() {
    const result = demo.scenario(Object.fromEntries(scenarioKeys.map((key) => [key, fields[key].value])));
    for (const key of scenarioKeys) {
      if (result.invalid.includes(key)) fields[key].setAttribute("aria-invalid", "true");
      else fields[key].removeAttribute("aria-invalid");
    }
    const message = $("scenario-status");
    let state = "neutral";
    let label = `已达到 ${demo.MIN_HOURS} 小时的演示门槛。`;
    if (result.invalid.length) {
      label = "请检查标记的参数，金额与费率最多保留两位小数。";
      state = "negative";
    } else if (!result.eligible) {
      label = `未达到 ${demo.MIN_HOURS} 小时的演示门槛，不展示情景盈亏。`;
      state = "warning";
    }
    if (message.textContent !== label) message.textContent = label;
    message.dataset.tone = state;
    write("scenario-proceeds", withUnit(result.proceeds ?? null));
    write("scenario-cost", withUnit(result.cost ?? null));
    write("scenario-break-even", withUnit(result.breakEven ?? null));
    write("scenario-net", withUnit(result.net ?? null));
    write("scenario-return", pct(result.rate ?? null));
    for (const id of ["scenario-net", "scenario-return"]) $(id).dataset.tone = tone(result.net);
  }
  for (const input of Object.values(fields)) input.addEventListener("input", runScenario);
  $("t7-reset").addEventListener("click", () => {
    for (const input of Object.values(fields)) input.value = input.defaultValue;
    runScenario();
  });
  runScenario();

  const svgNS = "http://www.w3.org/2000/svg";
  const plot = $("trend-plot");
  const dayRange = $("trend-day");
  let points = [];
  let geometry;

  function mark(tag, attrs, value) {
    const el = document.createElementNS(svgNS, tag);
    for (const [key, attribute] of Object.entries(attrs)) el.setAttribute(key, attribute);
    if (value !== undefined) el.textContent = value;
    return el;
  }

  function selectedDay(index) {
    const point = points[index];
    const a = amount(point.a * 100);
    const b = amount(point.b * 100);
    write("trend-date", point.date);
    write("trend-a", a);
    write("trend-b", b);
    dayRange.value = index;
    dayRange.setAttribute("aria-valuetext", `${point.date}，指数 A ${a}，指数 B ${b}`);
    if (!geometry) return;
    const { x, y, cursor, first, second } = geometry;
    const pos = x(index);
    cursor.setAttribute("x1", pos);
    cursor.setAttribute("x2", pos);
    for (const [tag, value] of [[first, point.a], [second, point.b]]) {
      tag.setAttribute("cx", pos);
      tag.setAttribute("cy", y(value));
    }
  }

  function drawTrend() {
    const width = plot.clientWidth;
    const height = plot.clientHeight;
    if (!width || !height || !points.length) return;
    const { left, right, top, bottom } = { left: 41, right: width - 14, top: 12, bottom: height - 26 };
    const values = points.flatMap(({ a, b }) => [a, b]);
    const low = Math.min(...values) - 0.35;
    const high = Math.max(...values) + 0.35;
    const rough = (high - low) / 4;
    const base = 10 ** Math.floor(Math.log10(rough));
    const step = ([1, 2, 2.5, 5, 10].find((size) => size * base >= rough) ?? 10) * base;
    const minTick = Math.floor(low / step);
    const maxTick = Math.ceil(high / step);
    const x = (index) => left + index * (right - left) / (points.length - 1);
    const y = (value) => bottom - (value / step - minTick) * (bottom - top) / (maxTick - minTick);
    const fragment = document.createDocumentFragment();
    for (let tick = minTick; tick <= maxTick; tick += 1) {
      const value = tick * step;
      const pos = y(value);
      fragment.append(mark("line", { x1: left, x2: right, y1: pos, y2: pos, class: "chart-grid" }));
      fragment.append(mark("text", { x: left - 7, y: pos + 4, "text-anchor": "end", class: "chart-label" }, Number(value.toFixed(2))));
    }
    const last = points.length - 1;
    for (const index of [0, Math.floor(last / 2), last]) {
      const anchor = index === 0 ? "start" : index === last ? "end" : "middle";
      fragment.append(mark("text", { x: x(index), y: height - 7, "text-anchor": anchor, class: "chart-label" }, points[index].date.slice(5)));
    }

    for (const key of ["a", "b"]) {
      const path = points.map((row, index) => `${index ? "L" : "M"}${x(index).toFixed(2)},${y(row[key]).toFixed(2)}`).join(" ");
      fragment.append(mark("path", { d: path, class: `chart-series chart-${key}` }));
    }
    const cursor = mark("line", { y1: top, y2: bottom, class: "chart-cursor" });
    const first = mark("circle", { r: 4, class: "chart-point point-a" });
    const second = mark("circle", { r: 4, class: "chart-point point-b" });
    fragment.append(cursor, first, second);
    plot.setAttribute("viewBox", `0 0 ${width} ${height}`);
    plot.replaceChildren(fragment);
    geometry = { x, y, cursor, first, second, left, right };
    selectedDay(Number(dayRange.value));
  }

  function chooseWindow(days) {
    points = demo.period(days);
    geometry = null;
    const last = points.at(-1);
    write("trend-period", `${points[0].date} 至 ${last.date}`);
    for (const key of ["a", "b"]) {
      write(`metric-${key}`, amount(last[key] * 100));
      write(`change-${key}`, `${pct(last[key] - 100)} · ${days} 日`);
      $(`change-${key}`).dataset.tone = tone(last[key] - 100);
    }
    dayRange.max = points.length - 1;
    selectedDay(points.length - 1);
    drawTrend();
  }

  for (const input of document.querySelectorAll('input[name="window"]')) {
    input.addEventListener("change", () => chooseWindow(Number(input.value)));
  }
  dayRange.addEventListener("input", () => selectedDay(Number(dayRange.value)));
  plot.addEventListener("pointermove", (event) => {
    if (!geometry || event.pointerType !== "mouse") return;
    const local = event.clientX - plot.getBoundingClientRect().left;
    const { left, right } = geometry;
    const index = Math.max(0, Math.min(points.length - 1, Math.round((local - left) / (right - left) * (points.length - 1))));
    if (index !== Number(dayRange.value)) selectedDay(index);
  });
  new ResizeObserver(drawTrend).observe(plot);
  chooseWindow(Number(document.querySelector('input[name="window"]:checked').value));
}());
