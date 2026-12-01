"use strict";

const $ = (id) => document.getElementById(id);
const numbers = new Intl.NumberFormat("zh-CN");
const dates = new Intl.DateTimeFormat("zh-CN", {
  year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit",
  minute: "2-digit", second: "2-digit", hourCycle: "h23",
});
const clock = new Intl.DateTimeFormat("zh-CN", {
  hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

const state = {
  ready: false,
  changingRun: false,
  run: "",
  q: "",
  type: "",
  cursors: [""],
  nextCursor: null,
  scanLimited: false,
  rowsSignature: "",
  summaryRequest: null,
  listRequest: null,
  detailRequest: null,
  trend: [],
};

function node(tag, className, text) {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (text !== undefined) item.textContent = text;
  return item;
}

function visibleText(value, fallback = "—") {
  return typeof value === "string" && value.trim() ? value
    : typeof value === "number" ? String(value) : fallback;
}

function count(value) {
  return typeof value === "number" && Number.isFinite(value) && value >= 0
    ? value : null;
}

function timestamp(value, minute = false) {
  if (typeof value === "string" && !value.trim()) return null;
  let source = value;
  if (typeof value === "string" && /^\d+(\.\d+)?$/.test(value)) source = Number(value);
  if (typeof source === "number") {
    if (minute && source > 10_000_000 && source < 100_000_000) source *= 60_000;
    else if (source < 100_000_000_000) source *= 1000;
  }
  if (typeof source !== "number" && typeof source !== "string") return null;
  const time = new Date(source).getTime();
  return Number.isFinite(time) ? time : null;
}

function dateText(value) {
  const time = timestamp(value);
  return time === null ? visibleText(value) : dates.format(time);
}

function connection(kind, label) {
  $("connection").dataset.state = kind;
  $("connection-text").textContent = label;
}

async function getJSON(path, params, controller, keepSource = false) {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== "" && value != null) search.set(key, value);
  }
  const suffix = search.size ? "?" + search : "";
  const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(12_000)]);
  const response = await fetch(path + suffix, { signal, cache: "no-store" });
  if (!response.ok) throw new Error("HTTP " + response.status);
  const source = await response.text();
  const data = JSON.parse(source, (_key, value, context) => {
    if (typeof value === "number" && !Number.isSafeInteger(value) && /^-?\d+$/.test(context?.source ?? "")) {
      return context.source;
    }
    return value;
  });
  if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("响应不是 JSON 对象");
  return keepSource ? { data, source } : data;
}

function setSelect(select, entries, fallback, selected) {
  const signature = JSON.stringify([entries, fallback]);
  if (signature !== select.dataset.options) {
    const options = fallback === null ? [] : [new Option(fallback, "")];
    for (const [id, label] of entries) options.push(new Option(label, id));
    select.replaceChildren(...options);
    select.dataset.options = signature;
  }
  if (select.value !== selected) select.value = selected;
}

function showSummary(summary) {
  for (const key of ["objects", "messages", "invalid", "duplicates"]) {
    const value = count(summary[key]);
    $("metric-" + key).textContent = value === null ? "—" : numbers.format(value);
  }
  $("last-ingest").textContent = summary.last_ingest_at == null
    ? "暂无入库记录" : "最近入库 " + dateText(summary.last_ingest_at);

  const runs = Array.isArray(summary.runs) ? summary.runs : [];
  const choices = runs.filter((run) => run?.id != null)
    .map((run) => [String(run.id), String(run.id)]);
  if (state.run && !choices.some(([id]) => id === state.run)) choices.unshift([state.run, state.run]);
  setSelect($("run"), choices, choices.length ? null : "暂无运行轮次", state.run);
  if (!state.run && choices.length) $("run").selectedIndex = 0;
  $("run").disabled = choices.length === 0;

  const types = (Array.isArray(summary.types) ? summary.types : [])
    .filter((type) => type && type.id != null);
  const byId = new Map(types.map((type) => [String(type.id), type]));
  const typeLabel = (type) => visibleText(type.type, String(type.id));
  const filterEntries = types.map((type) => {
    const parent = byId.get(String(type.parent_id));
    const label = parent && parent !== type ? typeLabel(parent) + " / " + typeLabel(type) : typeLabel(type);
    return [String(type.id), label];
  });
  if (state.type && !byId.has(state.type)) filterEntries.unshift([state.type, state.type]);
  setSelect($("type-filter"), filterEntries, "全部类型", state.type);
  showDistribution(types, typeLabel);
  showTrend(summary.trend);
}

function showDistribution(types, labelFor) {
  const observed = types.map((type) => ({
    label: labelFor(type),
    count: count(type.count) ?? 0,
  })).filter((type) => type.count > 0).sort((a, b) => b.count - a.count);
  const target = $("type-distribution");
  const empty = $("types-empty");
  $("type-count").textContent = observed.length ? numbers.format(observed.length) + " 种" : "";
  target.hidden = !observed.length;
  empty.hidden = Boolean(observed.length);
  empty.textContent = "暂无已入库对象类型";

  const shown = observed.slice(0, 7);
  if (observed.length > shown.length) {
    const rest = observed.slice(shown.length);
    shown.push({ label: "其他 " + rest.length + " 种", count: rest.reduce((sum, type) => sum + type.count, 0) });
  }
  const max = Math.max(1, ...shown.map((type) => type.count));
  target.replaceChildren(...shown.map((type) => {
    const row = node("li");
    const label = node("span", "", type.label);
    label.title = type.label;
    const bar = node("span", "type-bar");
    bar.setAttribute("aria-hidden", "true");
    const width = node("span");
    width.style.width = (100 * type.count / max) + "%";
    bar.append(width);
    row.append(label, bar, node("strong", "", numbers.format(type.count)));
    return row;
  }));
}

function showTrend(trend) {
  const points = (Array.isArray(trend) ? trend : []).filter((item) =>
    item && item.minute != null && count(item.count) !== null).map((item) => {
    const time = timestamp(item.minute, true);
    return { time, label: time === null ? String(item.minute) : clock.format(time), count: item.count };
  });
  if (points.every((point) => point.time !== null)) points.sort((a, b) => a.time - b.time);
  state.trend = points.slice(-60);
  const canvas = $("chart");
  const empty = $("trend-empty");
  canvas.hidden = state.trend.length === 0;
  empty.hidden = !canvas.hidden;
  empty.textContent = "暂无入库趋势数据";
  if (canvas.hidden) return;

  const head = state.trend[0];
  const tail = state.trend.at(-1);
  const peak = Math.max(...state.trend.map((point) => point.count));
  canvas.setAttribute("aria-label", "每分钟入库对象数，" + head.label + " 至 " + tail.label +
    "，峰值 " + numbers.format(peak) + "，最近一档 " + numbers.format(tail.count));
  drawTrend();
}

function drawTrend() {
  const points = state.trend;
  if (!points.length) return;
  const canvas = $("chart");
  const width = canvas.clientWidth;
  const height = canvas.clientHeight;
  if (!width || !height) return;
  const context = canvas.getContext("2d");
  const scale = Math.min(window.devicePixelRatio || 1, 2);
  canvas.width = Math.round(width * scale);
  canvas.height = Math.round(height * scale);
  context.scale(scale, scale);

  const top = 12;
  const bottom = height - 23;
  const ySpan = bottom - top;
  const peak = Math.max(1, ...points.map((point) => point.count));
  const rounding = peak > 5 ? Math.pow(10, Math.floor(Math.log10(peak))) / 2 : 1;
  const max = Math.max(2, Math.ceil(peak / rounding) * rounding);
  context.font = "11px system-ui";
  const left = Math.max(35, context.measureText(numbers.format(max)).width + 12);
  const right = width - 6;
  const plotWidth = Math.max(1, right - left);
  const ticks = Array.from(new Set([0, Math.round(max / 2), max]));
  context.textAlign = "right";
  context.textBaseline = "middle";
  for (const tick of ticks) {
    const y = bottom - tick / max * ySpan;
    context.strokeStyle = "#2b3a4d";
    context.beginPath();
    context.moveTo(left, y);
    context.lineTo(right, y);
    context.stroke();
    context.fillStyle = "#a6b6ca";
    context.fillText(numbers.format(tick), left - 8, y);
  }

  const firstTime = points[0].time;
  const lastTime = points.at(-1).time;
  const actualTimeline = points.every((point) => point.time !== null) && lastTime > firstTime;
  const slots = actualTimeline
    ? Math.max(points.length, (lastTime - firstTime) / 60_000 + 1) : points.length;
  const step = plotWidth / slots;
  const barWidth = Math.min(28, Math.max(2, step * 0.65));
  for (const [index, point] of points.entries()) {
    const slot = actualTimeline ? (point.time - firstTime) / 60_000 : index;
    const x = left + step * (slot + 0.5);
    const barHeight = point.count ? Math.max(1, ySpan * point.count / max) : 0;
    context.fillStyle = index === points.length - 1 ? "#87efd7" : "#58c4b0";
    context.fillRect(x - barWidth / 2, bottom - barHeight, barWidth, barHeight);
  }

  context.fillStyle = "#a6b6ca";
  context.textBaseline = "top";
  if (points.length === 1) {
    context.textAlign = "center";
    context.fillText(points[0].label, (left + right) / 2, bottom + 6, plotWidth);
  } else {
    context.textAlign = "left";
    context.fillText(points[0].label, left, bottom + 6, plotWidth / 2 - 4);
    context.textAlign = "right";
    context.fillText(points.at(-1).label, right, bottom + 6, plotWidth / 2 - 4);
  }
}

function browsingList() {
  const active = document.activeElement;
  return $("table-wrap").contains(active) || $("pagination").contains(active) || $("detail").open;
}

function resetSearch() {
  state.q = $("q").value.trim();
  state.type = $("type-filter").value;
  state.cursors = [""];
  state.nextCursor = null;
  state.scanLimited = false;
  state.rowsSignature = "";
}

async function refreshSummary(requestedRun = state.run, { reset = false, silent = false } = {}) {
  state.summaryRequest?.abort();
  const controller = new AbortController();
  state.summaryRequest = controller;
  if (!silent) connection("loading", "读取数据");
  if (reset) {
    state.changingRun = true;
    $("refresh").disabled = true;
    state.listRequest?.abort();
    showListStatus("正在加载观测对象");
    $("table-wrap").hidden = true;
    $("pagination").hidden = true;
  }
  try {
    const info = await getJSON("/api/summary", { run: requestedRun }, controller);
    if (controller.signal.aborted || state.summaryRequest !== controller) return;
    const newRun = info.run == null ? "" : String(info.run);
    const changedRun = state.run !== newRun;
    if (changedRun || reset) {
      $("type-filter").value = "";
      resetSearch();
    }
    state.run = newRun;
    state.ready = true;
    state.changingRun = false;
    $("refresh").disabled = false;
    showSummary(info);
    $("summary-error").hidden = true;
    connection("online", "已连接");
    if (!silent || changedRun || (state.cursors.length === 1 && !browsingList() && !state.listRequest)) {
      await loadList({ keepRows: silent && !changedRun });
    }
  } catch {
    if (controller.signal.aborted || state.summaryRequest !== controller) return;
    connection("error", "连接异常");
    $("summary-error").textContent = state.ready ? "概览刷新失败，当前统计为上一次读取结果。" : "无法读取观测数据，请确认服务已启动后刷新。";
    $("summary-error").hidden = false;
    if (reset && state.ready) {
      $("run").value = state.run;
      const oldLength = $("object-rows").children.length;
      $("table-wrap").hidden = !oldLength;
      updatePagination(oldLength, state.nextCursor);
      showListStatus("轮次切换失败，当前显示原轮次。", true);
    } else if (!state.ready) {
      showListStatus("暂时无法加载观测对象。", true);
    }
  } finally {
    if (state.summaryRequest === controller) {
      state.summaryRequest = null;
      state.changingRun = false;
      $("refresh").disabled = false;
    }
  }
}

function objectRow(item) {
  const row = node("tr");
  const nameCell = node("td");
  const id = visibleText(item.id);
  const name = visibleText(item.name, id);
  const button = node("button", "object-link", name);
  button.type = "button";
  button.title = name;
  button.addEventListener("click", () => openDetail(item));
  const idLine = node("span", "object-id", id);
  idLine.title = id;
  nameCell.append(button, idLine);

  const typeCell = node("td");
  const type = node("span", "", visibleText(item.type, "未分类"));
  type.title = type.textContent;
  typeCell.append(type);

  const updated = node("td");
  const time = node("time", "", dateText(item.updated_at));
  const value = timestamp(item.updated_at);
  if (value !== null) time.dateTime = new Date(value).toISOString();
  updated.append(time);
  row.append(nameCell, typeCell, updated);
  return row;
}

function showListStatus(message, error = false) {
  const status = $("list-status");
  status.textContent = message;
  status.classList.toggle("error", error);
  status.hidden = !message;
}

function updatePagination(length, nextCursor) {
  const page = state.cursors.length;
  $("page-status").textContent = "第 " + page + " 页 · " + length + " 条";
  $("pagination").hidden = !length && page === 1 && !nextCursor;
  $("page-prev").disabled = page <= 1;
  $("page-next").disabled = !nextCursor;
  $("page-next").textContent = state.scanLimited ? "继续搜索" : "下一页";
}

async function loadList({ cursors = state.cursors, keepRows = false } = {}) {
  if (!state.ready || state.changingRun) return;
  state.listRequest?.abort();
  const controller = new AbortController();
  state.listRequest = controller;
  if (!keepRows) {
    showListStatus("正在加载观测对象");
    $("page-prev").disabled = true;
    $("page-next").disabled = true;
  }
  try {
    const result = await getJSON("/api/objects", {
      run: state.run,
      q: state.q,
      type: state.type,
      limit: 25,
      cursor: cursors.at(-1),
    }, controller);
    if (controller.signal.aborted || state.listRequest !== controller || (keepRows && browsingList())) return;
    if (!Array.isArray(result.items)) throw new Error("响应缺少对象列表");
    const items = result.items.filter((item) => item?.id != null);
    const next = typeof result.next_cursor === "string" && result.next_cursor !== cursors.at(-1)
      ? result.next_cursor : null;
    state.cursors = cursors;
    state.nextCursor = next;
    state.scanLimited = Boolean(next) && result.scan_limited === true;
    const signature = JSON.stringify(items.map((item) => [item.id, item.name, item.type, item.updated_at]));
    if (signature !== state.rowsSignature) {
      $("object-rows").replaceChildren(...items.map(objectRow));
      state.rowsSignature = signature;
    }
    $("table-wrap").hidden = items.length === 0;
    if (items.length) {
      showListStatus("");
    } else if (state.scanLimited) {
      showListStatus("本段无匹配，仍可继续搜索。");
    } else if (state.q && state.cursors.length > 1) {
      showListStatus("本段无匹配，已检索到末尾。可返回上一页。");
    } else {
      showListStatus(state.q || state.type ? "没有符合筛选条件的对象。" : "此运行轮次暂无观测对象。");
    }
    updatePagination(items.length, next);
  } catch {
    if (controller.signal.aborted || state.listRequest !== controller) return;
    showListStatus("对象列表加载失败，请刷新重试。", true);
    if (!$("pagination").hidden) {
      const visibleRows = $("table-wrap").hidden ? 0 : $("object-rows").children.length;
      updatePagination(visibleRows, state.nextCursor);
    }
  } finally {
    if (state.listRequest === controller) state.listRequest = null;
  }
}

async function movePage(cursors, source) {
  const hadFocus = document.activeElement === source;
  await loadList({ cursors });
  const active = document.activeElement;
  if (!hadFocus || $("pagination").hidden || (active !== source && active !== document.body)) return;
  const other = source === $("page-next") ? $("page-prev") : $("page-next");
  const target = source.disabled ? other : source;
  if (!target.disabled) target.focus({ preventScroll: true });
}

function jsonDetails(label, value, size, source) {
  const details = node("details", "field");
  const summary = node("summary", "", label);
  if (size) summary.append(node("span", "collection-size", size));
  details.append(summary);
  details.addEventListener("toggle", () => {
    if (details.open && !details.querySelector("pre")) {
      const output = node("pre", "json-view", source ?? JSON.stringify(value, null, 2));
      output.tabIndex = 0;
      details.append(output);
    }
  });
  return details;
}

function collectionSize(value) {
  return Array.isArray(value) ? "数组 · " + value.length + " 项"
    : "对象 · " + Object.keys(value).length + " 个字段";
}

function showDetail(item, source) {
  $("detail-title").textContent = visibleText(item.name, visibleText(item.id));
  const metadata = node("dl", "metadata");
  const record = item.data;
  const labels = [
    ["对象标识", visibleText(item.id)],
    ["类型", visibleText(item.type, "未分类")],
    ["观测时间", dateText(item.updated_at)],
    ["类型编号", visibleText(item.type_id)],
    ["分类树版本", visibleText(item.tree_revision)],
    ["数据批次", visibleText(item.batch_id)],
    ["观测序号", visibleText(record?.sequence)],
  ];
  for (const [label, value] of labels) {
    const field = node("div");
    field.append(node("dt", "", label), node("dd", "", value));
    metadata.append(field);
  }

  const content = $("detail-content");
  content.replaceChildren(metadata);
  if (record?.position && typeof record.position === "object") {
    content.append(jsonDetails("空间坐标", record.position, visibleText(record.position.frame_id, "")));
  }
  content.append(node("h3", "details-heading", "观测属性"));
  const attributes = record?.attributes ?? record;
  if (attributes && typeof attributes === "object") {
    const keys = Object.keys(attributes);
    if (!keys.length) content.append(node("p", "detail-note", "暂无观测属性。"));
    for (const key of keys.slice(0, 100)) {
      const value = attributes[key];
      if (value && typeof value === "object") {
        content.append(jsonDetails(key, value, collectionSize(value)));
      } else {
        const field = node("dl", "field field-line");
        const formatted = typeof value === "string"
          ? (value.length ? value : "\"\"") : JSON.stringify(value);
        field.append(node("dt", "field-key", key), node("dd", "", formatted));
        content.append(field);
      }
    }
    if (keys.length > 100) content.append(node("p", "detail-note", "预览前 100 个字段。完整内容见原始 JSON。"));
  } else {
    content.append(node("p", "detail-note", attributes == null ? "暂无观测属性。" : String(attributes)));
  }

  const raw = jsonDetails("原始 JSON", item, null, source);
  raw.classList.add("raw-json");
  content.append(raw);
}

async function openDetail(item) {
  state.detailRequest?.abort();
  const controller = new AbortController();
  state.detailRequest = controller;
  $("detail-title").textContent = visibleText(item.name, visibleText(item.id));
  const loading = node("p", "", "正在读取对象详情");
  loading.setAttribute("role", "status");
  $("detail-content").replaceChildren(loading);
  if (!$("detail").open) $("detail").showModal();
  try {
    const detail = await getJSON("/api/object", { run: state.run, id: String(item.id) }, controller, true);
    if (!controller.signal.aborted && state.detailRequest === controller && $("detail").open) showDetail(detail.data, detail.source);
  } catch {
    if (controller.signal.aborted || state.detailRequest !== controller || !$("detail").open) return;
    const retry = node("button", "button", "重试");
    retry.type = "button";
    retry.addEventListener("click", () => openDetail(item));
    $("detail-content").replaceChildren(node("p", "notice error", "对象详情加载失败。"), retry);
  }
}

$("refresh").addEventListener("click", () => refreshSummary());
$("run").addEventListener("change", (event) => refreshSummary(event.target.value, { reset: true }));
$("filters").addEventListener("submit", (event) => {
  event.preventDefault();
  if (state.changingRun) return;
  resetSearch();
  $("table-wrap").hidden = true;
  $("pagination").hidden = true;
  loadList();
});
$("type-filter").addEventListener("change", () => $("filters").requestSubmit());
$("page-prev").addEventListener("click", () => {
  if (state.cursors.length > 1) movePage(state.cursors.slice(0, -1), $("page-prev"));
});
$("page-next").addEventListener("click", () => {
  if (state.nextCursor) movePage([...state.cursors, state.nextCursor], $("page-next"));
});
$("detail").addEventListener("close", () => {
  state.detailRequest?.abort();
  state.detailRequest = null;
});

new ResizeObserver(drawTrend).observe($("chart").parentElement);
refreshSummary();
window.setInterval(() => {
  if (!document.hidden && !state.summaryRequest && !state.listRequest) refreshSummary(state.run, { silent: true });
}, 12_000);
