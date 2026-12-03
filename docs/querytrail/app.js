import { createDatabase, datasets, initialState, queryData, updateState } from "./query.mjs";

const element = id => document.getElementById(id);
const write = (id, text) => { element(id).textContent = text; };
const valueText = (value, metric) => value == null
  ? "无数据"
  : new Intl.NumberFormat("zh-CN", {
    minimumFractionDigits: metric.precision, maximumFractionDigits: metric.precision,
  }).format(value);
const append = (parent, tag, text) => {
  const child = document.createElement(tag);
  child.textContent = text;
  parent.append(child);
  return child;
};

let db;
let state = initialState("orders");
let result;
let turns = 0;

function renderConditions() {
  const dataset = datasets[state.dataset];
  const terms = [
    ["指标", result.metric.label],
    ["日期", state.start + " 至 " + state.end],
    [dataset.regionLabel, state.region ?? "全部"],
    ["分组", { day: "按天", region: "按地区", total: "不分组" }[state.group]],
    ["快照", dataset.source],
  ];
  element("conditions").replaceChildren();
  for (const [name, value] of terms) {
    append(element("conditions"), "dt", name);
    append(element("conditions"), "dd", value);
  }
}

function renderResults() {
  write("result-scope", datasets[state.dataset].label + " · " + (state.region ?? "全部地区"));
  write("metric-name", result.metric.label + " · " + result.metric.unit);
  write("total", valueText(result.total, result.metric));
  write("row-count", String(result.rows.length));
  write("group-label", result.dimensionLabel);
  write("value-label", result.metric.label + "（" + result.metric.unit + "）");
  write("sql", result.sql + ";");
  write("params", "绑定参数 " + JSON.stringify(result.params));
  const table = element("rows");
  const chart = element("chart");
  table.replaceChildren();
  chart.replaceChildren();
  const maximum = Math.max(1, ...result.rows.map(([, value]) => value ?? 0));
  for (const [label, value] of result.rows) {
    const row = append(table, "tr", "");
    append(row, "td", label);
    append(row, "td", valueText(value, result.metric));
    const barRow = append(chart, "div", "");
    barRow.className = "bar-row";
    append(barRow, "span", label);
    const track = append(barRow, "span", "");
    track.className = "track";
    track.setAttribute("aria-hidden", "true");
    append(track, "i", "").style.width = (Math.max(0, (value ?? 0) / maximum) * 100) + "%";
    append(barRow, "strong", valueText(value, result.metric));
  }
  element("export").disabled = !result.rows.length;
}

function ask(question) {
  if (!db || !question.trim()) return;
  const nextState = updateState(state, question);
  if (!nextState) {
    write("notice", "这句话超出样例指令范围，分析条件保持不变。可选择上方示例，或输入「取消地区筛选」「按地区分组」。");
    return;
  }
  const start = performance.now();
  const nextResult = queryData(db, nextState);
  state = nextState;
  result = nextResult;
  turns += 1;
  write("turn-count", turns + " 轮");
  const log = element("turns");
  const item = append(log, "li", "");
  item.className = "turn";
  append(item, "span", "问题");
  const message = append(item, "div", "");
  append(message, "p", question.trim());
  append(message, "p", "返回 " + result.rows.length + " 行，合计 " + valueText(result.total, result.metric) + " " + result.metric.unit + "。");
  log.scrollTop = log.scrollHeight;
  write("notice", "已应用本轮条件。可以继续追问。");
  write("engine-status", "浏览器 SQLite · 只读 · " + Math.round(performance.now() - start) + " ms");
  renderConditions();
  renderResults();
}

function showPrompts() {
  const dataset = datasets[state.dataset];
  element("prompts").replaceChildren();
  for (const question of dataset.prompts) {
    const button = append(element("prompts"), "button", question);
    button.type = "button";
    button.addEventListener("click", () => ask(question));
  }
  element("question").placeholder = "例如：" + dataset.prompts[1];
}

function reset(dataset) {
  state = initialState(dataset);
  turns = 0;
  element("turns").replaceChildren();
  element("question").value = "";
  showPrompts();
  if (db) ask(datasets[dataset].initialQuestion);
}

element("reset").addEventListener("click", () => reset(state.dataset));
element("dataset").addEventListener("change", event => reset(event.target.value));
element("ask").addEventListener("submit", event => {
  event.preventDefault();
  ask(element("question").value);
  element("question").value = "";
});

function showChart(chart) {
  element("table-view").hidden = chart;
  element("chart").hidden = !chart;
  for (const [id, on] of [["table-tab", !chart], ["chart-tab", chart]]) {
    element(id).classList.toggle("selected", on);
    element(id).setAttribute("aria-pressed", String(on));
  }
}

element("table-tab").addEventListener("click", () => showChart(false));
element("chart-tab").addEventListener("click", () => showChart(true));
element("export").addEventListener("click", () => {
  if (!result?.rows.length) return;
  const csv = [
    [result.dimensionLabel, result.metric.label + "（" + result.metric.unit + "）"],
    ...result.rows,
  ].map(row => row.map(value => '"' + String(value ?? "").replaceAll('"', '""') + '"').join(",")).join("\r\n");
  const url = URL.createObjectURL(new Blob(["\ufeff" + csv], { type: "text/csv;charset=utf-8" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = "querytrail-" + state.dataset + "-" + turns + ".csv";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
});

try {
  const wasm = new URL("./vendor/sql-wasm.wasm", import.meta.url);
  db = createDatabase(await window.initSqlJs({ locateFile: () => wasm.href }));
  reset(element("dataset").value);
} catch {
  write("notice", "查询引擎加载失败，请刷新页面。项目源码仍可从页顶打开。");
  write("engine-status", "查询引擎未就绪");
}
