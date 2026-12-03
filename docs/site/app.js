"use strict";
function element(tag, value, className) {
  const node = document.createElement(tag);
  if (value !== undefined) node.textContent = value;
  if (className) node.className = className;
  return node;
}
function selection(root, options, render) {
  const buttons = options.map(([key, label]) => {
    const button = element("button", label);
    button.type = "button";
    button.setAttribute("aria-pressed", "false");
    button.addEventListener("click", () => activate(key));
    root.append(button);
    return [key, button];
  });
  function activate(key) {
    for (const [item, button] of buttons) button.setAttribute("aria-pressed", item === key);
    render(key);
  }
  activate(buttons[0][0]);
}
function table(headers, rows) {
  const node = element("table");
  const row = node.createTHead().insertRow();
  for (const label of headers) {
    const th = element("th", label);
    th.scope = "col";
    row.append(th);
  }
  const body = node.createTBody();
  for (const values of rows) {
    const tr = body.insertRow();
    for (const value of values) tr.insertCell().textContent = value;
  }
  return node;
}
function chart(root, name, note, rows, max, format) {
  const title = element("h3", name);
  const bars = element("div", undefined, "bars");
  for (const [label, value] of rows) {
    const bar = element("div", undefined, "bar");
    const track = element("div", undefined, "track");
    track.setAttribute("aria-hidden", "true");
    const fill = element("span");
    fill.style.width = (value / max * 100) + "%";
    track.append(fill);
    bar.append(element("span", label), track, element("b", format(value)));
    bars.append(bar);
  }
  root.replaceChildren(title, bars, element("p", note, "dim"));
}

const scenarios = window.projectResults;
const cases = document.querySelector("#examples");
const dialogue = document.querySelector("#dialogue");
const evidence = document.querySelector("#evidence");
const status = document.querySelector("#status");

selection(cases, Object.entries(scenarios).map(([key, item]) => [key, item.title]), key => {
  const scenario = scenarios[key];
  dialogue.replaceChildren(element("h3", scenario.title), element("p", scenario.context, "dim"));
  const turns = element("div", undefined, "choices");
  turns.setAttribute("role", "group");
  turns.setAttribute("aria-label", "问答轮次");
  const content = element("div");
  dialogue.append(turns, content);
  selection(turns, scenario.turns.map((_, i) => [i, i === 0 ? "初始问题" : "继续追问"]), i => {
    const turn = scenario.turns[i];
    const rows = turn.rows;
    const prompt = element("div", turn.question, "step");
    const response = element("div", turn.summary, "output");
    content.replaceChildren(prompt, response);
    if (rows.length > 1 && rows.every(row => "order_date" in row)) {
      const daily = element("figure");
      chart(daily, "按购买日去重", "单位为订单数。", rows.map(row => [row.order_date, row.order_count]),
        Math.max(...rows.map(row => row.order_count)), String);
      content.append(daily);
    }
    const state = element("dl");
    for (const [label, value] of Object.entries(turn.state)) {
      state.append(element("dt", label), element("dd", value));
    }
    evidence.replaceChildren(element("h3", i ? "追问后的执行证据" : "初始执行证据"), state);
    const sql = element("details");
    sql.append(element("summary", turn.reused ? "查看上轮查询 SQL" : "查看实际执行的 SQL"), element("pre", turn.sql));
    evidence.append(sql);
    status.textContent = turn.reused ? "沿用上轮证据，本轮未发起新查询。" : "该轮的结果已与独立参考值核对。";
  });
});
