const orderRows = [
  ["2025-05-01", "SP", 8, 19250], ["2025-05-01", "RJ", 5, 9400], ["2025-05-01", "MG", 3, 6150],
  ["2025-05-02", "SP", 10, 21700], ["2025-05-02", "RJ", 4, 8400], ["2025-05-02", "MG", 5, 10750],
  ["2025-05-03", "SP", 7, 16650], ["2025-05-03", "RJ", 5, 12300], ["2025-05-03", "MG", 4, 8070],
  ["2025-05-04", "SP", 12, 27400], ["2025-05-04", "RJ", 8, 16100], ["2025-05-04", "MG", 3, 6600],
  ["2025-05-05", "SP", 10, 21900], ["2025-05-05", "RJ", 5, 13550], ["2025-05-05", "MG", 6, 12400],
];
const rideRows = [
  ["2025-05-01", "北区", 118, 89], ["2025-05-01", "南区", 95, 60],
  ["2025-05-02", "北区", 90, 54], ["2025-05-02", "南区", 103, 75],
  ["2025-05-03", "北区", 141, 103], ["2025-05-03", "南区", 122, 78],
  ["2025-05-04", "北区", 102, 81], ["2025-05-04", "南区", 82, 59],
  ["2025-05-05", "北区", 121, 92], ["2025-05-05", "南区", 145, 99],
];

export const datasets = {
  orders: {
    label: "电商订单", regionLabel: "州", source: "synthetic-orders-v1",
    defaultMetric: "delivered_orders", secondaryMetric: "merchandise",
    prompts: ["按天看已送达订单数", "只看 SP 州", "取消分组，给总计", "换成商品金额"],
    initialQuestion: "按天看已送达订单数",
    regions: ["SP", "RJ", "MG"],
    metrics: {
      delivered_orders: { label: "已送达订单数", unit: "单", expression: "SUM(volume)", precision: 0 },
      merchandise: { label: "已送达商品金额", unit: "BRL", expression: "SUM(secondary) / 100.0", precision: 2 },
    },
  },
  rides: {
    label: "共享单车", regionLabel: "地区", source: "synthetic-rides-v1",
    defaultMetric: "rides", secondaryMetric: "registered",
    prompts: ["按天看总租借量", "只看北区", "取消分组，给总计", "换成注册用户租借量"],
    initialQuestion: "按天看总租借量",
    regions: ["北区", "南区"],
    metrics: {
      rides: { label: "总租借量", unit: "次", expression: "SUM(volume)", precision: 0 },
      registered: { label: "注册用户租借量", unit: "次", expression: "SUM(secondary)", precision: 0 },
    },
  },
};

export function createDatabase(SQL) {
  const db = new SQL.Database();
  db.run("CREATE TABLE sample_rows (dataset TEXT, day TEXT, region TEXT, volume INTEGER, secondary INTEGER)");
  const insert = db.prepare("INSERT INTO sample_rows VALUES (?, ?, ?, ?, ?)");
  try {
    for (const [key, rows] of [["orders", orderRows], ["rides", rideRows]]) {
      for (const row of rows) insert.run([key, ...row]);
    }
  } finally {
    insert.free();
  }
  db.run("PRAGMA query_only = ON");
  return db;
}

export function initialState(dataset) {
  return {
    dataset, metric: datasets[dataset].defaultMetric, region: null, group: "total",
    start: "2025-05-01", end: "2025-05-05",
  };
}

export function updateState(state, raw) {
  const dataset = datasets[state.dataset];
  const question = raw.normalize("NFKC").toUpperCase().replace(/[\s，,。!?！？]/g, "");
  if (question === "取消分组给总计" || question === "取消分组" || question === "给总计") {
    return { ...state, group: "total" };
  }
  if (question === "取消地区筛选" || question === "查看全部地区" || question === "看全部地区") {
    return { ...state, region: null };
  }
  for (const region of dataset.regions) {
    if (question === "只看" + region || question === "只看" + region + "州") {
      return { ...state, region };
    }
  }
  if (question === "按地区分组" || question === "按州分组") return { ...state, group: "region" };
  if (question === "按天分组" || question === "按天") return { ...state, group: "day" };
  if (question === "按天看" + dataset.metrics[dataset.defaultMetric].label) {
    return { ...state, group: "day", metric: dataset.defaultMetric };
  }
  if (
    question === "换成" + dataset.metrics[dataset.secondaryMetric].label
    || (state.dataset === "orders" && question === "换成商品金额")
  ) {
    return { ...state, metric: dataset.secondaryMetric };
  }
  if (question === "换成" + dataset.metrics[dataset.defaultMetric].label) {
    return { ...state, metric: dataset.defaultMetric };
  }
  const range = question.match(/^只看(2025-05-0[1-5])至(2025-05-0[1-5])$/);
  if (range && range[1] <= range[2]) return { ...state, start: range[1], end: range[2] };
  return null;
}

export function queryData(db, state) {
  const dataset = datasets[state.dataset];
  const metric = dataset.metrics[state.metric];
  const dimensions = { day: ["day", "日期"], region: ["region", dataset.regionLabel], total: [null, "范围"] };
  const [column, dimensionLabel] = dimensions[state.group];
  const where = ["dataset = ?", "day BETWEEN ? AND ?"];
  const params = [state.dataset, state.start, state.end];
  if (state.region) {
    where.push("region = ?");
    params.push(state.region);
  }
  const sql = [
    "SELECT " + (column || "'合计'") + " AS dimension,",
    "       " + metric.expression + " AS value",
    "FROM sample_rows",
    "WHERE " + where.join("\n  AND "),
    ...(column ? ["GROUP BY " + column, "ORDER BY " + column] : []),
  ].join("\n");
  const statement = db.prepare(sql);
  const rows = [];
  try {
    statement.bind(params);
    while (statement.step()) rows.push(statement.get());
  } finally {
    statement.free();
  }
  const total = rows.reduce((sum, row) => sum + (row[1] ?? 0), 0);
  return { sql, params, rows, total, metric, dimensionLabel };
}
