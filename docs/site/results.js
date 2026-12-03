"use strict";
window.projectResults = {
  "dev1_olist_drop_day_a": {
    "title": "取消按日拆分",
    "context": "日期和地区保持不变，只取消按购买日分组。",
    "turns": [
      {
        "question": "BA 州 2018-04-03 到 04-05 的已送达订单，按购买日逐天看去重结果。",
        "summary": "按天返回 8、7、8 单。",
        "rows": [
          {
            "order_count": 8,
            "order_date": "2018-04-03"
          },
          {
            "order_count": 7,
            "order_date": "2018-04-04"
          },
          {
            "order_count": 8,
            "order_date": "2018-04-05"
          }
        ],
        "state": {
          "时间": "2018-04-03 至 2018-04-05",
          "州": "BA",
          "品类": "全部",
          "指标": "order_count",
          "分组": "按购买日",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_f821bf4bd2134f5c8787"
        },
        "sql": "SELECT order_date,count(DISTINCT order_id) AS order_count FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-04-03' AND order_date <= DATE '2018-04-05' AND customer_state='BA' GROUP BY order_date ORDER BY order_date",
        "reused": false
      },
      {
        "question": "州和时间都留着，把日维度删掉，我只看这段时间的去重单量。",
        "summary": "按整个区间去重，得到 23 单。",
        "rows": [
          {
            "order_count": 23
          }
        ],
        "state": {
          "时间": "2018-04-03 至 2018-04-05",
          "州": "BA",
          "品类": "全部",
          "指标": "order_count",
          "分组": "无",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_d9cce4bdaeb740efb878"
        },
        "sql": "SELECT count(DISTINCT order_id) AS order_count FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-04-03' AND order_date <= DATE '2018-04-05' AND customer_state='BA'",
        "reused": false
      }
    ]
  },
  "dev1_olist_switch_kpi_a": {
    "title": "切换指标",
    "context": "在原日期、州和品类的范围内切换计算口径。",
    "turns": [
      {
        "question": "给我 2018-06-11 至 06-16、SC 州、beleza_saude 类已送达订单的商品金额合计，运费不计入。",
        "summary": "商品金额 603.39 BRL，运费不计入。",
        "rows": [
          {
            "merchandise_amount": "603.39"
          }
        ],
        "state": {
          "时间": "2018-06-11 至 2018-06-16",
          "州": "SC",
          "品类": "beleza_saude",
          "指标": "merchandise_amount",
          "分组": "无",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_4640b2665e434799957e"
        },
        "sql": "SELECT CAST(coalesce(sum(price),0) AS DECIMAL(18,2)) AS merchandise_amount FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-06-11' AND order_date <= DATE '2018-06-16' AND customer_state='SC' AND product_category_name='beleza_saude'",
        "reused": false
      },
      {
        "question": "时间、州和品类都照刚才，把指标换成已送达去重订单数。",
        "summary": "切换为去重订单数，得到 5 单。",
        "rows": [
          {
            "order_count": 5
          }
        ],
        "state": {
          "时间": "2018-06-11 至 2018-06-16",
          "州": "SC",
          "品类": "beleza_saude",
          "指标": "order_count",
          "分组": "无",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_77207d182b6a469f9be3"
        },
        "sql": "SELECT count(DISTINCT order_id) AS order_count FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-06-11' AND order_date <= DATE '2018-06-16' AND customer_state='SC' AND product_category_name='beleza_saude'",
        "reused": false
      }
    ]
  },
  "dev1_olist_cite_daily_a": {
    "title": "解释历史数字",
    "context": "沿用已有日明细，查看计算理由与原始查询。",
    "turns": [
      {
        "question": "PA 州 2018-08-01 到 08-04，按购买日列出已送达订单去重数。",
        "summary": "按天返回 11、2、6 单。",
        "rows": [
          {
            "order_count": 11,
            "order_date": "2018-08-01"
          },
          {
            "order_count": 2,
            "order_date": "2018-08-02"
          },
          {
            "order_count": 6,
            "order_date": "2018-08-03"
          }
        ],
        "state": {
          "时间": "2018-08-01 至 2018-08-04",
          "州": "PA",
          "品类": "全部",
          "指标": "order_count",
          "分组": "按购买日",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_e52e3f4bcffa4dfe9259"
        },
        "sql": "SELECT order_date,count(DISTINCT order_id) AS order_count FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-08-01' AND order_date <= DATE '2018-08-04' AND customer_state='PA' GROUP BY order_date ORDER BY order_date",
        "reused": false
      },
      {
        "question": "别另查。用刚才的日结果给区间合计和出处，解释为什么这样汇总成立。",
        "summary": "同一范围内，每笔订单只有一个购买日期，因此可将完整日结果相加，得 19 单。",
        "rows": [],
        "state": {
          "时间": "2018-08-01 至 2018-08-04",
          "州": "PA",
          "品类": "全部",
          "指标": "order_count",
          "分组": "按购买日",
          "指标版本": "olist_delivered_v1",
          "快照": "snap_25688dc0a84446199e00",
          "查询": "query_e52e3f4bcffa4dfe9259"
        },
        "sql": "SELECT order_date,count(DISTINCT order_id) AS order_count FROM fact_order_items WHERE order_status='delivered' AND order_date >= DATE '2018-08-01' AND order_date <= DATE '2018-08-04' AND customer_state='PA' GROUP BY order_date ORDER BY order_date",
        "reused": true
      }
    ]
  }
};
