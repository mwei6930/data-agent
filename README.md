# QueryTrail · 问数溯源

用自然语言分析业务数据。用户可以在同一对话里调整指标、日期、筛选或分组，查看实际执行的 SQL 和数据来源，再把结果导出给报表使用。项目覆盖电商交易、小时出行记录和静态航空设施名录。

[在线试用](https://mwei6930.github.io/data-agent/querytrail/) · [运行项目](#本机快速运行) · [三数据集实测与复现](docs/cross-domain.md) · [评测与性能口径](docs/evaluation.md)

访客试用页使用电商订单和共享单车合成样例，通过定向问句体验条件继承、只读 SQL 与 CSV 导出。完整模型和业务数据流程见下方复现说明。

## 实际问数演示

在本机 Streamlit 开发版连接 `deepseek-flash`，用公开 Olist 数据模拟运营同学查询 **2018 年 5 月 1–5 日的已送达订单与商品金额**。下面是同一会话的实际反馈。

![追问只看 SP 州后，右侧分析条件保留原时间范围和按日分组，回答返回 566 单](docs/demo/walkthrough/02-filter.png)

| 轮次 | 用户提问 | 系统反馈 |
| --- | --- | --- |
| 1 | 2018-05-01 至 2018-05-05，按购买日逐日统计已送达去重订单数，州不限。 | 逐日返回 252、287、300、262、192 单，合计 **1,293 单**。[首轮截图](docs/demo/walkthrough/01-daily.png) |
| 2 | 只看 SP 州，日期范围和按日分组保持不变。 | 增加州筛选，保留原日期和分组。SP 州合计 **566 单**。 |
| 3 | 保留日期和 SP 州，取消按日分组，给出已送达去重订单总数。 | 查询仍按日分组。答复明确说明取消失败，并说明 566 单来自逐日相加。[反馈截图](docs/demo/walkthrough/03-grouping-feedback.png) |
| 4 | 日期和州照旧，改查已送达商品金额合计，不含运费。 | 切换到商品金额，日期和州保持不变，结果仍按日展示。 |
| 5 | 取消分组，只给区间合计。 | 保留商品金额、日期和州，执行不分组查询，返回 **74,915.86 BRL**。 |

用 Olist 原始订单、客户和订单明细 CSV 独立复算，核对日期、州、分组、指标和结果行。第 3 轮的数字正确，执行条件核对因分组仍在而失败。第 5 轮的界面、SQL 结果和浏览器下载的 CSV 均为 **74,915.86 BRL**。

![取消分组后查询结果显示 74,915.86 BRL，导出菜单可下载查询结果 CSV](docs/demo/walkthrough/07-export.png)

<details>
<summary>查看第 5 轮实际 SQL 和数据血缘</summary>

```sql
SELECT CAST(coalesce(sum(price),0) AS DECIMAL(18,2)) AS merchandise_amount
FROM fact_order_items
WHERE order_status='delivered'
  AND order_date >= DATE '2018-05-01'
  AND order_date <= DATE '2018-05-05'
  AND customer_state='SP'
```

![查询证据页展示源 CSV、规范表、事实表、发布快照与查询结果之间的关联](docs/demo/walkthrough/05-lineage.png)

</details>

## 三套公开数据的多轮复测

每套数据都走相同的三步，先按维度汇总，追问取消分组，再保留业务范围切换指标。使用同一份公开代码和 `deepseek-flash`。先从源 CSV 独立算出参考结果，再检查真实查询的指标、筛选、分组、结果行与引用。

| 数据集 | 数据结构 | 三轮示例 | 取数核对 |
| --- | --- | --- | ---: |
| Olist 电商 | 四张关联表，按订单与订单明细聚合 | 按日去重 → 23 单 → 商品金额 4,426.09 BRL | **3/3** |
| UCI Bike Sharing | 单张小时观测表 | 逐日租借量 → 合计 44,141 次 → 注册用户 35,349 次 | **3/3** |
| OurAirports 澳新子集 | 四张静态关联表 | 澳大利亚分行政区 → 2,795 处设施 → 2,104 条起降面记录 | **3/3** |

这轮 **9/9** 表示指定场景里的数据结果与执行条件通过。后两套通过通用语义配置声明粒度、指标和关联。完整题目、分数口径、引用展示问题和复现命令见[跨数据集报告](docs/cross-domain.md)。

<details>
<summary>查看共享单车与航空设施问答截图</summary>

![保留日期范围并切换到注册用户租借量](docs/demo/05-bike.png)

![保留澳大利亚筛选并切换到起降面记录数](docs/demo/06-aviation.png)

</details>

## 本机快速运行

需要 Python 3.11 与 [uv](https://docs.astral.sh/uv/)。第一组命令使用自带的合成样例，无需密钥或下载业务数据。

```sh
uv sync
uv run data-agent demo
uv run data-agent metric --name order_count --dataset demo_olist
uv run streamlit run app.py
```

如需真实问答，将 `.env.example` 复制为 `.env`，配置自己的 `DATA_AGENT_API_KEY`，按需选择模型。从本机新建样例会话可运行以下命令。

```sh
uv run data-agent chat-new --dataset demo_olist
uv run data-agent ask "2018 年 1 月的去重已送达订单数" --dataset demo_olist --conversation <会话ID>
```

`data-agent fetch-data` 可从源站获取 Olist。生产模式可选用 PostgreSQL 做控制库，样例默认使用本地模式。本仓库包含核心应用、领域示例与少量验证测试。数据文件、数据库和运行配置在本机生成。

## 源码导航

| 功能 | 入口 |
| --- | --- |
| Streamlit 界面、看板与交付 | [app.py](app.py) · [dashboard.py](src/data_agent/dashboard.py) |
| LangGraph、会话状态与证据绑定 | [agent.py](src/data_agent/agent.py) · [conversation.py](src/data_agent/conversation.py) |
| 指标、权限与查询 | [semantic.py](src/data_agent/semantic.py) · [query.py](src/data_agent/query.py) |
| 数据与快照 | [ingestion.py](src/data_agent/ingestion.py) · [pipeline.py](src/data_agent/pipeline.py) |
| 调查与后台任务 | [investigations.py](src/data_agent/investigations.py) · [task_worker.py](src/data_agent/task_worker.py) |

`uv run pytest` 可运行仓库内的样例验证。原始业务数据请从 [Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) 与 [UCI Bike Sharing](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset) 获取。
