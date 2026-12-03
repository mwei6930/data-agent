# QueryTrail · 问数溯源

用自然语言分析业务数据。用户可以在同一对话里调整指标、日期、筛选或分组，查看实际执行的 SQL 和数据来源，再把结果导出给报表使用。项目覆盖电商交易、小时出行记录和静态航空设施名录。

[在线试用](https://mwei6930.github.io/data-agent/querytrail/) · [运行项目](#本机快速运行) · [三数据集实测与复现](docs/cross-domain.md) · [评测与性能口径](docs/evaluation.md)

访客试用页使用电商订单和共享单车合成样例，通过定向问句体验条件继承、只读 SQL 与 CSV 导出。完整模型和业务数据流程见下方复现说明。

## 实际使用流程

以下截图来自本机 Streamlit 应用。例子使用 Olist 电商公开数据，用户查询巴西 BA 州某三天内的已送达订单。

### 1. 提问并查看结果

输入日期、地区和指标。系统按购买日返回去重订单数 **8、7、8**，并附查询记录、数据快照和指标版本。

![在 Data Agent 输入问题并查看逐日订单结果](docs/demo/01-ask.png)

### 2. 追问并保留已确认条件

用户说“把日维度删掉”，系统保留 BA 州和日期范围，重新按整个区间去重，得到 **23 单**。展开「已确认的分析条件」可检查实际生效的范围。

![用户追问后查看保留的日期、州和取消后的分组](docs/demo/02-follow-up.png)

### 3. 切换指标、查证来源并导出

用户说“日期和州照旧，改查已送达商品金额合计”，系统查得 **4,426.09 BRL**。点击「查证来源」可查看从四张源表到发布快照的血缘和 SQL。再回到结果页下载 CSV，导出值同为 **4426.09**。

![切换到商品金额并下载查询结果 CSV](docs/demo/03-export.png)

<details>
<summary>查看数据血缘截图</summary>

![实际血缘图，包含源 CSV、规范表、事实表、已发布快照和查询结果](docs/demo/04-lineage.png)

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
