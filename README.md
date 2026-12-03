# Data Agent

面向电商和共享单车的多轮业务分析智能体。保留已确认的指标、时间、筛选和分组，将版本化指标编译成只读查询。结果可以回溯到 SQL、DuckDB 快照和指标定义。

**[在线体验](https://mwei6930.github.io/data-agent/)** · [评测与口径](docs/evaluation.md) · [中文界面入口](app.py)

## 在浏览器里看什么

- **取消按日拆分**。从逐日去重切换到区间去重，日期和地区不变。
- **切换指标**。沿用业务范围，从商品金额切换为已送达订单数。
- **解释历史数字**。点击追问查看原查询和快照，确认本轮未执行新查询。

演示数据来自 Olist 上的本机评测回放。脚本给出模型动作，实际后端执行 SQL；线上界面用归档结果呈现。真实模型评测、开发回放和本机并发实验的条件见评测文档。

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
