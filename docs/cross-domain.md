# Data Agent 跨数据集多轮实测

2026-12-03。使用同一份公开源码和 DeepSeek `deepseek-flash`，在新建的本机工作区中接入三套公开数据。每套数据运行一个新会话，各问三轮。Olist 在实际 Streamlit 界面里输入问题，另两套经同一对话服务运行，然后在实际界面恢复会话查看。

## 实验口径

1. 先从源 CSV 独立计算每轮参考值。Olist 通过客户州、订单状态、订单日期和明细手工关联，单车读取原始 `hour.csv`，航空从已固定版本的 AU/NZ 表按外键关联。
2. 先跑结构化调用，确认配置后的查询引擎能返回参考值。再跑真实模型，检查它最终提交的指标、日期、筛选、分组和查询结果行。展开应用生成的引用，确认能定位对应的查询和快照。
3. 三个会话使用同一种任务结构，先按维度聚合，再取消分组，最后保留分析范围切换指标。各场景计一次真实模型首跑。第一轮保留的逐组数值和相同口径的总计均逐项核对。

## 结果

| 数据和执行路径 | 按业务维度聚合 | 保留范围，取消分组 | 保留范围，切换指标 | 结构化取数 | 真实模型取数 |
| --- | --- | --- | --- | ---: | ---: |
| Olist，电商内置指标 | 巴西 BA 州三天已送达单，按日 8、7、8 | 区间去重 23 单 | 去掉运费，已送达商品金额 4,426.09 BRL | 3/3 | 3/3 |
| UCI Bike Sharing，通用语义配置 | 2012-05-01 至 05-07 的逐日租借量 | 总租借量 44,141 次 | 注册用户租借量 35,349 次 | 3/3 | 3/3 |
| OurAirports 澳新子集，通用语义配置 | 澳大利亚 9 个行政区的航空设施数 | 国别合计 2,795 处 | 起降面 2,104 条 | 3/3 | 3/3 |

真实模型的 **9/9** 指查询结果行、执行条件和应用生成的查询引用通过。Olist 界面还验证了「查证来源」和 CSV 下载，导出文件的金额与独立参考值一致。[逐轮取数证据](demo/three-domain-results.json) · [界面流程](../README.md#实际使用流程)

这轮验证覆盖了四表交易、单表小时观测和静态多表名录。Olist 使用内置指标。共享单车和航空使用同一套通用语义和查询执行机制，通过配置提供不同粒度、字段、关联和 KPI。它说明在**指标和关联已明确发布**的前提下，系统能跨不同数据结构复用。本轮只有三个定向会话，覆盖范围限于这些任务。

复核发现，模型有时在正文中复述内部 `ref_query_…` / `ref_snap_…` 别名。应用附加的「查询来源」仍显示正确的查询与快照，且来源页可以打开。上述 9/9 计入实际查询与应用生成的来源，正文的引用呈现仍有改进空间。

## 数据来源

- Olist 使用公开电商数据的订单、商品明细、客户和商品四张表。[Kaggle 数据页](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- 单车采用 Hadi Fanaee-T 发布的 UCI `hour.csv`。原始归档已固定 SHA-256。[UCI Bike Sharing](https://archive.ics.uci.edu/dataset/275/bike+sharing+dataset) · [源文件指纹](../examples/domains/bike_sharing/source.json)
- 航空采用 OurAirports 的澳大利亚和新西兰子集。登记类型包括直升机场、水上设施及关闭设施。起降面是名录记录。[上游数据说明](https://ourairports.com/data/) · [固定版本](../examples/domains/aviation_anz/source.json)

## 本地复现

从仓库根目录执行。先将 Olist 四张 CSV 放进 `data/downloads/olist`，其余两套由脚本按锁定的来源准备。以下命令使用本地数据目录，结构化对照无需模型密钥。

```sh
uv sync
uv run data-agent prepare --source data/downloads/olist
uv run data-agent pipeline
uv run python scripts/prepare_bike_sharing.py
uv run python scripts/prepare_ourairports.py
uv run data-agent domain-install data/downloads/bike-sharing/prepared/package.json data/downloads/bike-sharing/prepared
uv run data-agent domain-install examples/domains/aviation_anz/package.json data/downloads/ourairports-anz/prepared
uv run python scripts/check_three_domains.py --olist data/downloads/olist --bike data/downloads/bike-sharing/hour.csv --aviation data/downloads/ourairports-anz/prepared --plan-out data/three-domain-plan.json
```

如需复测模型问答，使用自己的 `.env` 配置，并确认输入确为上述公开数据后为新资产登记公开分级。启动 Streamlit，选定数据集并新建会话，再依次输入逐轮证据中的问题。

```sh
uv run data-agent egress-register examples/domains/bike_sharing/egress.json
uv run data-agent egress-register examples/domains/aviation_anz/egress.json
uv run streamlit run app.py
```
