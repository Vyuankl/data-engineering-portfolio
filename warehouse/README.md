# SEC 财报时点数仓

面试准备可看[两项目逻辑与难点复盘](../docs/project-interview-guide.md#项目一sec-财报时点数仓)。

用 SEC 2025Q1 和 Q2 的真实财报验证同一公司、同一指标、同一期间在不同披露日的可见值。代码保留申报编号、财报期间、披露时间、季度文件来源和校验和。 [SEC 数据与字段说明](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets)

```mermaid
flowchart LR
    S["SEC 季度 ZIP"] --> P["Python 校验与暂存"]
    P --> N["Spark 解析 SUB 与 NUM"]
    N --> F["Iceberg 披露明细"]
    N --> K["本批受影响的业务键"]
    F --> L["最新版本及历史时点查询"]
    K --> L
    L --> V["增量表与全量结果逐行对账"]
```

## 复现

从项目根目录运行。可先下载两个季度 ZIP，原样放进 `.runtime/`。用自己的姓名和邮箱替换 `SEC_USER_AGENT`，供缺少本地归档时向 SEC 请求下载。 [原始数据](https://github.com/Vyuankl/data-engineering-portfolio/releases/tag/raw-data-2026-12-15)

```bash
export SEC_USER_AGENT='Your Name your@email.example'
.venv/bin/python -m warehouse.source 2025q1 --user-agent "$SEC_USER_AGENT"
.venv/bin/python -m warehouse.source 2025q2 --user-agent "$SEC_USER_AGENT"
.venv/bin/python -m warehouse.lakehouse ingest run/sec/staging/2025q1-* run/sec/staging/2025q2-*
.venv/bin/python -m warehouse.lakehouse verify
.venv/bin/python -m warehouse.lakehouse published
.venv/bin/python -m warehouse.benchmark
for day in 2025-04-30 2025-05-31; do
  .venv/bin/python -m warehouse.lakehouse as-of --date "$day" --cik 1952853 \
    --tag RevenueFromContractWithCustomerExcludingAssessedTax
done
```

定时调度的入口是 [sec_quarterly.py](../airflow_dags/sec_quarterly.py)。把 DAG 加载到 Airflow 2.11 并设置 `SEC_PORTFOLIO_DIR`、`SEC_USER_AGENT`，调度按季度取数，手动触发可传 `{"quarter":"2025q2"}` 回补指定季度。Hive Metastore 接入时设置 `SEC_METASTORE_URI`，并让 Spark 和 Metastore 使用可共享的仓库路径。默认命令使用本地 Hadoop Catalog。另用 Hive Metastore 2.3.9 的 Thrift 接口重新导入两个季度并执行全量核验，结果与默认配置一致。

## 可以讲深入的设计

- **两类时间。** `period_end` 是数字所属财务期间，`accepted_at` 是 SEC 接收披露的时间，`completed_at` 是入库批次完成时间。时点查询先以纽约日期截止时间筛选披露，再按披露时间和申报编号选版本。
- **事实粒度。** 保留 USD、合并主体和六种指标。业务键包含公司 CIK、标签、期间、期间跨越季度数和单位。再加申报编号后才是披露事实的键。对两条同键记录的金额冲突直接中止。
- **回补与幂等。** 无论哪个季度先到，都从明细取该批业务键的所有披露并重算最新值。批次成功后把明细表和最新表的两个快照 ID 一起写入台账。`as-of` 和 `published` 按台账读取已发布版本。故障后按申报键重试 MERGE，再重算受影响的键。CLI 用本地仓库文件锁串行化操作，读表时要求台账引用的 Iceberg 快照仍然保留。直接查询表的当前快照可以看到尚未发布的写入。
- **对账。** 双向 EXCEPT ALL 检查缺行、多行和字段值差异。Spark 事件日志在 `run/sec/spark-events/`，可用 Spark History Server 查看执行计划、扫描和任务指标。

## 实测

2025Q1 和 Q2 共入库 97,073 条披露事实，得到 88,835 条最新事实。全量重算与增量结果双向均为 0 条差异。重跑 Q1 返回 `already_ingested`。

MASSIMO GROUP 的 2024 年收入在 4 月 30 日时点返回 111,209,142 美元。SEC 在 5 月 20 日接收 10-K/A 后，5 月 31 日时点查询返回 109,325,742 美元。两条结果分别保留原 10-K 和修订版的申报编号。 [原申报](https://www.sec.gov/Archives/edgar/data/1952853/000164117225000763/0001641172-25-000763-index.htm) · [修订申报](https://www.sec.gov/Archives/edgar/data/1952853/000164117225011711/0001641172-25-011711-index.htm)

CLI 将导入、核验和时点查询结果打印为 JSON，可重定向到文件保留输出。

Airflow 通过 `dags test` 跑完 2025Q2 指定季度回补。两个任务成功，导入步骤识别出已有批次。

在同一份事实表上比较两种等价的 2024 年查询。格式化筛选改成半开日期区间后，Iceberg 可以裁剪不相关分区。基准先各预热一次，再交替运行五次，比较扫描行数、读取字节与耗时中位数。两种查询都返回 45,471 条匹配记录和相同金额。实际扫描中位数从 97,073 行、1,235,839 字节降到 45,471 行、482,462 字节。本机耗时中位数是 0.126 秒与 0.093 秒。 [五次测量明细](../docs/evidence/sec/benchmark-repeated.json)

复盘可以按这条主线讲「我用披露时间控制当时能看到的事实版本，用申报编号追溯修订。回补只重算受影响的业务键，最后和全量结果逐条对账。」


## 明细提交后中断重跑

在独立仓库中先导入 Q1，再分别用 `ingest --interrupt-after facts` 和 `ingest --interrupt-after latest` 导入 Q2。两个场景的 `published` 与历史时点查询都会继续读取 Q1。前一种情况物理表暂时不一致，后一种情况物理表已经一致，但发布台账还没有前移。重跑 Q2 后，两种场景都发布版本 2，核验差异归零。旧台账仍支持首次发布前按已完成季度过滤。 [真实归档故障矩阵](../docs/evidence/sec/publication-fault-matrix.json) · [中断实验复跑说明](../docs/evidence/README.md#sec-财报时点数仓)
