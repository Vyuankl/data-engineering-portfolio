# 数据开发作品集

四个可独立复跑的数据工程项目，分别研究实验分母、资金对账、实时恢复和财报版本管理。

| 项目 | 实现 | 可验证的业务问题 |
| --- | --- | --- |
| [关卡实验与留存分母审计](labs/game/README.md) | Apache Doris、Bitmap、Python、SQLite | 只看重度玩家会放大多少差距？重放聚合能否保持口径？ |
| [分笔支付与结算差异重放](labs/pay/README.md) | Java 17、Spring Batch、JDBC、PostgreSQL | 如何识别关联放大？提交后进程退出，恢复是否会重复入账？ |
| [LLM 推理流量回放与故障恢复](stream/README.md) | Python、Kafka、PyFlink、Spark、SQLite | 实时窗口能否处理重复和迟到，故障恢复后怎样证明结果正确 |
| [SEC 财报时点数仓](warehouse/README.md) | Python、PySpark、Iceberg、Airflow | 同一个财务事实在披露修订前后分别是什么值，历史回补能否重复运行 |

## 运行结果

**Doris 冷启动排查。** 真实 CI 曾在容器健康后、创建第一张表时找不到副本放置位置。复跑时先检查后端容量，再核对明细与两次聚合的 40 个计数。[排查与验收](labs/game/README.md#冷启动与故障定位) · [面试复盘](labs/interview.md#容器健康为什么还建不了表)

快速演示：从仓库根目录执行 `python3 labs/game/dashboard.py`，打开 `run/gatelens.html`，切换 D1 和「≥30 局」查看分母变化。支付侧按[差错工单演示](labs/pay/README.md#差错工单演示)复现退回、复核和重放。[四个项目的简历与追问](labs/interview.md#四个项目的简历与追问)

- **游戏实验。** 90,189 名玩家按原分组比较，D7 留存差为 −0.82 个百分点。只选局数不少于 40 的玩家，差值变成 −1.78 个百分点。后一项是筛选敏感性，不是实验效果。[核验记录](labs/game/run.json)
- **支付对账。** 99,441 个订单、103,886 笔支付。相同订单范围内，直接关联明细会多计 4,461,854.54 BRL。真实订单核算与人工构造的退款竞争、到账延迟分别验收。[独立基准](labs/pay/reference.json) · [问题复盘](labs/interview.md)

- **Azure 实时链路。** 用 20,716 条真实请求、4 个 Kafka 分区和 4 个 Flink 并行任务验证 Checkpoint 恢复。故障后同一窗口重放并写入两次，15 个窗口最终都与 Spark 对账一致。注入每条 2 毫秒处理延迟时，单机 1 路与 4 路追平时间分别为 55.05 秒和 15.94 秒。 [多分区恢复](docs/evidence/azure/multi-partition-recovery.json) · [并行度对照](docs/evidence/azure/parallelism.json)
- **SEC 财报数仓。** 从两个季度公开归档加工 97,073 条披露事实。分别在明细表提交后、最新表提交后注入中断。两种情况下读者都继续看到上一个发布版本，重跑后最新表与全量结果双向差异为 0。SQL 扫描对照采用 1 次预热和 5 次交替测量，日期范围条件的扫描中位数从 97,073 行降至 45,471 行。 [中断矩阵](docs/evidence/sec/publication-fault-matrix.json) · [重复扫描基准](docs/evidence/sec/benchmark-repeated.json)

## 面试与学习材料

[两项目逻辑、数据粒度、技术原理、难点解决、实测结果与面试回答](docs/project-interview-guide.md)。数据来源、实验范围和限制见[证据索引](docs/evidence/README.md)。

[离线阅读版 HTML](docs/project-interview-guide.html) 内嵌流程图、源码和验收记录，下载后可在其他电脑查看。该文件仅包含两个个人项目。

本轮重新验证了真实数据上的扫描对照、四分区故障恢复和迟到修复，18 项本地测试全部通过。[复跑记录与范围](docs/evidence/README.md#本轮代码完善后的复跑)

[数据来源、实验记录与故障复盘](docs/evidence/README.md) · [下载两个 SEC 季度 ZIP 和 Azure CSV 样本](https://github.com/Vyuankl/data-engineering-portfolio/releases/tag/raw-data-2026-12-15)

## 环境

Python 3.12、Java 17、Maven 和可访问公开数据源的网络。Kafka 使用单节点 KRaft，Flink 与 Spark 以本地模式运行。默认 Iceberg Hadoop Catalog 存在本地，CLI 支持接入 Hive Metastore。

```bash
bash scripts/bootstrap.sh
.venv/bin/python -m unittest discover -s tests -v
```

Apple Silicon 上 Beam 2.61 需要本地编译，安装脚本使用与其构建脚本兼容的 setuptools。Airflow 可单独安装在虚拟环境内。各项目 README 包含取数和复跑命令。
