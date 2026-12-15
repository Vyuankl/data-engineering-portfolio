# 数据开发作品集

两个可在本地复跑的数据工程项目，分别覆盖实时链路故障恢复与金融数据的披露版本管理。

| 项目 | 实现 | 可验证的业务问题 |
| --- | --- | --- |
| [LLM 推理流量回放与故障恢复](stream/README.md) | Python、Kafka、PyFlink、Spark、SQLite | 实时窗口能否处理重复和迟到，故障恢复后怎样证明结果正确 |
| [SEC 财报时点数仓](warehouse/README.md) | Python、PySpark、Iceberg、Airflow | 同一个财务事实在披露修订前后分别是什么值，历史回补能否重复运行 |

## 运行结果

- **Azure 实时链路。** 用 8,496 条真实请求验证故障恢复。同一个窗口落库两次，最终保留一条正确记录。扩大到 20,716 条请求后，每条加入 2 毫秒处理延迟，Kafka 分区数与 Flink 并行度从 1 调到 4，单机追平耗时从 55.05 秒降至 15.94 秒，两组的 15 个窗口均通过 Spark 对账。 [恢复记录](docs/evidence/azure/checkpoint-recovery.json) · [并行度对照](docs/evidence/azure/parallelism.json)
- **SEC 财报数仓。** 从两个季度公开归档加工 97,073 条披露事实。模拟 Q2 明细提交后中断，查询仍读取已发布的 Q1 快照。重跑发布 Q2 后，最新表与全量结果双向差异归零。日期范围改写让扫描行数从 97,073 降至 45,471。 [中断与发布](docs/evidence/sec/snapshot-publication.json) · [扫描对照](docs/evidence/sec/spark-scan.json)

[数据来源、实验记录与故障复盘](docs/evidence/README.md) · [下载两个 SEC 季度 ZIP 和 Azure CSV 样本](https://github.com/Vyuankl/data-engineering-portfolio/releases/tag/raw-data-2026-12-15)

## 环境

Python 3.12、Java 17、Maven 和可访问公开数据源的网络。Kafka 使用单节点 KRaft，Flink 与 Spark 以本地模式运行。默认 Iceberg Hadoop Catalog 存在本地，CLI 支持接入 Hive Metastore。

```bash
bash scripts/bootstrap.sh
.venv/bin/python -m unittest discover -s tests -v
```

Apple Silicon 上 Beam 2.61 需要本地编译，安装脚本使用与其构建脚本兼容的 setuptools。Airflow 可单独安装在虚拟环境内。各项目 README 包含取数和复跑命令。
