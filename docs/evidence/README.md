# 实验记录与故障复盘

实验于 2026 年 12 月 15 日在本机运行。两份取数清单记录了官方地址、输入范围和 SHA-256。 [SEC 季度归档](sec/source.json) · [Azure 历史流量](azure/source.json)

## SEC 财报时点数仓

| 实验 | 观察与验证 |
| --- | --- |
| 发布快照 | Q2 明细提交后中断，`published` 返回的两个快照 ID 和 `as-of` 结果与 Q1 基线相同。补齐 Q2 后发布版本 2，读到 97,073 条明细和 88,835 条最新事实。 [前中后三阶段](sec/snapshot-publication.json) |
| 明细提交后中断 | 明细已经写入 Q2，最新表和台账仍停在 Q1。全量重算后，双向行差异分别为 45,353 和 6,467。同一个更正可能同时表现为缺一条新行、多一条旧行。 [中断后结果](sec/before-retry.json) |
| 恢复与重复执行 | 用申报编号和财务事实的业务键合并明细，重算受影响的最新版本，最后写批次台账。重跑后双向差异和事实键重复数均为 0。再次提交相同归档返回 `already_ingested`。 [恢复后结果](sec/after-retry.json) · [两次执行输出](sec/retry.jsonl) |
| 回看历史披露 | MASSIMO GROUP 的 2024 年收入在 4 月 30 日查询为 111,209,142 美元，5 月 31 日查询为 109,325,742 美元。按 SEC 接收披露的时间筛选，再选当时可见的最新版本。 [4 月快照](sec/as-of-2025-04-30.json) · [5 月快照](sec/as-of-2025-05-31.json) |
| 分区裁剪 | 在同一张 Iceberg 表上，将日期格式化条件改为半开日期区间。查询的匹配行数和金额汇总一致，Spark 任务实际扫描从 97,073 行降至 45,471 行。 [执行计划与任务指标](sec/spark-scan.json) |

按项目 README 下载和暂存 Q1、Q2 后，在项目根目录用新仓库复跑中断实验。将 `q1` 和 `q2` 设置为暂存命令输出的目录。

```bash
root="run/sec-recovery-$(date +%Y%m%d-%H%M%S)"
.venv/bin/python -m warehouse.lakehouse --root "$root" ingest "$q1"
.venv/bin/python -m warehouse.lakehouse --root "$root" published
.venv/bin/python -m warehouse.lakehouse --root "$root" ingest --interrupt-after-facts "$q2"
.venv/bin/python -m warehouse.lakehouse --root "$root" published
.venv/bin/python -m warehouse.lakehouse --root "$root" verify
.venv/bin/python -m warehouse.lakehouse --root "$root" ingest "$q2" "$q2"
.venv/bin/python -m warehouse.lakehouse --root "$root" published
.venv/bin/python -m warehouse.lakehouse --root "$root" verify
```

注入故障的 `ingest` 返回退出码 75，中断时的 `verify` 返回 1。接着执行重跑与核验。 [财报项目复跑说明](../../warehouse/README.md)

## Azure 推理流量回放

8,496 条真实历史请求经过本地 Kafka 和 PyFlink，按事件时间聚合成 6 个分钟窗口。五组实验分别测试正常回放、重复投递、迟到、恢复及算子处理减速。每个窗口与 Spark 和原始 CSV 独立复算的请求数、输入 Token 和输出 Token 核对一致。 [各组运行摘要](experiment-summary.json)

- **SQLite 提交后恢复。** 等 Flink 保存 Kafka 位点 1,537 再发关窗消息。SQLite 提交后主动抛错，Flink 从同一个 Checkpoint 恢复并重放该消息。首窗口提交两次，按窗口主键覆盖完整统计值后最终留下一条正确结果。 [恢复记录](azure/checkpoint-recovery.json)
- **迟到补算。** 关窗后到达的一条事件进入侧输出。用 Spark 从原始 CSV 重算，首次覆盖一个差异窗口，再执行时更新零个窗口。 [补算记录](azure/late-repair.json)
- **积压与背压。** 在转换算子增加每条 2 毫秒延迟，采样峰值背压从 62 升至 846 毫秒/秒，从发布到 Kafka 已提交位点追平由 10.67 秒增加至 23.36 秒。该时间包含 Checkpoint 提交位点的时间。 [正常和减速组指标](experiment-summary.json)
- **恢复时的真实异常。** 组合故障实验中，Python 进程模式的日志出现了 MapState 序列化器重复注册，栈从 Beam 状态访问进入 RocksDB 恢复逻辑。相同场景改用线程模式后未复现。四组对照均恢复一个 Checkpoint，最终窗口差异为 0。Flink 内部的确切触发条件仍待确认。 [日志摘录](azure/map-state-restore.txt) · [四组对照](azure/restore-diagnostics.json)

- **多分区回放。** 使用相同输入和 2 毫秒处理延迟，同时把 Kafka 分区数与 Flink 并行度从 1 调到 4。两组每个分区的提交位点最终均追平，窗口结果均与 Spark 一致。 [并行度实验](azure/parallelism.json)

[流式项目复跑说明](../../stream/README.md)
