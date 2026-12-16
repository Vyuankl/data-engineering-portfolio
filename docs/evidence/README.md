# 实验记录与故障复盘

实验于 2026 年 12 月 15 至 16 日在本机运行。两份取数清单记录了官方地址、输入范围和 SHA-256。Azure 扩样使用同一官方 CSV 文件开头连续的 20,716 条完整记录，另行记录了下载范围与校验和。 [SEC 季度归档](sec/source.json) · [Azure 8,496 条样本](azure/source.json) · [Azure 多分区对照与扩样](azure/parallelism.json) · [下载公开数据](https://github.com/Vyuankl/data-engineering-portfolio/releases/tag/raw-data-2026-12-15)

## 本轮代码完善后的复跑

2026-12-16 增补回归测试后重新执行以下检查。本节保存新结果，历史报告继续保留。

| 检查 | 结果 | 证据 |
| --- | --- | --- |
| SEC 已导入仓库、时点查询与重复提交 | 97,073 条事实、88,835 条最新结果，双向差异和重复键均为零；两个历史日期返回相应披露版本，重复提交被识别 | [SEC 复核](revalidation-20261216/sec-check.json) |
| 日期过滤扫描对照 | 各预热一次，再各测五次；每次记录数和金额一致，扫描行数中位数仍为 97,073 和 45,471，本轮耗时中位数为 0.111 和 0.075 秒 | [完整测量](revalidation-20261216/benchmark.json) |
| 四分区故障恢复 | 20,716 条输入，恢复 Checkpoint 1，首窗口提交两次，四分区追平，15 个窗口无差异 | [实验与对账](revalidation-20261216/azure-recovery.json) |
| 迟到补算 | 8,496 条输入，保留一条迟到事件，首次修复一个窗口，复核无差异，再次修复零个窗口 | [修复前后](revalidation-20261216/azure-late.json) |
| 单元与集成测试 | 18 项全部通过，含三项 Spark 集成测试；基准回归测试在旧检查逻辑下会失败 | [测试、命令与输入哈希](revalidation-20261216/validation-summary.json) |

本轮 SEC 核验读取已有本地仓库，没有重新下载或从空仓库重建两个季度。两处发布故障注入沿用下方单独保存的历史实验。GitHub Actions 已新增配置，本轮尚无远端运行结果。PySpark 测试有 socket 资源警告，当前未定位到依赖内部的确切原因，测试结果通过。

## SEC 财报时点数仓

| 实验 | 观察与验证 |
| --- | --- |
| 发布快照故障矩阵 | 分别在 Q2 明细表提交后、最新表提交后中断。两次的 `published` 与时点查询都保持 Q1。明细表中断时物理校验检出差异，最新表中断时物理表已一致但还未发布。两种情况重跑后发布版本 2，差异归零。 [两种故障点的完整结果](sec/publication-fault-matrix.json) |
| 明细提交后中断 | 明细已经写入 Q2，最新表和台账仍停在 Q1。全量重算后，双向行差异分别为 45,353 和 6,467。同一个更正可能同时表现为缺一条新行、多一条旧行。 [中断后结果](sec/before-retry.json) |
| 恢复与重复执行 | 用申报编号和财务事实的业务键合并明细，重算受影响的最新版本，最后写批次台账。重跑后双向差异和事实键重复数均为 0。再次提交相同归档返回 `already_ingested`。 [恢复后结果](sec/after-retry.json) · [两次执行输出](sec/retry.jsonl) |
| 回看历史披露 | MASSIMO GROUP 的 2024 年收入在 4 月 30 日查询为 111,209,142 美元，5 月 31 日查询为 109,325,742 美元。按 SEC 接收披露的时间筛选，再选当时可见的最新版本。 [4 月快照](sec/as-of-2025-04-30.json) · [5 月快照](sec/as-of-2025-05-31.json) |
| 分区裁剪 | 同一张 Iceberg 表上，以一次预热和五次交替测量比较日期表达式。匹配结果一致，日期范围查询扫描行数中位数从 97,073 降到 45,471。 [执行计划与五次扫描明细](sec/benchmark-repeated.json) |

按项目 README 下载和暂存 Q1、Q2 后，在项目根目录分别复跑两个中断点。将 `q1` 和 `q2` 设置为暂存命令输出的目录。每个中断点使用独立仓库。

```bash
for stage in facts latest; do
  root="run/sec-recovery-$stage-$(date +%Y%m%d-%H%M%S)"
  .venv/bin/python -m warehouse.lakehouse --root "$root" ingest "$q1"
  .venv/bin/python -m warehouse.lakehouse --root "$root" published
  .venv/bin/python -m warehouse.lakehouse --root "$root" ingest --interrupt-after "$stage" "$q2" || test $? -eq 75
  .venv/bin/python -m warehouse.lakehouse --root "$root" published
  .venv/bin/python -m warehouse.lakehouse --root "$root" verify
  .venv/bin/python -m warehouse.lakehouse --root "$root" ingest "$q2" "$q2"
  .venv/bin/python -m warehouse.lakehouse --root "$root" published
  .venv/bin/python -m warehouse.lakehouse --root "$root" verify
done
```

注入故障的 `ingest` 返回退出码 75。事实明细提交后中断时，`verify` 返回 1；最新表提交后中断时，`verify` 通过，但 `published` 仍指向 Q1。重跑后两种情况都发布 Q2 并通过核验。 [财报项目复跑说明](../../warehouse/README.md)

## Azure 推理流量回放

8,496 条真实历史请求经过本地 Kafka 和 PyFlink，按事件时间聚合成 6 个分钟窗口。正常回放、重复投递、迟到、故障恢复和算子处理减速分别进行了实测。随后以 20,716 条请求对照 1 和 4 个 Kafka 分区及 Flink 并行度，共 15 个窗口。窗口请求数和 Token 汇总均与 Spark 及原始 CSV 独立复算一致。 [各组运行摘要](experiment-summary.json) · [扩样及并行度对照](azure/parallelism.json)

- **SQLite 提交后恢复。** 等 Flink 保存 Kafka 位点 1,537 再发关窗消息。SQLite 提交后主动抛错，Flink 从同一个 Checkpoint 恢复并重放该消息。首窗口提交两次，按窗口主键覆盖完整统计值后最终留下一条正确结果。 [恢复记录](azure/checkpoint-recovery.json)
- **迟到补算。** 关窗后到达的一条事件进入侧输出。用 Spark 从原始 CSV 重算，首次覆盖一个差异窗口，再执行时更新零个窗口。 [补算记录](azure/late-repair.json)
- **积压与背压。** 在转换算子增加每条 2 毫秒延迟，采样峰值背压从 62 升至 846 毫秒/秒，从发布到 Kafka 已提交位点追平由 10.67 秒增加至 23.36 秒。该时间包含 Checkpoint 提交位点的时间。 [正常和减速组指标](experiment-summary.json)
- **恢复时的真实异常。** 组合故障实验中，Python 进程模式的日志出现了 MapState 序列化器重复注册，栈从 Beam 状态访问进入 RocksDB 恢复逻辑。相同场景改用线程模式后未复现。四组对照均恢复一个 Checkpoint，最终窗口差异为 0。Flink 内部的确切触发条件仍待确认。 [日志摘录](azure/map-state-restore.txt) · [四组对照](azure/restore-diagnostics.json)

- **多分区回放。** 使用同一份 20,716 条请求输入和每条 2 毫秒处理延迟，同时把 Kafka 分区数与 Flink 并行度从 1 调到 4。单机实验的提交位点追平时间从 55.05 秒到 15.94 秒，两个配置的每个分区位点均追平，15 个窗口都与 Spark 一致。耗时包含 Checkpoint 提交，只表示这次本机对照。 [输入范围、校验和、分区位点及对账](azure/parallelism.json) · [下载 20,716 条 CSV](https://github.com/Vyuankl/data-engineering-portfolio/releases/download/raw-data-2026-12-15/azure-code-prefix-20716.csv)
- **多分区故障恢复。** 使用 20,716 条请求和 4 个 Kafka 分区。Checkpoint 保存四个分区各自的读取位置，关窗消息触发窗口输出后进程主动失败。恢复记录核对同一 Checkpoint、窗口重复提交两次、所有分区位点追平，15 个窗口均与 Spark 一致。单次恢复耗时包括失败与恢复过程，只表示本机实验。 [逐分区恢复边界及对账](azure/multi-partition-recovery.json)

[流式项目复跑说明](../../stream/README.md)
