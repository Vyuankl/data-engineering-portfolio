# LLM 推理流量回放与故障恢复

面试准备可看[两项目逻辑与难点复盘](../docs/project-interview-guide.md#项目二azure-llm-推理流量回放与故障恢复)。

用 Azure 的真实推理请求历史记录复现请求量和 Token 用量的变化。用本地 Kafka 和 Flink 注入重复、迟到、缓慢处理和单次任务失败。Spark 从原始 CSV 重算每分钟结果，对账并补算。 [Azure 官方字段及下载](https://github.com/Azure/AzurePublicDataset/blob/master/AzureLLMInferenceDataset2024.md)

```mermaid
flowchart LR
    A["Azure 历史 CSV"] --> P["Python 生成稳定 ID 并回放"]
    P --> K["Kafka"]
    K --> F["PyFlink 事件时间窗口"]
    F --> O["分钟结果和迟到明细"]
    A --> S["Spark 批量重算"]
    O --> C["按窗口对账和幂等补算"]
    S --> C
```

## 复现

在项目根目录启动 Kafka，保持这个终端运行。

```bash
bash scripts/kafka.sh
```

另开终端运行。每次实验使用新的结果目录和 Kafka topic。

```bash
test -s .runtime/azure-code-prefix.csv || bash scripts/azure-sample.sh
stamp="$(date +%Y%m%d-%H%M%S)"
for scenario in normal recovery late duplicate backpressure; do
  .venv/bin/python -m stream.demo "$scenario" --count 8496 --run "run/stream/$scenario-$stamp"
done
```

也可以从 Release 下载 `azure-code-prefix.csv` 并放进 `.runtime/`，文件包含 8,496 条完整记录。 [原始数据](https://github.com/Vyuankl/data-engineering-portfolio/releases/tag/raw-data-2026-12-15)

复跑扩样实验时，下载同一官方 CSV 文件开头的 20,716 条完整记录，再用同一份文件分别设置 1 和 4 个分区。每个运行目录需是新的。

```bash
curl -fsSL 'https://github.com/Vyuankl/data-engineering-portfolio/releases/download/raw-data-2026-12-15/azure-code-prefix-20716.csv' \
  -o .runtime/azure-code-prefix-20716.csv
stamp="$(date +%Y%m%d-%H%M%S)"
for partitions in 1 4; do
  .venv/bin/python -m stream.demo backpressure --csv .runtime/azure-code-prefix-20716.csv \
    --count 20716 --delay-ms 2 --partitions "$partitions" \
    --run "run/stream/extended-$partitions-$stamp"
done
```

五个场景复用同一批 Azure 历史请求，Kafka topic 和结果目录按运行区分。控制事件推进 Watermark，用于关闭指定窗口。恢复场景在首个窗口落库后主动抛错，验证 SQLite 提交与 Flink Checkpoint 之间的重放边界。

## 可以讲深入的设计

- **事件时间与重复。** 毫秒时间取自 Azure CSV。请求 ID 由固定数据源版本和行号生成。同一窗口内用 Flink MapState 去重，用 ValueState 累加请求数与 Token，并在事件时间定时器触发后清理状态。
- **Checkpoint。** Kafka Source 位点和 RocksDB 中的聚合状态由 Flink 一起恢复。单机 SQLite 按窗口起点主键写绝对值，重放同一窗口会覆盖原有结果。通过实际重启与对账验证本地实验中的恢复行为。
- **积压与背压。** 积压按 Kafka 分区最新位点减去消费组已提交位点获取，提交与 Checkpoint 完成相关。背压按 Flink REST 每秒背压毫秒数观察。对照 `metrics.json` 的 Kafka 位点、算子指标和 Checkpoint 时间线。
- **迟到与纠错。** 已关闭窗口的事件写入迟到明细。Spark 形成每分钟的独立基线。停下实时作业后，只覆盖经核对有差异的窗口，再执行一次确认重复补算没有产生额外修改。
- **数据边界。** Azure 提供请求时间和输入、输出 Token 数。实验量化本地管道的恢复与正确性，Token 统计用于描述推理负载。SQLite 仅用于单机可重复演示。

验收输出在各实验目录的 `experiment.json`、`metrics.json` 和 `reconciliation.json`。

### 对照 Kafka 分区数与 Flink 并行度

```bash
stamp="$(date +%Y%m%d-%H%M%S)"
for partitions in 1 4; do
  .venv/bin/python -m stream.demo backpressure --count 8496 --delay-ms 2 \
    --partitions "$partitions" --run "run/stream/parallel-$partitions-$stamp"
done
```

每个分区都收到关窗控制消息。耗时从开始发布到所有分区的提交位点追平，包含 Checkpoint 提交时间。8,496 条样本的 1 路与 4 路单机实验分别耗时 25.21 秒和 10.64 秒。扩展到 20,716 条样本后分别耗时 55.05 秒和 15.94 秒。所有窗口都与 Spark 一致。这些是单次本地对照，结果会受机器资源和运行负载影响。早期的故障恢复和迟到实验用单分区固定消息顺序。下文另有 4 分区故障恢复实验。 [取数范围、校验和及各分区位点](../docs/evidence/azure/parallelism.json)

### 4 分区故障恢复

```bash
.venv/bin/python -m stream.demo recovery --csv .runtime/azure-code-prefix-20716.csv \
  --count 20716 --partitions 4 --run "run/stream/recovery-4p-$(date +%Y%m%d-%H%M%S)"
```

作业先把首窗口的请求分布写入四个 Kafka 分区，再确认 Checkpoint 已逐分区提交到关窗消息之前。关窗消息发到每个分区后，SQLite 完成一次窗口事务，作业随即失败。Flink 恢复同一 Checkpoint 并重放消息。验收记录同时保存恢复的 Checkpoint ID、四个分区的位点、窗口写入次数和 Spark 结果。该实验验证单机环境的多分区恢复和幂等结果写入。 [4 分区恢复记录](../docs/evidence/azure/multi-partition-recovery.json)

## 实验验收

- **正常与重复。** 对比正常输入和额外投递一次同一事件的输入，逐分钟核对请求数、输入 Token 和输出 Token。
- **故障恢复。** 等首分钟的 Kafka 位点随 Checkpoint 提交，再发送关闭窗口的控制事件。SQLite 窗口提交后主动触发失败，用 Flink REST 核实恢复的 Checkpoint ID，并检查 `window_writes` 是否记录两次提交。结果表保留按窗口键写入的绝对值。
- **迟到补算。** 保留一条源事件直到原窗口关闭后才发送。核对差异窗口、Spark 补算结果和再次补算的变更数。
- **背压。** 在 Kafka 下游转换算子每条延迟 2 毫秒。以正常回放作对照，观察 Kafka 已提交位点的积压、Flink 算子背压与从发送到提交位点追平的耗时。

默认在本地使用 PyFlink 线程模式，需有兼容的 Python 与 pemja。运行记录中的 Kafka 和 Flink 指标来自本机实际实验。 [公开数据实测与故障复盘](../docs/evidence/README.md#azure-推理流量回放)
