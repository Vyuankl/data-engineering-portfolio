# SplitLedger · 分笔支付对账与账本重放

先核对真实平台订单，再把正额支付作为实验账本的输入。银行到账和退款并发是独立的受控实验，不是 Olist 银行流水。项目不接支付接口，不触发真实交易。

## 数据和操作

[Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) 包含匿名交易。遵守数据提供方许可，不分发原始明细。只读压缩包内订单、支付和商品行三张表，子文件名、行数与 SHA-256 见 [reference.json](reference.json)。

```bash
curl -fL --retry 3 https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce -o /tmp/olist.zip
python3 -m unittest discover -s labs/pay -v
python3 labs/pay/reference.py /tmp/olist.zip --output /tmp/expected.json
mvn dependency:get -Dartifact=org.postgresql:postgresql:42.7.8
python3 labs/pay/run.py /tmp/olist.zip --output /tmp/replay.json
```

前两项核算只需 Python 3.10+。如下载返回网页，手动下载原始 ZIP 后传入路径。最后一步需 Java/Javac 17+、JDBC 驱动（可指定 `--jdbc`）和 PATH 中的 `initdb`、`pg_ctl`、`psql`。以系统可识别的非 root 账户运行。启动独立临时 PostgreSQL，仅监听本机随机端口，不读取既有 PG 连接配置；完成后停止并清理实例。

## 原生 JDBC 与 Spring Batch 5.2.4 对照

```bash
python3 labs/pay/run.py /tmp/olist.zip --compare-spring --output /tmp/comparison.json
```

前置条件同上，另需 Maven 下载 [pom.xml](pom.xml) 的依赖。保留不加参数的原生模式。对照模式顺序创建两个独立临时库，分别导入同一份快照、执行同一段 `Replay.chunk` 入账 SQL。Spring 使用 `TaskletStep`，一次事务最多写 5,000 笔，不是逐行 `ItemReader` 模式。共用 `DataSourceTransactionManager` 和事务连接，进度表、钱包、分录和 Step 的 `ExecutionContext` 在同一事务推进，每次都核对两套游标。

| 边界 | JDBC | Spring Batch |
| --- | --- | --- |
| 第二批提交前异常 | 回滚到 5,000 | 同样回滚，任务标为 FAILED，保留上一批的上下文 |
| 第二批提交后退出 | 再读业务游标 | `afterCommit` 退出，框架仍认为在运行。先验证同快照启动被拒绝，再处理孤立的执行记录 |
| 已完成后重试 | 允许启动，0 块 | 相同支付文件哈希标识同一实例，拒绝再次执行 |

只有父进程确认受控子进程退出码 73，且独立查询核对 10,000 笔边界、唯一运行中执行、对应 Step 和保存的游标，才通过 `JobRepository` 将该执行标为失败并重启。此路径只适用于脚本独占的临时库，不可以据此批量改写生产作业状态。恢复后检查三次执行的写入数：5,000、5,000、93,877。

退款竞争前，将交易键、钱包、金额、类型、账户和有符号分录按固定顺序导出，在内存中计算 SHA-256。`same_ledger` 要求两边源文件指纹、恢复边界和账本摘要相同，两边还必须各自通过原有 SQL 守恒与并发测试。`stage_seconds.recovery` 含启动 JVM 和边界检查，探测与处理遗留状态另计。顺序运行有缓存和环境差异，不作为框架排名。

## 先解决粒度

支付键为 `(order_id, payment_sequential)`，商品键为 `(order_id, order_item_id)`。分期数不乘支付额，商品应计为价格加运费。两侧各自汇总再全外连接，订单状态仅作为维度。金额先核对精度，再转整数分。零元支付保留参与核对，不生成零额分录。

| 核算 | 实际输入或结果 |
| --- | ---: |
| 订单 / 支付 / 商品行 | 99,441 / 103,886 / 112,650 |
| 多笔支付 / 其中又有多件商品 | 2,961 / 275 |
| 双方都有记录的支付总额 | 15,846,280.17 BRL |
| 同范围明细直接 JOIN 后支付额 | 20,308,134.71 BRL |
| 一致 / 差额 / 仅支付 / 仅商品 | 98,089 / 576 / 775 / 1 |

例如两条商品、两笔支付会产生四行，`SUM(DISTINCT amount)` 也会吞掉同额的两笔真实支付。独立 Python 路径不构造笛卡尔积，而用每单支付额乘商品行数重建错误总额。SQL 路径直接执行错误 JOIN 作对照。真实差额按订单状态保留，缺少银行流水，不能推断损失。

## 哪些差额优先核查？

仅看两侧都有明细、存在订单头且金额不等的 576 单。差额为支付减商品和运费，分层取绝对值；正负方向分别统计，单边账不填零、不进入分层。SQL 和 Python 各算一次，逐字段比对 [gap_profile](reference.json)。

| 绝对差额（分） | 单数 | 支付偏高 / 偏低 | 绝对差额合计（分） | 净差额（分） |
| --- | ---: | ---: | ---: | ---: |
| 1 | 273 | 103 / 170 | 273 | −67 |
| 2 至 100 | 54 | 32 / 22 | 689 | +387 |
| 大于 100 | 249 | 232 / 17 | 326,233 | +286,719 |

一分差占笔数 47.40%，但只占绝对差额的 0.08%。若目标是优先核查金额，大于 100 分的订单覆盖 326,233 / 327,195 = 99.71%，其中绝对差额最大的十单共 80,323 分。分层只是排查顺序，没有核销任何差额，也没有证据将小额差异归因于舍入。

## 差错工单演示

在仓库根目录运行，使用新的临时目录和真实 Olist 压缩包。只需 Python 标准库，命令提取订单号使用 `jq`。数据库保留订单号和处理备注，不提交到仓库。

```bash
db="$(mktemp -d)/cases.db"
archive=/tmp/olist.zip
review() { python3 labs/pay/cases.py "$db" "$@"; }
review import "$archive"
review queue --issue items_only
order=$(review queue --issue amount_gap | jq -r '.[0].order_id')
review move "$order" 0 claim analyst '核对分笔金额'
review move "$order" 1 submit analyst '演示：提交核对记录'
review move "$order" 2 return reviewer '演示：请补充核算口径'
review move "$order" 3 submit analyst '按订单分别汇总支付和含运费商品金额，差额待业务解释'
review move "$order" 4 close reviewer '演示：核查记录已复核，不作账务调整'
review import "$archive"
review history "$order"
```

首次建单 1,352 张（差额 576、仅支付 775、仅商品 1）。用上述模拟操作复核一单后重放，新增 0，剩余 1,351 张待受理、1 张已结案、1,357 条事件。`queue` 每页 20 张，可加 `--offset 20`、`--state review` 或 `--issue payments_only`。金额以分计，缺失侧为 `null`，不可当成零元支付。单边账没有双边差额，需按类别单独查看。

- 一个 SQLite 文件绑定一个快照，来源标识覆盖订单、商品、支付三个文件的摘要和行数。订单号唯一。相同证据重放跳过，换快照需使用新库；同键证据变更拒绝写入。未实现跨快照自动结案。
- `open → working → review → closed`，复核退回至 `working`。只有受理人能提交，复核人不得与受理人同名。每次携带读到的版本，在 `BEGIN IMMEDIATE` 内检查并更新，同时写入事件。库级写锁适用于本地演示；操作者名称由命令行提供，不具备身份认证、强权限隔离或防篡改能力。
- [完整回放](run.py) 从 PostgreSQL 的 `recon` 取异常单，与独立 Python 计算的订单号、类型、支付分、应付分逐单比较，再让两份临时工单库各自重复导入。核查流程不修改钱包或分录，结案不等于核销。模拟银行记录、退款和真实订单不混合建单。

## 账本验收设计

| 实验 | 实现与失败判据 |
| --- | --- |
| 提交前异常 | 固定快照按订单和支付序号排序，每块 5,000 笔。第二块写完分录、更新进度前抛异常并回滚。游标、钱包数、交易数、分录数必须为 5,000 / 5,000 / 5,000 / 10,000。 |
| 提交后退出 | 新 JVM 接手第二块，JDBC 提交返回后，向父进程报告成功前执行 `halt(73)`。父进程必须收到退出码 73；用独立连接检查四个数为 10,000 / 10,000 / 10,000 / 20,000。 |
| 恢复与空跑 | 再启 JVM 从 10,000 续跑，9 笔零元不入账，最终游标、钱包和交易数均为 103,877，分录 207,754 行。再跑一遍必须 0 块且四项不变。以上均在加入模拟退款样本之前检查。 |
| 退款 | 独立 10,000 分样本。10 线程提交 100 次同键 3,000 分退款，再用 10 个不同键各竞争 6,000 分。每轮只允许一次生效。相同键改金额必须报冲突。 |
| 跨日 | 五条模拟结算场景，按可见日筛银行侧；到期日尚未到账仍为待到，超过到期日为逾期。次日重查只让已可见的记录参与匹配。 |
| 守恒 | [check.sql](check.sql) 检查每事件两条分录、和为零、方向正确、钱包净额与分录一致、每笔正额支付都有钱包。SQL 汇总与 Python 独立基准逐项核对。 |

查看输出中的 `after_rollback`、`after_halt`、`after_restart`、`second_replay` 和 `stage_seconds`。故障只终止专用 Java 子进程，模拟任务完成通知缺失，不模拟数据库在 COMMIT 期间断连、主从切换或真实渠道扣款。顺序游标依赖不可变快照，不适合在输入持续变动时直接续跑。[面试复盘](../interview.md)
