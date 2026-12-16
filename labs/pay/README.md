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

## 账本验收设计

| 实验 | 实现与失败判据 |
| --- | --- |
| 回放 | 固定输入快照按订单和支付序号排序，每块 5,000 笔。钱包、交易、双分录与进度同一事务。第二块写后、更新进度前抛异常，检查只剩 5,000 个钱包和 10,000 行分录。新 JVM 续跑，再次重放必须 0 块。 |
| 退款 | 独立 10,000 分样本。10 线程提交 100 次同键 3,000 分退款，再用 10 个不同键各竞争 6,000 分。每轮只允许一次生效。相同键改金额必须报冲突。 |
| 跨日 | 五条模拟结算场景，按可见日筛银行侧；到期日尚未到账仍为待到，超过到期日为逾期。次日重查只让已可见的记录参与匹配。 |
| 守恒 | [check.sql](check.sql) 检查每事件两条分录、和为零、方向正确、钱包净额与分录一致、每笔正额支付都有钱包。SQL 汇总与 Python 独立基准逐项核对。 |

顺序游标依赖不可变快照，不适合在输入持续变动时直接续跑。实验只覆盖单库事务，不涵盖跨行清算、真实渠道幂等、汇率、进程强杀或真实资金交割。[面试复盘](../interview.md)
