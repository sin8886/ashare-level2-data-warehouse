# Day 27：逐笔成交分钟指标

`scripts/build_trade_metrics.py` 一次只读取 Day 23 成功提交的一只证券、一天的
`tick_trade` DWD 和隔离文件。默认配置不包含任何经过验证的事件、数量或金额规则；
因此真实数据不会产生业务成交笔数、成交量或成交额。价格 Profile 也必须独立验证。

```bash
python scripts/build_trade_metrics.py \
  --batch-root data/dwd_day23_sample \
  --trade-date 20261030 --symbol 000001.SZ \
  --output reports/trade_metrics_day27_sample
```

输出目录必须不存在且位于批次目录外。`record_decisions.parquet` 每条 DWD 记录一行，
保留原始时间、标记、价格、数量、来源和准入原因；`minute_metrics.parquet` 按本地
`event_time` 的 `[分钟起点, 下一分钟起点)` 分桶。`summary.json` 最后发布，是完整
输出的标志，包含输入、配置及两份结果的 SHA-256。若中途失败产生残留目录，不能视为
完整结果；请检查后使用新的输出目录重试。

原始记录数包含隔离和身份无效记录；隔离文件同一条记录的多条规则只计一次，隔离和
身份无效记录不参与核心指标。无有效时间的记录保留在明细与摘要的 `unbucketed_rows`
中，不进入分钟桶。不会按交易时段过滤，也不会自动删除原始重复候选。
`trade_count` 是已识别的、未去重的合格成交**记录数**，不是去重业务事件数；
分钟指标只覆盖合格记录，`OK_FILTERED` 明示同桶存在已排除记录。
出现未知事件时该桶的三项指标均为空；已识别成交记录的数量或金额有任一不可用时，
对应汇总为空而不是部分求和。无合格记录的桶不输出零指标。

## 独立证据规则

`configs/schema/trade_metric_rules.yaml` 含版本及三个规则列表，各项必须明确市场、
`MARKET` 或 `SECURITY` 范围、日期区间、`VERIFIED` 或 `UNCONFIRMED` 状态，以及覆盖
相同范围、日期和原始字段的 `tick_trade` 证据。规则日期两端均包含；多个匹配即冲突，
不以证券规则覆盖市场规则。当前三列表均为空，不构成真实业务认证。

- `event_rules`：指定一个原始标记字段及经验证的成交、非成交值列表；未列出的值仍为未知。
- `quantity_rules`：仅适用于 `trade_quantity_raw`，声明独立的数量单位、正缩放因子和零值策略。
- `amount_rules`：声明 `PRICE_X_QUANTITY`、价格/数量/金额单位、正乘数和零价格策略；
  数量单位必须与数量规则一致。价格仍须通过独立价格 Profile 和 DWD 值复核。

数量缩放沿用 DWD 数值解析精度；逐条金额使用十进制定点乘法，按
`decimal256(76,18)` 的 `ROUND_HALF_EVEN` 舍入后汇总，汇总溢出时拒绝输出。
原始价格 `10000`、`2748800` 仍保守标为未确认，不做特殊业务解释。
规则、单位、事件和零值语义均需人工业务证据，不能从样本推断或推广。
