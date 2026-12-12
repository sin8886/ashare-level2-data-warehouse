# Day 28：委托记录分布和关联质量

此任务一次只处理一天、一只证券。读取 Day 23 成功提交的委托、成交和隔离文件，
以及相同证券、日期和 DWD 输入哈希的 Day 24 关联审计报告；不会重新推断编号体系。

```bash
python scripts/build_order_metrics.py \
  --batch-root data/dwd_day23_sample \
  --audit-report reports/dwd_day24_sample/dwd_quality_report.json \
  --trade-date 20261030 --symbol 000001.SZ \
  --output data/dws_day28_sample
```

输出目录须不存在且位于批次目录外；须有足够空间，原始值分布使用临时 SQLite 磁盘索引。
`summary.json` 最后发布，是完整输出标志，记录输入、配置、结果哈希和关联质量摘要。
其余输出：

- `record_decisions.parquet`：逐行保留完整 DWD 字段、来源、分钟及准入状态；仅当
  当前映射与 DWD 版本、状态、值一致且明确 `VERIFIED` 时输出经验证的类型或方向。
- `minute_metrics.parquet`：`[分钟起点, 下一分钟起点)` 的原始记录数、合格记录数、
  隔离行数、身份无效行数以及已验证买卖方向记录数和未验证方向记录数；方向统计只覆盖
  有效且合格的记录，可能混合不同事件类型，不代表新增委托。不按交易时段过滤，也不将
  记录数等同于业务委托数。
- `raw_distributions.parquet`：原始 `order_type`、`order_code`、`order_price_raw`、
  `order_quantity_raw` 精确字符串分布，按分钟和准入状态分别统计。null 与空字符串
  区分，无有效时间的记录在分钟为空的分组；这些分布不赋予单位、价格档位或业务分类。

隔离文件按来源记录序号去重，不覆盖或删除原始记录。无效时间记录保留在明细与分布中，
并在摘要中单列；分钟记录数加未分桶记录数等于输入行数。不依据价格 Profile 推断数量，
不计算未经验证的委托规模或价格档位指标。

关联摘要复用 Day 24 的原始字符串候选统计，覆盖审计输入中的全部 DWD 行，包括隔离行；
与仅统计合格委托的指标口径不同。两个编号字段分别统计候选，`UNKNOWN_ID_NAMESPACE`
不是已验证匹配或未匹配，不计算匹配率或方向一致率。当前没有经市场级验证的完整撤单
语义，`cancel_count` 和 `cancel_rate` 始终为空，不推断统一撤单率。原始类型和特殊价格
只按原值报告，不能将样本结论推广到其他证券、日期或市场。
