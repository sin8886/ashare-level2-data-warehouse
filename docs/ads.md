# Day 30：ADS 应用数据集

读取一个 Day 29 完成目录及其摘要中列明的 Day 26–28 输入，构建与该清单完全相同的
单日证券范围。**这不是全市场覆盖，也不包含板块推断。** 目录或文件发生变化、缺少完成
摘要、输入哈希或证券/日期不一致时拒绝发布；不会重读原始 CSV、扫描全市场或覆盖输入。

```bash
python scripts/build_ads.py --market-dir data/dws_day29_sample --output data/ads_day30_sample
```

输出目录必须不存在；`summary.json` 最后发布作为完成标志，包含每个 Parquet 的行数、
哈希及 Day 29 摘要哈希。输出文件系统须支持硬链接。产物是可由 DuckDB 和未来 API
直接读取的 Parquet，并非已经实现 API：

| 文件 | 粒度与内容 |
|---|---|
| `ads_market_overview` | 市场 × 日；清单覆盖、已分桶原始记录数和证据准入的日成交汇总 |
| `ads_market_minute_timeseries` | 市场 × 日 × 分钟，沿用 Day 29 |
| `ads_market_hourly_timeseries` | 市场 × 日 × 自然小时，沿用 Day 29 |
| `ads_security_summary` | 清单证券 × 日；主题是否提供、原始/未分桶记录数及日成交汇总 |
| `ads_security_timeseries` | 证券 × 日 × 分钟；原始主题记录数和成交指标，不填充缺失分钟 |
| `ads_orderbook_snapshot_metrics` | 证券 × 日 × 来源快照；保留来源行号、盘口指标、单位及状态 |
| `ads_trade_activity_timeseries` | 证券 × 日 × 分钟；保留 Day 27 成交量额、笔数及准入状态 |
| `ads_order_flow_summary` | 证券 × 日 × 分钟；保留 Day 28 原始记录、方向和撤单状态 |
| `ads_data_quality_overview` | 证券 × 日 × 主题；提供/缺失、隔离、时间、未知事件和关联候选 |

市场概览的记录数只包括有有效时间、分配到分钟的原始记录，未分桶数量单列；证券摘要
的记录数包含未分桶行。证券分钟表中，某主题无该分钟记录时为 null 而不是零；成交和
委托、行情分别标记 `NOT_PROVIDED` 或 `NO_OBSERVED_RECORDS`。行情盘口保持快照粒度，不擅自
从多个快照选价或汇总价格。

日成交指标仅在全部有记录分钟的对应状态均为 `OK`（市场级为 `OK_OBSERVED`）且单位
一致时汇总；`OK_FILTERED`、未知事件、无数据或单位冲突均不产生完整日指标。日指标
只覆盖已提供且有时间的输入，不能当作全市场成交总量。Day 28 的撤单和未知编号体系
状态原样保留，不把候选包装成已验证匹配率。质量表中的状态计数按上游口径统计；
无时间但已隔离的记录可以计入隔离，而不一定计入 `invalid_time_rows`，应同时查看
`unbucketed_rows`。未验证价格、数量、金额与事件语义不会被赋予单位或填零。

## Day 35：运行级质量摘要

`scripts/build_day35_quality.py` 将单次 Day 31 并行运行的状态、已有质量 ADS 和
顶层资源事件关联到新的独立输出，不修改历史批次或重新处理原始数据：

```bash
.venv/bin/python -B scripts/build_day35_quality.py \
  --run-dir data/day31_parallel_full_20261213/runs/a09b73fbac544c1fabd9a608d9293fac \
  --output data/day35_quality_example
```

输出目录必须不存在；`summary.json` 是最后发布的完成标志。`ads_data_quality_run.parquet`
为每次运行一行，`ads_data_quality_run_events.parquet` 记录该次运行的顶层事件；
原有证券 × 主题质量明细仍保留在其原位置并以路径和 SHA-256 关联。成功运行须通过
ADS 哈希、范围和审计计数核对。失败或中断运行允许没有 ADS，缺失数据保持 null，
不以零代替；生成摘要成功不代表原流水线成功，应读取 `run_status`。

失败文件数目前未统一采集，`failed_file_count` 为 null、状态为 `NOT_COLLECTED`；
错误信息和日志路径来自原运行记录。顶层事件不包含所有分片或历史重试，事件中的
峰值 RSS 是单个子进程值，不代表并行总内存。覆盖仅针对运行使用的 Manifest，不证明
覆盖整个市场。
