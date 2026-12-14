# A 股 Level-2 数据仓库

## 单日运行追溯

Day 36 使用 `scripts/capture_day36.py` 将历史并行请求、版本指纹、运行报告、
Day 35 质量摘要、Day 34 抽样报告和 Day 33 查询样本记录到独立 JSON。脚本校验
所用证据及其关联，不重跑数据处理，也不会覆盖已有输出或历史批次。

例如，在具有相关本地数据的 WSL 环境中，从仓库根目录执行：

```bash
BASE=$(mktemp -d data/day36_XXXXXXXX)
.venv/bin/python -B scripts/capture_day36.py \
  --parallel-root data/day31_parallel_full_20261213 \
  --run-id a09b73fbac544c1fabd9a608d9293fac \
  --manifest reports/manifest/file_manifest.csv \
  --baseline reports/row_count_summary.csv \
  --quality-dir data/day35_quality_XhEZsFPP/result \
  --sample-dir data/day34_sample_Kdq3mlJR \
  --benchmark-dir data/day33_duckdb_vWoJ4neh \
  --output "$BASE/state.json"
```

输入和输出中的 `data/` 及本地 Manifest 默认不纳入 Git。迁移或复现时需单独
保管这些文件及其对应的历史代码和依赖；历史请求未记录 Git 提交号，不能把
当前 HEAD 当作历史运行版本。历史运行的版本校验严格，当前代码或配置变化后
不能直接恢复旧批次；新运行应使用新的输出目录。

## 已知限制

- Manifest 界定的是本次输入范围，不证明覆盖全市场。
- 未验证的价格、数量、金额单位及事件语义不能用于依赖这些语义的核心指标。
- 失败文件数量未统一采集，未知不等于零。
- 抽样核验和查询性能仅适用于所记录的样本；捕获状态时不重新核验样本底层数据，
  也不重算其他大型 ADS 的哈希。

运行细节见 [Day 31 流水线说明](docs/day31_pipeline.md)、
[Day 34 抽样说明](docs/day34_sampling.md)和 [DuckDB 查询说明](docs/duckdb_query.md)。
