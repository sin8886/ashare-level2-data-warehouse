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

## 本地 API 与前端（Day 37–44）

需要 Python 3.12、Node.js 20 或更新版本，以及已完成发布的本地 ADS。安装依赖并启动
只监听本机的 API，例如：

```bash
.venv/bin/python -m pip install -e '.[dev]'
export ASHARE_API_ADS_DIR="$PWD/data/day31_parallel_full_20261213/runs/a09b73fbac544c1fabd9a608d9293fac/ads"
export ASHARE_API_PARALLEL_ROOT="$PWD/data/day31_parallel_full_20261213"
export ASHARE_API_LEGACY_ROOT="$PWD/data/day31_full_20261213"
.venv/bin/python -m uvicorn ashare_warehouse.api.main:app --host 127.0.0.1 --port 8000
```

另开终端启动前端：

```bash
cd frontend
export PATH="$HOME/.local/node-v22.24.0-linux-x64/bin:$PATH"
node -v
npm install
npm run dev
```

如果 Node.js 安装在其他路径，请将 PATH 设置为实际安装目录。访问 Vite 显示的本地地址。
健康检查为 `/health`，交互式接口文档为 `/docs`。
前端开发服务器和预览服务器将 `/api` 代理到 `127.0.0.1:8000`。API 不提供身份认证，
不要直接暴露到公网。

接口读取配置指定的单个 ADS 完成目录，不自动选择历史批次，也不处理原始 CSV。
支持市场与质量概览、市场分钟/小时序列、按代码分页搜索、证券详情、证券分主题质量与可用日期、
有界行情指标和逐笔记录。日期格式为 `YYYYMMDD`，时间区间左闭右开；逐笔请求
必须指定证券、日期和起止时间，使用 `after` 来源序号游标分页，单页最多 999 行。
逐笔结果包含隔离行和未验证的原始值，响应中会明确标注，不能当作确认成交或已验证价格。

ADS 查询检查完成摘要和 Parquet 元数据行数，并检测查询期间文件变化；不会为每次
请求重算大型 ADS 的完整哈希。逐笔查询仅访问该证券的已完成检查点，并校验对应
DWD 和隔离文件的哈希。逐笔功能要求 ADS 属于配置的并行运行目录；旧批次证券还需要
显式配置 `ASHARE_API_LEGACY_ROOT`。指标的单位、状态及 null 原样来自 ADS；盘口卡片
是汇总指标而不是逐档盘口。证券搜索仅支持代码，不推断证券名称。响应注明截断时应
缩小时间范围。

建议验证命令：

```bash
.venv/bin/python -B -m pytest -q tests/unit/test_api.py tests/unit/test_duckdb_client.py
cd frontend && npm run build
```

## 第二交易日 ODS（Day 45）

`scripts/run_ods_incremental.py` 要求使用一个全新的输出根目录。启动前会核对
Manifest、摘要、异常清单，并只读取每个源 CSV 的首条表头记录；表头全部匹配后，
才会开始按证券顺序流式转换。原始 CSV 保持只读，ODS 路径按日期和数据集分区，
既有 ODS 文件不会覆盖。输入、映射或运行配置变化后应使用新的输出目录。

对 `20261029` 执行全量 ODS（约 43.8 GiB 输入）：

```bash
.venv/bin/python -B scripts/run_ods_incremental.py \
  --data-root /mnt/d/WeGame/202610/20261029/20261029 \
  --manifest reports/manifest_20261029/file_manifest.csv \
  --output-root data/day45_ods_20261029 \
  --batch-id day45-20261029
```

完整运行可能耗时较长；每 100 个文件输出一次进度，最终摘要保存在
`data/day45_ods_20261029/runs/`。只有原始请求、Manifest、映射和运行配置完全一致时，
才可对同一输出目录显式追加 `--resume`。进程确认已停止后，若状态库仍有
`PROCESSING` 任务，才可额外追加 `--recover-interrupted`；若中断时 Parquet 已发布，
程序会拒绝自动处理该文件，需先人工检查，不能删除或覆盖数据后盲目重跑。
