# A 股 Level-2 数据仓库与微观市场分析平台

## 项目简介

这是一个面向 A 股 Level-2 历史数据的离线数仓与微观市场分析项目。它将用户准备的
行情快照、逐笔成交和逐笔委托 CSV，转换为可追溯、可审计的 Parquet 数据，并提供分析
数据集、只读查询 API 和可选的 Web 前端；项目不提供实时行情服务或交易建议。

项目重点是数据可靠性和语义边界，而不是只生成指标：

- **分层加工**：通过 ODS、DWD、DWS、ADS 分层，将原始接入、标准化、主题指标和应用数据分开。
- **来源可追溯**：保留原始字段与来源值，并记录文件、哈希、行号和批次等信息。
- **质量与恢复**：对不合规数据进行审计/隔离，支持文件级幂等处理和失败恢复。
- **谨慎处理市场语义**：价格、数量、金额单位及事件含义分别验证；未验证的价格单位不参与依赖它的核心指标。

主要技术包括 Python、PyArrow/Parquet、DuckDB 和 FastAPI，前端为可选的 React/Vite
应用。项目的数据处理范围由 Manifest 明确限定；一次全 Manifest 成功不代表权威的
全市场覆盖，具体已验证范围和限制见下文及 [Day 50 项目复盘](docs/day50_retrospective.md)。

## 数据流程与系统架构

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart TD
    subgraph Inputs["输入与审计"]
        CSV["Level-2 原始 CSV"]
        Manifest["Manifest 与行数基线"]
    end
    subgraph Warehouse["离线数仓"]
        ODS[("ODS 原始数据")]
        DWD["DWD 标准化与质量检查"]
        Quarantine[("隔离数据")]
        DWS["DWS 主题指标"]
        ADS[("ADS 应用数据集")]
    end
    subgraph Serving["查询服务"]
        API["FastAPI 只读 API"]
        Query["DuckDB 查询层"]
    end
    subgraph Frontend["展示层"]
        UI["React 与 TypeScript"]
    end

    CSV -->|"清单和来源审计"| Manifest
    Manifest -->|"按范围接入"| ODS
    ODS -->|"标准化和校验"| DWD
    DWD -->|"有效数据"| DWS
    DWD -->|"不合规记录"| Quarantine
    DWS -->|"发布应用数据"| ADS
    UI -->|"HTTP 请求"| API
    API -->|"有界查询"| Query
    Query -->|"读取分析数据"| ADS
    Query -.->|"配置范围内的事件读取"| DWD
    Query -.->|"读取隔离记录"| Quarantine
```

原始文件按 Manifest 限定范围处理；ODS 保留原始字段和来源血缘，DWD 负责标准化与
质量隔离，DWS/ADS 提供分析和应用数据。API 与前端用于只读查询。更详细的技术栈和
组件关系见[架构图说明](.github/modernize/assessment/engines/facts/architecture-diagram.md)。

本仓库不包含全市场原始数据或运行产物。Manifest 只说明一次运行选择的文件范围，
不证明其覆盖整个市场。

## 环境准备

完整流水线已在 WSL2 Ubuntu 上验证；建议使用 Linux/WSL2，而不是未经验证的
Windows 原生环境。

- Python：`>=3.12,<3.13`；性能实测环境为 Python 3.12.3。
- 依赖：PyArrow、DuckDB、PyYAML、FastAPI 和 Uvicorn；具体约束见
  [pyproject.toml](pyproject.toml)。
- 可选前端：Node.js 20 或更新版本。

在仓库根目录创建环境并安装项目及开发工具：

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -e '.[dev]'
```

## 输入数据与 Manifest

`DATA_ROOT` 应是一个以 `YYYYMMDD` 命名的交易日目录，下面按证券代码分目录，
每只证券包含 `行情.csv`、`逐笔成交.csv` 和 `逐笔委托.csv`。默认 CSV 编码为
GB18030。数据应由用户自行准备；原始数据和生成的运行目录不要纳入 Git。

以下示例先生成文件清单、核对 CSV 表头，再流式统计行数。请把 `DATA_ROOT` 替换为
实际目录。行数统计会读取清单中的所有 CSV，数据量较大时可能耗时很久。

```bash
TRADE_DATE=20261029
DATA_ROOT="/path/to/${TRADE_DATE}"
MANIFEST_DIR="reports/manifest_${TRADE_DATE}"
BASELINE_DIR="reports/baseline_${TRADE_DATE}"

.venv/bin/python -B scripts/audit/build_manifest.py \
  --data-root "$DATA_ROOT" \
  --output-dir "$MANIFEST_DIR"

.venv/bin/python -B scripts/audit/audit_source_headers.py \
  --data-root "$DATA_ROOT" \
  --manifest "$MANIFEST_DIR/file_manifest.csv" \
  --output "$MANIFEST_DIR/source_header_audit.json"

.venv/bin/python -B scripts/audit/count_rows.py \
  --data-root "$DATA_ROOT" \
  --manifest "$MANIFEST_DIR/file_manifest.csv" \
  --encoding gb18030 \
  --output "$BASELINE_DIR/source_row_count.csv"
```

Manifest 工具默认拒绝覆盖已有结果；如需重做，请选用新的输出目录，并先检查旧报告。
确认表头审计通过、行数统计没有失败后，再运行处理流水线。

## 端到端小样本

先以 Manifest 顺序中的一只证券验证 ODS、DWD、质量审计、DWS 和 ADS。输出目录必须
不存在；时间戳用于避免意外覆盖：

```bash
OUTPUT="data/day_sample_${TRADE_DATE}_$(date +%Y%m%d_%H%M%S)"

.venv/bin/python -B scripts/run_day31.py \
  --data-root "$DATA_ROOT" \
  --manifest "$MANIFEST_DIR/file_manifest.csv" \
  --baseline "$BASELINE_DIR/source_row_count.csv" \
  --output "$OUTPUT" \
  --limit-securities 1
```

成功后，运行报告位于 `$OUTPUT/runs/<RUN_ID>/run_report.json`，ADS 位于
`$OUTPUT/runs/<RUN_ID>/ads/`。只有样本验证通过并评估资源后，才考虑以 `--all`
处理 Manifest 全部证券。Day 46 的一次实测处理了 7,696 只证券和 540,424,211 行，
耗时约 11.88 小时、输出约 31.23 GiB；这只是当时 WSL2 环境与该 Manifest 的记录，
不能作为其他数据或机器的耗时、容量保证。详见
[Day 48 性能报告](docs/day48_performance.md)。

需要复用已经完成的 ODS 时，可在 `run_day31.py` 命令中增加 `--ods-root <ODS目录>`；
该模式会校验源文件哈希，不会重新转换 ODS。中断后仅在确认进程已退出、输入与代码
配置均未改变时，才可对同一输出目录使用 `--resume`。恢复规则见
[Day 31 流水线说明](docs/day31_pipeline.md)。

若只需独立接入某交易日 ODS，可使用 `scripts/run_ods_incremental.py`；它要求新的
输出根目录，且恢复必须使用完全相同的请求。详见 [Day 46 流程说明](docs/day46_pipeline.md)。

## 启动只读 API

将 `<RUN_ID>` 替换为成功运行目录名。API 默认只监听本机；不提供身份认证，不要暴露
到公网。

```bash
export ASHARE_API_ADS_DIR="$OUTPUT/runs/<RUN_ID>/ads"
.venv/bin/python -m uvicorn ashare_warehouse.api.main:app \
  --host 127.0.0.1 --port 8000
```

如需在前端日期选择器中提供多个交易日，使用 `ASHARE_API_DAYS_JSON` 为每个交易日
单独配置 ADS 目录，并填写实际的绝对路径：

```bash
export ASHARE_API_DAYS_JSON='{
  "20261029": {
    "ads_dir": "/absolute/path/to/day29/runs/<RUN_ID>/ads",
    "run_root": "/absolute/path/to/day29"
  },
  "20261030": {
    "ads_dir": "/absolute/path/to/day30/runs/<RUN_ID>/ads",
    "parallel_root": "/absolute/path/to/day30",
    "legacy_root": "/absolute/path/to/day30-legacy"
  }
}'
```

配置键是 `YYYYMMDD`，并且必须与对应 ADS 的 `summary.json` 日期一致。`run_root` 用于
`run_day31.py` 产物的逐笔事件查询；并行流水线产物使用 `parallel_root`。每个日期最多
配置一种事件根目录。事件查询需要来源运行目录和校验文件；不配置事件根目录时，该日期
的 ADS 概览仍可用，但逐笔事件接口不可用。若并行请求包含 `legacy_symbols`，还需为该日期
配置对应的 `legacy_root`。多日期模式不能与单日期的 `ASHARE_API_ADS_DIR`、
`ASHARE_API_RUN_ROOT` 或 `ASHARE_API_PARALLEL_ROOT` 同时配置。单日期变量仍向后兼容。

另开终端检查健康状态并访问接口文档：

```bash
curl -fsS http://127.0.0.1:8000/health
```

交互式 API 文档位于 `http://127.0.0.1:8000/docs`。单日期逐笔事件接口还需要配置对应的
`ASHARE_API_RUN_ROOT` 或 `ASHARE_API_PARALLEL_ROOT`；旧批次数据可能还需要配置
`ASHARE_API_LEGACY_ROOT`。接口包括
市场与质量概览、市场时间序列、证券代码搜索、证券详情、证券指标和逐笔事件查询。日期参数使用
`YYYYMMDD`；逐笔请求须指定证券、日期和起止时间，时间区间左闭右开，使用来源序号游标
分页，每页最多 999 行。逐笔响应保留原始值并包含隔离行，价格单位或事件意义未验证时
会保留相应状态，不能直接视为已确认业务事实。

### 可选前端

API 已启动后，在另一个终端运行：

```bash
cd frontend
npm install
npm run dev
```

使用 Vite 输出的本机地址。前端开发服务器将 `/api` 请求代理到本机 API。

## 测试与性能复现

在仓库根目录运行单元测试和静态检查：

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
```

Day 47 的故障注入覆盖损坏/缺失文件、schema 漂移、中断恢复和数据库连接失败，
详见 [故障恢复验证](docs/day47_fault_recovery.md)。API 与 DWD 查询的性能命令及
测量口径见 [性能验证报告](docs/day48_performance.md)。

多日期 API 的定向回归为 `15 passed`；已使用 20261029、20261030 的现有 ADS 输出
验证日期列表、市场概览及逐笔路由。未执行数据转换或全市场重跑。

## 发布与复盘状态

Day 49 的新环境安装和单证券核心流程已验证。Day 50 的回归结果、已知限制及
当时的发布检查状态见 [Day 50 项目复盘](docs/day50_retrospective.md)。之后已在
Node.js 22.24.0、npm 10.9.9 环境运行 `npm ci` 和 `npm run build`，构建通过；
`npm audit` 未报告漏洞。多日期 API 也已完成定向测试和现有样本冒烟验证。

计划内核心功能可视为完成并可进入冻结/发布评审，但这不代表全市场生产级验证完成：
`ALL_MANIFEST_SECURITIES` 仅指指定 Manifest 范围，价格单位仍有未验证项，且当前尚未
创建 `v1.0` 标签。最近的 20261030 并行全量运行记录了 1,123 条隔离行和 1,123 项
审计违规；20261029 运行记录为 1,121 条，均仍需后续处理。

## 数据语义与重要限制

- ODS 保留来源字段和值，物理字段按字符串保存，并记录来源文件、哈希、证券、日期、
  数据类型及批次元数据；原始 CSV 不被修改。
- 价格、数量、金额单位和事件语义必须分别依据配置及证据验证。未验证值不得进入依赖
  这些业务语义的核心指标；不能把某些证券样本中的 `/1000` 推广到其他字段或证券。
- `10000`、`2748800` 等特殊价格保持未解释状态；数量单位不能借用价格单位。
- 缺失值或未验证指标不以零填充。隔离行、未分桶行和未知事件状态需按各主题文档理解。
- `ALL_MANIFEST_SECURITIES` 表示完成了指定 Manifest 范围，不等于权威的全市场覆盖。
- 20261030 并行全量运行报告包含 1,123 条隔离行和 1,123 项审计违规；运行状态成功
  并不代表这些数据质量问题已解决。

## 数据字典与设计文档

- 字段映射：[field_mapping.yaml](configs/schema/field_mapping.yaml)
- 价格单位准入配置：[price_profiles.yaml](configs/schema/price_profiles.yaml)
- ODS 存储结构与血缘：[storage_layout.md](docs/storage_layout.md)
- DWD 行情、成交、委托与质量：[dwd_quotes.md](docs/dwd_quotes.md)、
  [dwd_trades.md](docs/dwd_trades.md)、[dwd_orders.md](docs/dwd_orders.md)、
  [dwd_quality.md](docs/dwd_quality.md)
- 行情、成交、委托与市场指标口径：[quote_metrics.md](docs/quote_metrics.md)、
  [trade_metrics.md](docs/trade_metrics.md)、[order_metrics.md](docs/order_metrics.md)、
  [market_metrics.md](docs/market_metrics.md)、[ads.md](docs/ads.md)
- 查询与运行流程：[duckdb_query.md](docs/duckdb_query.md)、
  [Day 31 流水线](docs/day31_pipeline.md)、[Day 46 流程](docs/day46_pipeline.md)
- 阶段证据：[Day 47 故障恢复](docs/day47_fault_recovery.md)、
  [Day 48 性能验证](docs/day48_performance.md)
