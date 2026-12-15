# Architecture Diagram

本文概述 A 股 Level-2 离线数据仓库的批处理、存储、查询服务和前端组件，以及它们之间的主要数据流。

## Application Architecture

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart TD
    subgraph Sources["输入与审计"]
        CSV["Level-2 原始 CSV"]
        Manifest["Manifest 与行数基线"]
    end
    subgraph Batch["离线批处理"]
        ODS[("ODS Parquet")]
        DWD["DWD 标准化与质量检查"]
        Quarantine[("隔离 Parquet")]
        DWS["DWS 主题指标"]
        ADS[("ADS Parquet 与摘要")]
    end
    subgraph QueryService["查询服务"]
        API["FastAPI 只读 API"]
        DuckDB["DuckDB 查询层"]
    end
    subgraph Client["展示层"]
        Frontend["React 与 TypeScript"]
    end

    CSV -->|"清单和来源审计"| Manifest
    Manifest -->|"限定范围接入"| ODS
    ODS -->|"标准化和校验"| DWD
    DWD -->|"有效数据"| DWS
    DWD -->|"不合规记录"| Quarantine
    DWS -->|"发布应用数据"| ADS
    Frontend -->|"HTTP 请求"| API
    API -->|"有界查询"| DuckDB
    DuckDB -->|"读取分析数据"| ADS
    DuckDB -.->|"配置范围内的事件查询"| DWD
    DuckDB -.->|"读取隔离事件"| Quarantine
```

### Technology Stack Summary

| Layer | Technology | Version | Purpose |
|---|---|---|---|
| Ingestion and processing | Python | `>=3.12,<3.13` | Manifest-scoped batch processing |
| Columnar storage | PyArrow and Apache Parquet | PyArrow `>=26.0.1` | ODS, DWD, DWS, ADS, and quarantine datasets |
| Analytical queries | DuckDB | `>=2.0.1,<2.1` | Bounded analytical queries over Parquet |
| Run state | SQLite | Python standard library | Batch state and locking metadata |
| API | FastAPI and Uvicorn | FastAPI `>=0.115,<1`; Uvicorn `>=0.30,<1` | Read-only HTTP endpoints |
| Frontend | React, TypeScript, Vite | React `^19.0.0`; TypeScript `^5.8.3`; Vite `^6.1.0` | Market overview and security detail UI |

### Data Storage & External Services

The warehouse stores source-aligned and analytical datasets as Parquet. JSON summaries describe
published ADS datasets, while SQLite files hold batch state and locks. DuckDB performs bounded
queries over the configured files; the API does not depend on a remote database, message broker,
or external service. Raw CSV inputs are supplied by the user and are not included in the repository.

### Key Architectural Decisions

- Process only an explicit Manifest scope and preserve source lineage rather than assuming full-market coverage.
- Keep invalid rows in separate quarantine outputs and retain raw values when business semantics are unverified.
- Serve explicitly configured outputs through a read-only API; bind locally by default and do not expose it publicly.

## Component Relationships

<!-- mermaid-checked: no \n, no em-dash/en-dash, no {} in labels, subgraphs are id["label"], arrows are -->|"label"|, all subgraphs closed by end, ids unique -->
```mermaid
flowchart LR
    subgraph cPresentation["展示层"]
        cFrontend["React 页面"]
        cApiClient["TypeScript API 客户端"]
    end
    subgraph cService["只读服务层"]
        cRoutes["FastAPI 路由"]
        cWarehouse["Warehouse 数据访问"]
        cDuckDB["DuckDB 查询"]
    end
    subgraph cPipeline["批处理层"]
        cRunner["run_day31 流水线"]
        cODS["ODS 接入"]
        cDWDStage["DWD 与质量审计"]
        cDWS["DWS 指标构建"]
        cADSBuilder["ADS 构建"]
    end
    subgraph cStorage["数据文件"]
        cADS[("ADS Parquet")]
        cDWD[("DWD Parquet")]
        cQuarantine[("隔离 Parquet")]
    end

    cFrontend -->|"调用"| cApiClient
    cApiClient -->|"HTTP JSON"| cRoutes
    cRoutes -->|"校验并委派"| cWarehouse
    cWarehouse -->|"分析数据查询"| cDuckDB
    cDuckDB -->|"读取"| cADS
    cWarehouse -->|"逐笔事件查询"| cDWD
    cWarehouse -->|"隔离状态与事件"| cQuarantine
    cRunner -->|"调度"| cODS
    cODS -->|"原始 Parquet"| cDWDStage
    cDWDStage -->|"标准化数据"| cDWS
    cDWDStage -->|"异常数据"| cQuarantine
    cDWS -->|"主题数据"| cADSBuilder
    cADSBuilder -->|"发布"| cADS
    cDWDStage -->|"发布"| cDWD
```

### Component Inventory

| Component | Layer | Type | Responsibility |
|---|---|---|---|
| React pages | Presentation | Web UI | Display market overview, search, security details, and quality status |
| TypeScript API client | Presentation | HTTP client | Send bounded API requests and parse responses |
| FastAPI routes | Service | REST API | Validate request parameters and expose read-only endpoints |
| Warehouse data access | Service | Data access | Resolve configured dates and read ADS or event data |
| DuckDB query | Service | Query engine | Filter and read analytical Parquet datasets |
| `run_day31.py` | Batch processing | Orchestrator | Run scoped ODS, DWD, audit, DWS, and ADS stages |
| ODS loaders | Batch processing | Ingestion | Convert source CSV files to source-aligned Parquet |
| DWD and quality stages | Batch processing | Standardization and audit | Normalize records and publish quality/quarantine outputs |
| DWS metric builders | Batch processing | Analytics | Build quote, trade, order, and market-level metrics |
| ADS builder | Batch processing | Publication | Publish application datasets and completion summary |
| ADS datasets | Storage | Parquet and JSON | Provide configured read-only application data |
| DWD and quarantine datasets | Storage | Parquet | Preserve standardized events, lineage, and isolated records |
