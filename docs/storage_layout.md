# ODS Storage Layout

## 1. Purpose

Define the physical storage layout, Parquet schema, compression
configuration, file granularity, and future compaction strategy
for the A-share Level-2 ODS layer.

The design prioritizes:

- Preservation of original source fields and values.
- File-level and future row-level data lineage.
- Reproducible ingestion.
- Efficient analytical access through DuckDB.
- Controlled small-file growth.

This document distinguishes the currently implemented
Source-aligned ODS from the designed but not yet implemented
Compacted ODS.

## 2. Source Data

| Item | Value |
|---|---|
| Trading date | 2026-10-30 |
| Securities | 7,710 |
| Source CSV files | 23,130 |
| Source rows | 603,165,326 |
| Approximate source size | 48.19 GiB |
| Encoding | GB18030 |

Three source datasets are supported:

| Dataset | Expected Columns | Schema Status |
|---|---:|---|
| market_snapshot | 67 | PARTIALLY_VERIFIED |
| tick_trade | 13 | PARTIALLY_VERIFIED |
| tick_order | 11 | PARTIALLY_VERIFIED |

## 3. Source-aligned ODS

### 3.1 Implementation Status

Source-aligned ODS is the currently implemented ODS output.

One source CSV file produces exactly one Parquet file.

The existing output layout is retained:

```text
data/
  ods/
    trade_date=20261030/
      market_snapshot/
        SECURITY_CODE.parquet
      tick_trade/
        SECURITY_CODE.parquet
      tick_order/
        SECURITY_CODE.parquet
```

The trading date and dataset type form the directory
organization. Security code is represented in the filename
and file-level metadata, not as a separate Hive partition.

### 3.2 Preservation Rules

- Preserve all original source columns and their order.
- Preserve original field names through the configured mapping.
- Preserve the trailing structural empty column.
- Store every source field using the STRING physical type.
- Do not infer numeric types or enum semantics.
- Do not normalize timestamps in ODS.
- Do not silently discard malformed records.
- Keep original CSV files read-only.

### 3.3 File-level Lineage

Each Source-aligned Parquet file stores file-level metadata:

- source_file_id
- source_file_path
- source_file_size_bytes
- source_sha256
- security_code
- data_type
- batch_id
- ingestion_timestamp
- row_count
- column_count
- schema_version
- trade_date

The source_file_id is derived from source path,
source SHA-256, and schema version.

These metadata describe the single source CSV represented
by the Parquet file. They are not row-level columns.

## 4. Parquet Schema

Each dataset has an independent schema defined by
configs/schema/field_mapping.yaml.

| Dataset | Field Count | Physical Type |
|---|---:|---|
| market_snapshot | 67 | STRING |
| tick_trade | 13 | STRING |
| tick_order | 11 | STRING |

The field mapping records source name, target name,
source type, semantic status, and source index.

The configured source type may describe a candidate
business type, but the current physical ODS type remains STRING.

Schema versions use MAJOR.MINOR.PATCH format.

No business-semantic conversion is performed in ODS.

## 5. Parquet Configuration

| Parameter | Current Value |
|---|---|
| Format | Apache Parquet |
| Compression | ZSTD |
| CSV batch size | 50,000 rows |
| Row group size | 50,000 rows |
| Default workers | 1 |
| Physical field type | STRING |

These settings follow the existing runtime configuration
and benchmark observations.

The 50,000-row batch size provides similar throughput
to the tested larger batch size with lower memory use.

Two workers showed no meaningful speed improvement
in the tested workload and had higher combined memory use.

## 6. Compacted ODS

### 6.1 Design Status

Compacted ODS is a future derived storage layer.
It is designed in Day 16 but is not implemented yet.

Its purpose is to reduce small-file overhead while retaining
record-level traceability to the original source CSV.

Proposed logical layout:

```text
data/
  ods/
    compacted/
      trade_date=20261030/
        market_snapshot/
        tick_trade/
        tick_order/
```

The existing Source-aligned ODS path must not be migrated
or overwritten as part of this design.

### 6.2 Compaction Principles

- Compact files within the same trading date and dataset.
- Do not mix different dataset schemas.
- Preserve all original source fields and their order.
- Keep original source values as STRING.
- Add a row-level source_file_id to each compacted record.
- Use source_file_id to resolve full source lineage
  through the file-level metadata or manifest.
- Maintain schema version and batch lineage.
- Do not use security_code as a physical partition by default.
- Determine target file sizes through later benchmarks.

A compacted file may contain records from multiple securities
and multiple source CSV files.

Its file-level metadata must describe the compacted output,
not incorrectly claim that it represents one source CSV.

### 6.3 File Size and Small-file Strategy

The current 10-security sample contains 30 Parquet files.

Observed average file sizes:

| Dataset | Total Size | Average File Size |
|---|---:|---:|
| market_snapshot | 2,360,480 bytes | 236,048 bytes |
| tick_trade | 7,275,136 bytes | 727,514 bytes |
| tick_order | 5,325,830 bytes | 532,583 bytes |

These are sample observations, not full-market estimates.

No fixed compacted Parquet target size is established in Day 16.

Target file size, row group behavior, and query performance
must be evaluated through later benchmarks.

## 7. DuckDB Compatibility

ODS Parquet files must be directly readable by DuckDB.

Validation performed on the 10-security Source-aligned sample:

| Dataset | Files | Rows |
|---|---:|---:|
| market_snapshot | 10 | 40,474 |
| tick_trade | 10 | 458,264 |
| tick_order | 10 | 496,394 |
| Total | 30 | 995,132 |

DuckDB 2.0.1 successfully read all three dataset directories
using Parquet glob patterns.

DuckDB row counts matched PyArrow Parquet metadata counts.

All inspected files used ZSTD compression.

## 8. ODS Quality Reconciliation

### 8.1 Purpose

The ODS quality reconciliation process performs read-only,
file-level validation between the existing source row-count
baseline and the available Source-aligned ODS Parquet files.

The reconciliation process uses the existing
`reports/row_count_summary.csv` as its source baseline.

It does not:

- Re-read or rescan the original CSV files.
- Recalculate source file SHA-256 hashes.
- Modify original CSV files.
- Modify or overwrite existing ODS Parquet files.
- Perform data conversion or repair.

### 8.2 Execution

Run the reconciliation command:

```bash
ashare-warehouse ods reconcile \
  --source-report reports/row_count_summary.csv \
  --ods-root data/ods \
  --mapping configs/schema/field_mapping.yaml \
  --schema-version 1.0.0 \
  --output-dir reports/quality
```

### 8.3 Validation Rules

For each source baseline record, the reconciliation process checks:

- Source baseline record validity and supported data type.
- Whether the corresponding ODS Parquet file exists.
- Whether the Parquet file can be read.
- Whether the physical Parquet row count matches the source baseline row count.
- Whether the ODS metadata row count matches the physical row count.
- Whether `security_code`, `data_type`, `trade_date`, and `schema_version` match the expected values.
- Whether required metadata fields such as `source_file_path` and `source_file_id` are present.
- Whether the ODS metadata `source_sha256` has a valid SHA-256 format.
- Whether the physical column count matches the configured schema.
- Whether unexpected or unmatched ODS files exist.

The source baseline does not contain source SHA-256 values.
Therefore, the reconciliation process validates only the format
of the SHA-256 value stored in ODS metadata; it does not
recalculate or compare source hashes.

### 8.4 Reconciliation Statuses

| Status | Description |
|---|---|
| `SUCCESS` | ODS file exists and all applicable checks pass. |
| `SOURCE_FAILED` | Source baseline record indicates an unsuccessful source processing status. |
| `MISSING_ODS` | A source baseline record has no corresponding ODS file. |
| `ROW_COUNT_MISMATCH` | Physical ODS row count differs from the source baseline. |
| `METADATA_MISMATCH` | ODS metadata or schema-related validation fails. |
| `ODS_READ_ERROR` | ODS Parquet file cannot be read or inspected. |
| `ODS_ORPHAN` | An ODS file cannot be matched to a valid source baseline record. |

### 8.5 Output Reports

The reconciliation process generates two audit reports:

- `reports/quality/ods_reconciliation.csv`: File-level reconciliation results.
- `reports/quality/ods_reconciliation_summary.json`: Aggregated reconciliation counts and execution summary.

These reports provide traceable evidence of ODS data quality
without modifying source data or ODS files.

The reconciliation results apply only to the ODS root directory
specified during execution. A partial ODS dataset must not be
interpreted as evidence that the entire market dataset has been
converted successfully.

## 9. Scope Boundaries

Day 16 delivers the storage design document.
Day 17 adds file-level ODS quality reconciliation.

The following are not implemented by this document:

- Compacted ODS generation.
- Row-level source_file_id injection.
- ODS file compaction and target-size tuning.
- Full-market storage and query benchmarks.
- Persistent ingestion failure reports.
- Retry and recovery state machines.
- Downstream DWD, DWS, or ADS storage layouts.

These items must be implemented and verified in their
designated project phases.

## 10. Design Decisions Summary

| Decision | Status |
|---|---|
| Source-aligned ODS, one source CSV per Parquet | Implemented |
| Trade date and dataset directory organization | Implemented |
| STRING physical schema | Implemented |
| ZSTD compression | Implemented |
| 50,000-row batch and row group defaults | Implemented |
| ODS file-level row-count reconciliation | Implemented |
| Compacted ODS logical layout | Designed, not implemented |
| Row-level source_file_id in compacted records | Designed, not implemented |
| Compacted target file size | Deferred to benchmark |
| Full-market compaction performance | Not yet validated |
