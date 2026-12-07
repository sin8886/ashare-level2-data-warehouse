# ODS Data Contract

## 1. Purpose

The ODS layer preserves the original A-share Level-2 CSV data in
Parquet format while maintaining source lineage, ingestion metadata,
and reproducibility.

The original CSV files are immutable and must never be modified.

## 2. Source Dataset

- Trading date: 2026-10-30
- Securities: 7,710
- CSV files: 23,130
- Data categories:
  - market_snapshot
  - tick_trade
  - tick_order
- Approximate source size: 48.19 GiB
- Encoding: GB18030

## 3. Data Preservation Rules

1. Preserve all original CSV columns.
2. Preserve original column order and column names.
3. Preserve the trailing empty column when present.
4. Store every source field as String in ODS.
5. Do not infer numeric types or enum semantics.
6. Do not normalize timestamps in ODS.
7. Do not silently discard malformed records.
8. Keep the original CSV files read-only.

## 4. Storage Layout

One source CSV produces one ODS Parquet file.

data/
  ods/
    trade_date=20261030/
      market_snapshot/
      tick_trade/
      tick_order/

Security code is stored in file-level metadata and the output filename.
It is not used as a Hive partition.

Different securities are not merged into the same ODS file.

## 5. Parquet Settings

- Format: Parquet
- Compression: ZSTD
- Row group size: 50,000 rows
- CSV batch size: 50,000 rows
- Default workers: 1
- All source columns: String

## 6. File-Level Metadata

Each ODS Parquet file must contain:

- trade_date
- security_code
- data_type
- source_file_id
- source_file_path
- source_sha256
- batch_id
- schema_version
- ingestion_timestamp

These attributes are file-level metadata because each output file
corresponds to exactly one source CSV.

## 7. Ingestion Batch Metadata

The ingestion batch record must contain:

- batch_id
- start_time
- end_time
- status
- total_files
- successful_files
- failed_files
- total_rows
- error_summary

## 8. Source File Metadata

The source file record must contain:

- source_file_id
- batch_id
- source_file_path
- source_file_size_bytes
- source_sha256
- trade_date
- security_code
- data_type
- ods_file_path
- row_count
- column_count
- schema_version
- status
- error_message

## 9. Integrity and Idempotency

1. Calculate SHA-256 while streaming the source CSV.
2. Do not perform an additional full-file read solely for hashing.
3. Use source path, source SHA-256, and schema version to identify
   an ingestion version.
4. Never overwrite an existing successfully published ODS file.
5. Write to a temporary file first.
6. Validate the temporary Parquet file before publication.
7. Publish the completed file atomically.
8. Preserve failed ingestion information for audit and retry.

## 10. Schema Governance

The field mapping configuration is the source of the expected
column layout.

The current field mappings are partially verified.
Unconfirmed units, enum semantics, and field relationships must
remain explicitly unconfirmed.

Schema version: 1.0.0

## 11. Scope Boundary

ODS performs raw-data preservation and ingestion lineage management.

The following responsibilities belong to downstream layers:

- Numeric type conversion
- Unit normalization
- Timestamp normalization
- Business-rule validation
- Trade/order association
- Deduplication based on business semantics
- DWD, DWS, and ADS transformations
