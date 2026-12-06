# Day 5 — Level-2 CSV Processing Benchmark

## 1. Test environment

- Python: 3.12.3
- Polars: 2.2.0
- PyArrow: 26.0.1
- CPU: Intel Core i5-13500H, 8 cores / 16 threads
- WSL memory: approximately 7.6 GiB
- Available D: drive space at test time: approximately 512 GB
- Input encoding: GB18030
- Input data: 2026-10-30 Level-2 CSV files
- Raw data policy: read-only

## 2. Full-market input scale

| Dataset | Files | Rows |
|---|---:|---:|
| Market snapshot | 7,710 | 29,606,796 |
| Tick trade | 7,710 | 223,931,606 |
| Tick order | 7,710 | 349,626,924 |
| Total | 23,130 | 603,165,326 |

Total input size: 51,743,776,666 bytes (approximately 48.19 GiB).

All 23,130 files were successfully counted. No file-counting failures occurred.

## 3. Parser validation

- Python csv.reader successfully decoded GB18030 samples.
- Polars read_csv successfully decoded GB18030 samples.
- Python CSV and Polars returned identical headers and field values for the tested sample.
- Polars scan_csv does not support GB18030 in the tested version.
- Polars read_csv_batched is unavailable in Polars 2.2.0.
- The selected streaming conversion path is:

  GB18030 -> Python csv.reader -> row batches -> Polars String DataFrame -> Arrow Table -> PyArrow ParquetWriter.

## 4. Single-file end-to-end batch benchmark

- Input: 111012.SH/逐笔委托.csv
- Input rows: 2,377,134
Input size: approximately 157.04 MiB.

| Batch size | Batches | Elapsed | Throughput | Peak RSS | Parquet size |
|---:|---:|---:|---:|---:|---:|
| 50,000 | 48 | 14.348 s | 165,681 rows/s | 252.25 MiB | 31.35 MiB |
| 100,000 | 24 | 14.127 s | 168,264 rows/s | 313.79 MiB | 31.06 MiB |
| 200,000 | 12 | 13.943 s | 170,486 rows/s | 406.79 MiB | 28.05 MiB |

These are single-run measurements, not repeated statistical benchmarks.

## 5. Two-file sequential vs parallel benchmark

The same two input files were processed:

- 111012.SH/逐笔委托.csv: 2,377,134 rows.
- 159915.SZ/逐笔成交.csv: 740,617 rows.
- Total: 3,117,751 rows.

### Sequential, one process, 50k batch

- Elapsed: 15.971 seconds.
- Throughput: 195,218 rows/s.
- Peak process RSS: 260.45 MiB.
- Row validation: PASS.

### Parallel, two processes, 50k batch

- Elapsed: 15.896 seconds.
- Throughput: 196,135 rows/s.
- Worker peak RSS: 255.43 MiB and 266.84 MiB.
- Peak combined sampled RSS: 618.99 MiB.
- Row validation: PASS.

Parallel throughput improvement over sequential: approximately 0.47%.

### Parallel, two processes, 100k batch

- Elapsed: 15.695 seconds.
- Throughput: 198,650 rows/s.
- Worker peak RSS: 317.34 MiB and 318.19 MiB.
- Peak combined sampled RSS: 702.07 MiB.
- Row validation: PASS.

The 100k parallel run improved throughput by approximately 1.28% over the 50k parallel run, while increasing sampled combined peak RSS by approximately 13.42%.

RSS sampling used a 0.2-second interval. Combined RSS is an approximate sampled peak, not a guaranteed instantaneous maximum.

## 6. Initial runtime decisions

| Parameter | Initial default | Reason |
|---|---|---|
| Encoding | GB18030 | Validated against real input samples |
| Parser | Python csv.reader | Supports streaming GB18030 input |
| Batch size | 50,000 rows | Similar throughput to larger batches with lower memory use |
| Polars schema | All String | Avoid premature type inference and preserve source text |
| Parquet compression | ZSTD | Successfully tested |
| Row group size | 50,000 rows | Aligned with selected batch size |
| Worker count | 1 | Two processes showed no meaningful speedup in the tested workload |

## 7. Limitations and unresolved questions

1. Performance measurements are mostly single-run observations. Repeat tests are needed for stable estimates.
2. Only representative large files were used for end-to-end conversion benchmarks.
3. The full 48.19 GiB dataset has not been converted to Parquet.
4. The combined RSS measurement is sampled and may miss short-lived peaks.
5. Disk I/O, CPU utilization and memory bandwidth have not been independently profiled.
6. A hard production memory limit has not yet been established.
7. Full-market schema consistency and business semantics still require validation.

## 8. Day 5 conclusion

The GB18030 streaming conversion path has passed representative single-file and two-file tests, including Parquet output row-count validation.

The initial default is a single process with a 50,000-row batch.

This is a conservative benchmark-based configuration, not yet a full-market production capacity guarantee.

Full ODS ingestion remains gated on the completion of the Day 1-5 acceptance checks.
