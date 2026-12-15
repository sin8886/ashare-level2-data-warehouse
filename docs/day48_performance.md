# Day 48 performance validation

## Scope and evidence

No second full-market conversion was run. The full-processing evidence reuses
the successful Day 46 run for 20261029. Its run report, stage notes and event
telemetry remain in the external WSL `data/day46_full_20261029_ext4` output
tree and are not included in this repository; the measured scope and results
needed for review are summarized here.

The run completed successfully for 7,696 securities and 23,088 files, reconciling
540,424,211 input rows in 42,765.131 seconds (11.879 hours), or about 12,637
rows/second and 648 securities/hour. This is the manifest scope, not an
independent claim of complete market coverage.

| Stage | Elapsed seconds | Peak RSS MiB |
| --- | ---: | ---: |
| DWD | 7,991.144 | 583.51 |
| Audit | 18,894.480 | 606.91 |
| Quote | 2,779.426 | 294.89 |
| Trade | 4,017.102 | 403.73 |
| Order | 8,012.367 | 453.57 |
| Market | 119.295 | 235.00 |
| ADS | 407.698 | 1,718.73 |

RSS is the Linux `wait4` peak for an individual child process, not total system
memory. Disk free space was checked at stage starts, not continuously. The
minimum recorded output/temp free space was 908,642,570,240 bytes. The completed
output tree occupied 33,527,739,946 bytes; the ADS directory occupied
458,993,447 bytes. At the later Day 48 measurement, WSL2 reported a 1,007 GB
filesystem with 846 GB available, 16 logical CPUs, 7.6 GiB RAM and 2.0 GiB swap.
The run used Python 3.12.3, PyArrow 26.0.1, DuckDB 2.0.1 and PyYAML 6.0.4.
These are environment observations, not hard capacity guarantees.

The successful run still recorded 1,121 quarantined rows and 1,121 audit
violations. Performance success does not erase these data-quality findings.

## API latency

[`benchmark_api.py`](../scripts/benchmark_api.py) starts a temporary Uvicorn
server bound only to `127.0.0.1` and sends HTTPX requests against the completed
ADS files. Each endpoint had 3 warm-up requests followed by 20 sequential
measured requests. The script uses the project's `httpx` development dependency.

| Endpoint | Rows/items | p50 ms | p95 ms |
| --- | ---: | ---: | ---: |
| Market overview | 2 | 79.609 | 100.164 |
| Market minute timeseries | 673 | 47.680 | 53.452 |
| Security search (`000001`) | 1 | 70.455 | 99.904 |
| Security detail (`000001.SZ`) | 1 record | 75.119 | 90.323 |

The timing includes local TCP, Uvicorn, the API handler, DuckDB query and
response serialization; it excludes external network latency and server
startup. OS cache state was not controlled. It is an endpoint baseline, not a
production SLA.

Reproduce with:

```bash
.venv/bin/python scripts/benchmark_api.py \
  --ads-dir data/day46_full_20261029_ext4/runs/7aa9a8cff6a04cfaa64589d520baafa1/ads \
  --trade-date 20261029 \
  --symbol 000001.SZ \
  --warmups 3 \
  --iterations 20 \
  --output reports/day48_api_20261029_20runs.json
```

Machine-readable result: [`day48_api_20261029_20runs.json`](../reports/day48_api_20261029_20runs.json).

## DWD query performance

The existing [`benchmark_duckdb.py`](../scripts/benchmark_duckdb.py) was run
against the DWD batch for `000001.SZ`, which belongs to the completed
all-manifest run. Each scenario ran once, sequentially, with one DuckDB thread
and a 512 MiB limit. The bounded fetch includes hash verification and Arrow
conversion; scan timing excludes those checks. Cache state was not controlled.

| Dataset | File rows | Full scan ms | 09:30–10:00 rows | Time-filter scan ms | Row groups scanned | Bounded fetch ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `tick_trade` | 149,391 | 25.307 | 31,743 | 4.661 | 5 / 19 | 15.905 |
| `tick_order` | 160,018 | 37.811 | 35,703 | 3.956 | 6 / 20 | 11.459 |

The DWD query results cover one security and its successful task files only;
they do not measure an all-market query. Result files:
[`trade`](../reports/day48_duckdb_trade_20261029_000001_SZ.json) and
[`order`](../reports/day48_duckdb_order_20261029_000001_SZ.json).

Example command:

```bash
DWD_BATCH=data/day46_full_20261029_ext4/attempts/000001.SZ/7aa9a8cff6a04cfaa64589d520baafa1/dwd
.venv/bin/python scripts/benchmark_duckdb.py \
  --batch-root "$DWD_BATCH" \
  --data-type tick_trade \
  --trade-date 20261029 \
  --symbol 000001.SZ \
  --start 09:30:00 \
  --end 10:00:00 \
  --output reports/day48_duckdb_trade_20261029_000001_SZ.json
```

These measurements describe this WSL2 environment and scope only. The plan
defines no numeric latency or throughput threshold; the results establish a
reproducible baseline rather than a pass/fail SLA.
