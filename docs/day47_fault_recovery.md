# Day 47 fault-recovery validation

The fault-injection tests use temporary fixtures only. They do not read or
convert the market-scale raw CSV or ODS datasets.

| Fault | Verified behavior |
| --- | --- |
| Changed/corrupt published output | DWD detects the hash mismatch, reports the affected file and does not overwrite the damaged artifact. |
| Missing ODS file | The missing task is reported; after restoring the input, a retry processes that task while skipping unaffected tasks. |
| ODS physical schema drift | The incompatible file is rejected and localized to its task; other securities can succeed and no DWD output is published for the rejected file. |
| Processing or publication interruption | Interrupted attempts are recorded; a retry resumes/reconciles the task without duplicating or overwriting committed outputs. |
| DuckDB connection failure | Event API returns `503 DATA_UNAVAILABLE`; client resources are released and a subsequent request succeeds. |

Recovery is deliberately fail-closed: a changed committed artifact is never
silently treated as valid or automatically overwritten. Resume checks continue
to require the original run inputs and runtime fingerprint.

Run the focused recovery and API regression suites from the repository root:

```bash
.venv/bin/python -m pytest \
  tests/unit/test_ingestion_service.py \
  tests/unit/test_ods_converter.py \
  tests/unit/test_daily_ods_runner.py \
  tests/unit/test_run_dwd.py \
  tests/unit/test_run_day31.py \
  tests/unit/test_duckdb_client.py \
  tests/unit/test_api.py
```
