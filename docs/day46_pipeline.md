# Day 46: second-day DWD and cross-day verification

The `20261029` ODS conversion has completed at `data/day45_ods_20261029`. Reuse it;
do not rerun ODS conversion.

## Build the DWD audit baseline

The baseline is derived from the ODS ingestion state and Parquet metadata. It is not
an independent recount of source CSV rows.

```bash
.venv/bin/python -B scripts/build_ods_baseline.py \
  --data-root /mnt/d/WeGame/202610/20261029/20261029 \
  --manifest reports/manifest_20261029/file_manifest.csv \
  --ods-root data/day45_ods_20261029 \
  --output-dir reports/baseline_20261029 \
  --trade-date 20261029
```

The command refuses to overwrite an existing baseline directory. Review its summary
before starting the full pipeline.

## Run DWD, audit, DWS, and ADS

Use a new output root. `--ods-root` selects the completed ODS and skips ODS conversion.

```bash
.venv/bin/python -B scripts/run_day31.py \
  --data-root /mnt/d/WeGame/202610/20261029/20261029 \
  --manifest reports/manifest_20261029/file_manifest.csv \
  --baseline reports/baseline_20261029/source_row_count.csv \
  --ods-root data/day45_ods_20261029 \
  --output data/day46_full_20261029 \
  --all
```

Do not pass `--resume` on the first attempt. If interrupted, wait until the process
has stopped; resume only with the same manifest, baseline, source, code, and
configuration. Even when reusing ODS, the pipeline re-reads each source CSV to verify
its SHA-256 against ODS metadata. This can take substantial I/O time, but does not
convert ODS again.

## Verify the two daily ADS outputs

After the second-day pipeline succeeds, replace `<RUN_ID>` with the successful run
directory under `data/day46_full_20261029/runs/`:

```bash
.venv/bin/python -B scripts/verify_cross_day_ads.py \
  --ads-dir data/day31_parallel_full_20261213/runs/a09b73fbac544c1fabd9a608d9293fac/ads \
  --ads-dir data/day46_full_20261029/runs/<RUN_ID>/ads \
  --output reports/day46_cross_day.json
```

The verifier checks both completion summaries, dataset hashes, and Parquet row counts.
It queries market overview rows separately by trade date and market; it does not sum
values across dates. Price, quantity, and amount unit states remain unchanged and are
not inferred or converted by this workflow.
