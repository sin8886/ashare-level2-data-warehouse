from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

from ashare_warehouse.audit.s_order_lock import SOrderScanLock
from ashare_warehouse.audit.s_order_manifest import (
    OrderManifestEntry,
    load_order_manifest,
)
from ashare_warehouse.audit.s_order_repository import SOrderRepository
from ashare_warehouse.audit.s_order_scanner import (
    PARSER_VERSION,
    scan_s_order_file,
)


class SymlinkRejected(ValueError):
    """Raised when a manifest entry points to a symbolic link."""


@dataclass(frozen=True)
class SOrderSchedulerSummary:
    run_id: int
    total_securities: int
    scanned_count: int
    skipped_count: int
    success_count: int
    error_count: int
    missing_count: int
    duration_seconds: float
    status: str


class SOrderScheduler:
    """Run resumable, single-process S-order scans."""

    def __init__(
        self,
        manifest_path: Path,
        data_root: Path,
        trade_date: str,
        db_path: Path,
    ) -> None:
        self.manifest_path = Path(manifest_path)
        self.data_root = Path(data_root)
        self.trade_date = trade_date
        self.db_path = Path(db_path).resolve()
        self.repository = SOrderRepository(self.db_path)
        self.lock_path = self.db_path.with_name(f"{self.db_path.name}.lock")

    def _save_error(
        self,
        entry: OrderManifestEntry,
        error: Exception,
        status: str = "ERROR",
    ) -> None:
        self.repository.save_security_result(
            trade_date=self.trade_date,
            security_code=entry.security_code,
            market=entry.market,
            relative_path=entry.relative_path,
            result=None,
            status=status,
            error_type=type(error).__name__,
            error_message=str(error)[:2000],
            parser_version=PARSER_VERSION,
        )

    def _process_entry(
        self,
        entry: OrderManifestEntry,
        successful_fingerprints: dict[str, tuple[int, int, str]],
    ) -> str:
        """Process one security and return its outcome."""

        if not entry.file_exists:
            self._save_error(
                entry,
                FileNotFoundError(f"Manifest marks file as missing: {entry.relative_path}"),
                status="MISSING",
            )
            return "MISSING"

        if entry.file_path.is_symlink():
            self._save_error(
                entry,
                SymlinkRejected(f"Symbolic links are not allowed: {entry.file_path}"),
            )
            return "ERROR"

        if not entry.file_path.is_file():
            self._save_error(
                entry,
                FileNotFoundError(f"Missing or non-regular file: {entry.file_path}"),
                status="MISSING",
            )
            return "MISSING"

        try:
            before = entry.file_path.stat()

            if before.st_size != entry.file_size_bytes:
                raise ValueError(
                    "File size does not match manifest: "
                    f"manifest={entry.file_size_bytes}, "
                    f"actual={before.st_size}"
                )

            current_fingerprint = (
                before.st_size,
                before.st_mtime_ns,
                PARSER_VERSION,
            )

            previous = successful_fingerprints.get(entry.security_code)

            if previous == current_fingerprint:
                return "SKIPPED"

            result = scan_s_order_file(entry.file_path)

            after = entry.file_path.stat()

            if (
                before.st_size != after.st_size
                or before.st_mtime_ns != after.st_mtime_ns
                or result.file_size_bytes != before.st_size
                or result.file_mtime_ns != before.st_mtime_ns
            ):
                raise RuntimeError("Source file changed during scanning")

            if after.st_size != entry.file_size_bytes:
                raise ValueError("File size changed from manifest during scanning")

        except Exception as exc:
            self._save_error(entry, exc)
            return "ERROR"

        # Database failures must propagate and abort the run.
        self.repository.save_security_result(
            trade_date=self.trade_date,
            security_code=entry.security_code,
            market=entry.market,
            relative_path=entry.relative_path,
            result=result,
            status="SUCCESS",
            parser_version=PARSER_VERSION,
        )

        successful_fingerprints[entry.security_code] = (
            result.file_size_bytes,
            result.file_mtime_ns,
            PARSER_VERSION,
        )

        return "SUCCESS"

    def run(self) -> SOrderSchedulerSummary:
        """Execute one resumable scan run with explicit failure handling."""

        scanned_count = 0
        skipped_count = 0
        success_count = 0
        error_count = 0
        missing_count = 0

        with SOrderScanLock(self.lock_path):
            # Recover unfinished runs only after acquiring the single-instance lock.
            recovered = self.repository.recover_interrupted_runs()

            entries = load_order_manifest(
                manifest_path=self.manifest_path,
                data_root=self.data_root,
                trade_date=self.trade_date,
            )

            run_id = self.repository.create_run(
                trade_date=self.trade_date,
                data_root=str(self.data_root),
                parser_name="csv.reader",
                parser_version=PARSER_VERSION,
                total_securities=len(entries),
            )

            # Start timing after the lock is acquired and the run is created.
            started = time.perf_counter()

            try:
                successful_fingerprints = self.repository.get_successful_fingerprints(
                    self.trade_date
                )

                for entry in entries:
                    outcome = self._process_entry(
                        entry,
                        successful_fingerprints,
                    )

                    if outcome == "SKIPPED":
                        skipped_count += 1
                        continue

                    scanned_count += 1

                    if outcome == "SUCCESS":
                        success_count += 1
                    elif outcome == "MISSING":
                        missing_count += 1
                        error_count += 1
                    else:
                        error_count += 1

                duration = time.perf_counter() - started

                run_status = "FAILED" if error_count > 0 else "SUCCESS"

                notes = (
                    f"Skipped={skipped_count}; Scanned={scanned_count}; Recovered runs={recovered}"
                )

                self.repository.finish_run(
                    run_id=run_id,
                    status=run_status,
                    success_count=success_count,
                    error_count=error_count,
                    duration_seconds=duration,
                    notes=notes,
                )

            except KeyboardInterrupt as exc:
                duration = time.perf_counter() - started

                try:
                    self.repository.finish_run(
                        run_id=run_id,
                        status="INTERRUPTED",
                        success_count=success_count,
                        error_count=error_count,
                        duration_seconds=duration,
                        notes="Interrupted by user",
                    )
                except Exception as finalize_error:
                    exc.add_note(
                        "Failed to persist INTERRUPTED status: "
                        f"{type(finalize_error).__name__}: {finalize_error}"
                    )

                raise

            except Exception as exc:
                duration = time.perf_counter() - started

                try:
                    self.repository.finish_run(
                        run_id=run_id,
                        status="FAILED",
                        success_count=success_count,
                        error_count=error_count + 1,
                        duration_seconds=duration,
                        notes=(f"Unhandled exception: {type(exc).__name__}: {str(exc)[:1000]}"),
                    )
                except Exception as finalize_error:
                    exc.add_note(
                        "Failed to persist FAILED status: "
                        f"{type(finalize_error).__name__}: {finalize_error}"
                    )

                raise

        return SOrderSchedulerSummary(
            run_id=run_id,
            total_securities=len(entries),
            scanned_count=scanned_count,
            skipped_count=skipped_count,
            success_count=success_count,
            error_count=error_count,
            missing_count=missing_count,
            duration_seconds=duration,
            status=run_status,
        )
