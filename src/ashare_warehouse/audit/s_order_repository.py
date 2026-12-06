from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ashare_warehouse.audit.s_order_scanner import SOrderScanResult


class SOrderRepository:
    """Persist S-order audit results and support resumable scans."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

        if not self.db_path.is_file():
            raise FileNotFoundError(f"Audit database not found: {self.db_path}")

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30)
        try:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.execute("PRAGMA busy_timeout = 30000")
            with conn:
                yield conn
        finally:
            conn.close()

    @staticmethod
    def _now() -> datetime:
        return datetime.now(UTC)

    def create_run(
        self,
        trade_date: str,
        data_root: str,
        parser_name: str = "csv.reader",
        parser_version: str = "csv-reader-v1",
        total_securities: int | None = None,
    ) -> int:
        started_at = self._now().isoformat()

        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO scan_runs (
                    trade_date,
                    data_root,
                    parser_name,
                    parser_version,
                    status,
                    started_at,
                    total_securities
                )
                VALUES (?, ?, ?, ?, 'RUNNING', ?, ?)
                """,
                (
                    trade_date,
                    data_root,
                    parser_name,
                    parser_version,
                    started_at,
                    total_securities,
                ),
            )
            return int(cursor.lastrowid)

    def save_security_result(
        self,
        trade_date: str,
        security_code: str,
        market: str,
        relative_path: str,
        result: SOrderScanResult | None,
        status: str,
        error_type: str | None = None,
        error_message: str | None = None,
        parser_version: str = "csv-reader-v1",
    ) -> None:
        if status not in ("SUCCESS", "ERROR", "MISSING"):
            raise ValueError(f"Unsupported scan status: {status}")

        if status == "SUCCESS" and result is None:
            raise ValueError("SUCCESS requires a scan result")

        if status != "SUCCESS" and result is not None:
            raise ValueError("Failed scans must not contain a success result")

        now = self._now()
        duration = result.duration_seconds if result else 0.0
        finished_at = now
        started_at = now - timedelta(seconds=duration)

        file_size = result.file_size_bytes if result else None
        file_mtime = result.file_mtime_ns if result else None
        rows_scanned = result.rows_scanned if result else 0
        s_count = result.s_count if result else 0
        zero_count = result.s_zero_price_qty_count if result else 0

        time_counts = result.s_time_counts if result else {}

        with self._connect() as conn:
            with conn:
                conn.execute(
                    """
                    INSERT INTO security_scan_results (
                        trade_date,
                        security_code,
                        market,
                        relative_path,
                        file_size_bytes,
                        file_mtime_ns,
                        status,
                        rows_scanned,
                        s_count,
                        s_zero_price_qty_count,
                        started_at,
                        finished_at,
                        duration_seconds,
                        error_type,
                        error_message,
                        parser_version,
                        updated_at
                    )
                    VALUES (
                        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                        ?, ?, ?, ?, ?, ?, ?
                    )
                    ON CONFLICT (trade_date, security_code)
                    DO UPDATE SET
                        market = excluded.market,
                        relative_path = excluded.relative_path,
                        file_size_bytes = excluded.file_size_bytes,
                        file_mtime_ns = excluded.file_mtime_ns,
                        status = excluded.status,
                        rows_scanned = excluded.rows_scanned,
                        s_count = excluded.s_count,
                        s_zero_price_qty_count =
                            excluded.s_zero_price_qty_count,
                        started_at = excluded.started_at,
                        finished_at = excluded.finished_at,
                        duration_seconds = excluded.duration_seconds,
                        error_type = excluded.error_type,
                        error_message = excluded.error_message,
                        parser_version = excluded.parser_version,
                        updated_at = excluded.updated_at
                    """,
                    (
                        trade_date,
                        security_code,
                        market,
                        relative_path,
                        file_size,
                        file_mtime,
                        status,
                        rows_scanned,
                        s_count,
                        zero_count,
                        started_at.isoformat(),
                        finished_at.isoformat(),
                        duration,
                        error_type,
                        error_message,
                        parser_version,
                        finished_at.isoformat(),
                    ),
                )

                conn.execute(
                    """
                    DELETE FROM s_time_distribution
                    WHERE trade_date = ? AND security_code = ?
                    """,
                    (trade_date, security_code),
                )

                if status == "SUCCESS":
                    conn.executemany(
                        """
                        INSERT INTO s_time_distribution (
                            trade_date,
                            security_code,
                            market,
                            raw_time,
                            record_count
                        )
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        [
                            (
                                trade_date,
                                security_code,
                                market,
                                raw_time,
                                count,
                            )
                            for raw_time, count in time_counts.items()
                            if count > 0
                        ],
                    )

    def get_successful_fingerprints(
        self,
        trade_date: str,
    ) -> dict[str, tuple[int, int, str]]:
        """Return successful securities and their file fingerprints."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    security_code,
                    file_size_bytes,
                    file_mtime_ns,
                    parser_version
                FROM security_scan_results
                WHERE trade_date = ?
                  AND status = 'SUCCESS'
                  AND file_size_bytes IS NOT NULL
                  AND file_mtime_ns IS NOT NULL
                  AND parser_version IS NOT NULL
                """,
                (trade_date,),
            ).fetchall()

        return {code: (size, mtime, parser_version) for code, size, mtime, parser_version in rows}

    def get_error_codes(self, trade_date: str) -> list[str]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT security_code
                FROM security_scan_results
                WHERE trade_date = ?
                  AND status IN ('ERROR', 'MISSING')
                ORDER BY security_code
                """,
                (trade_date,),
            ).fetchall()

        return [row[0] for row in rows]

    def recover_interrupted_runs(self) -> int:
        """Mark all previously unfinished runs as interrupted."""
        now = self._now()

        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_runs
                SET status = 'INTERRUPTED',
                    finished_at = ?,
                    duration_seconds = MAX(
                        0,
                        (julianday(?) - julianday(started_at)) * 86400
                    ),
                    notes = CASE
                        WHEN notes IS NULL OR notes = ''
                        THEN 'Recovered as interrupted during startup'
                        ELSE notes || '; Recovered as interrupted during startup'
                    END
                WHERE status = 'RUNNING'
                """,
                (now.isoformat(), now.isoformat()),
            )

            return cursor.rowcount

    def finish_run(
        self,
        run_id: int,
        status: str,
        success_count: int,
        error_count: int,
        duration_seconds: float,
        notes: str | None = None,
    ) -> None:
        if status not in ("SUCCESS", "FAILED", "INTERRUPTED"):
            raise ValueError(f"Unsupported run status: {status}")

        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE scan_runs
                SET status = ?,
                    finished_at = ?,
                    success_count = ?,
                    error_count = ?,
                    duration_seconds = ?,
                    notes = ?
                WHERE run_id = ?
                  AND status = 'RUNNING'
                """,
                (
                    status,
                    self._now().isoformat(),
                    success_count,
                    error_count,
                    duration_seconds,
                    notes,
                    run_id,
                ),
            )

            if cursor.rowcount != 1:
                raise ValueError(f"Run {run_id} does not exist or is not RUNNING")
