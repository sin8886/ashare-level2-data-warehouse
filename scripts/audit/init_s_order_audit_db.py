from __future__ import annotations

import sqlite3
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DB_PATH = PROJECT_ROOT / "reports" / "audit" / "s_order" / "20261030" / "s_order_audit.sqlite3"


SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS scan_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_date TEXT NOT NULL,
    data_root TEXT NOT NULL,
    parser_name TEXT NOT NULL,
    parser_version TEXT NOT NULL,
    status TEXT NOT NULL
        CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'INTERRUPTED')),
    started_at TEXT NOT NULL,
    finished_at TEXT,
    total_securities INTEGER,
    success_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    duration_seconds REAL,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS security_scan_results (
    trade_date TEXT NOT NULL,
    security_code TEXT NOT NULL,
    market TEXT NOT NULL
        CHECK (market IN ('SH', 'SZ')),
    relative_path TEXT NOT NULL,
    file_size_bytes INTEGER,
    file_mtime_ns INTEGER,
    status TEXT NOT NULL
        CHECK (status IN ('SUCCESS', 'ERROR', 'MISSING')),
    rows_scanned INTEGER NOT NULL DEFAULT 0,
    s_count INTEGER NOT NULL DEFAULT 0,
    s_zero_price_qty_count INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    duration_seconds REAL NOT NULL,
    error_type TEXT,
    error_message TEXT,
    parser_version TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (trade_date, security_code)
);

CREATE INDEX IF NOT EXISTS idx_security_scan_status
ON security_scan_results (trade_date, status);

CREATE INDEX IF NOT EXISTS idx_security_scan_market
ON security_scan_results (trade_date, market);

CREATE TABLE IF NOT EXISTS s_time_distribution (
    trade_date TEXT NOT NULL,
    security_code TEXT NOT NULL,
    market TEXT NOT NULL
        CHECK (market IN ('SH', 'SZ')),
    raw_time TEXT NOT NULL,
    record_count INTEGER NOT NULL CHECK (record_count > 0),
    PRIMARY KEY (trade_date, security_code, raw_time),
    FOREIGN KEY (trade_date, security_code)
        REFERENCES security_scan_results (trade_date, security_code)
        ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_s_time_market
ON s_time_distribution (trade_date, market, raw_time);
"""


def main() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(DB_PATH) as conn:
        conn.executescript(SCHEMA)

        tables = conn.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
            ORDER BY name
            """
        ).fetchall()

    print(f"Database: {DB_PATH}")
    print("Tables:")
    for (table_name,) in tables:
        print(f"  - {table_name}")

    print("Database initialization completed.")


if __name__ == "__main__":
    main()
