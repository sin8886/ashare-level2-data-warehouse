"""Persistent SQLite state management for ODS file ingestion."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from ashare_warehouse.metadata.models import FileMetadata, FileStatus

DEFAULT_STATE_DB_PATH = Path("data/state/ingestion_state.sqlite3")


class IngestionStateError(RuntimeError):
    """Raised when an ingestion state operation fails."""


class IngestionStateStore:
    """Manage persistent state for individual ODS conversion tasks."""

    def __init__(self, db_path: Path = DEFAULT_STATE_DB_PATH) -> None:
        self.db_path = Path(db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 30000")

        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def initialize(self) -> None:
        """Create the ingestion state table if it does not exist."""
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS ingestion_file_states (
                    task_key TEXT PRIMARY KEY,
                    source_path TEXT NOT NULL,
                    source_size_bytes INTEGER NOT NULL,
                    source_mtime_ns INTEGER NOT NULL,
                    schema_version TEXT NOT NULL,
                    status TEXT NOT NULL,
                    source_file_id TEXT,
                    source_sha256 TEXT,
                    output_path TEXT,
                    row_count INTEGER,
                    error_message TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    CHECK (
                        status IN (
                            'PENDING',
                            'PROCESSING',
                            'SUCCESS',
                            'FAILED',
                            'SKIPPED'
                        )
                    )
                )
                """
            )

    @staticmethod
    def _now() -> str:
        return datetime.now(UTC).isoformat()

    def get(self, task_key: str) -> dict[str, object] | None:
        """Return one task record, or None if it does not exist."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT *
                FROM ingestion_file_states
                WHERE task_key = ?
                """,
                (task_key,),
            ).fetchone()

        return dict(row) if row is not None else None

    def register(
        self,
        *,
        task_key: str,
        source_path: Path,
        source_size_bytes: int,
        source_mtime_ns: int,
        schema_version: str,
    ) -> None:
        """Register a task without overwriting an existing task record."""
        now = self._now()

        normalized_path = str(source_path.resolve())

        with self._connect() as conn:
            existing = conn.execute(
                """
                SELECT source_path, source_size_bytes, source_mtime_ns,
                       schema_version, status
                FROM ingestion_file_states
                WHERE task_key = ?
                """,
                (task_key,),
            ).fetchone()

            if existing is None:
                conn.execute(
                    """
                    INSERT INTO ingestion_file_states (
                        task_key, source_path, source_size_bytes,
                        source_mtime_ns, schema_version, status,
                        created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        task_key,
                        normalized_path,
                        source_size_bytes,
                        source_mtime_ns,
                        schema_version,
                        FileStatus.PENDING.value,
                        now,
                        now,
                    ),
                )
                return

            fingerprint = (
                existing["source_path"],
                existing["source_size_bytes"],
                existing["source_mtime_ns"],
                existing["schema_version"],
            )
            current_fingerprint = (
                normalized_path,
                source_size_bytes,
                source_mtime_ns,
                schema_version,
            )

            if fingerprint != current_fingerprint:
                if existing["status"] == FileStatus.PROCESSING.value:
                    raise IngestionStateError(
                        "Cannot change source fingerprint while task is PROCESSING"
                    )

                conn.execute(
                    """
                    UPDATE ingestion_file_states
                    SET source_path = ?,
                        source_size_bytes = ?,
                        source_mtime_ns = ?,
                        schema_version = ?,
                        status = ?,
                        source_file_id = NULL,
                        source_sha256 = NULL,
                        output_path = NULL,
                        row_count = NULL,
                        error_message = NULL,
                        updated_at = ?
                    WHERE task_key = ?
                    """,
                    (
                        normalized_path,
                        source_size_bytes,
                        source_mtime_ns,
                        schema_version,
                        FileStatus.PENDING.value,
                        now,
                        task_key,
                    ),
                )

    def mark_processing(self, task_key: str) -> None:
        """Move a pending or failed task into processing."""
        self._transition(
            task_key,
            allowed_from={FileStatus.PENDING, FileStatus.FAILED},
            target=FileStatus.PROCESSING,
        )

    def mark_success(self, task_key: str, metadata: FileMetadata) -> None:
        """Persist successful conversion metadata."""
        if metadata.status != FileStatus.SUCCESS:
            raise IngestionStateError("Successful state requires FileMetadata with SUCCESS status")

        with self._connect() as conn:
            task = conn.execute(
                """
                SELECT source_path, source_size_bytes, schema_version
                FROM ingestion_file_states
                WHERE task_key = ?
                """,
                (task_key,),
            ).fetchone()

            if task is None:
                raise IngestionStateError(f"Task {task_key!r} does not exist")

            if str(Path(metadata.source_file_path).resolve()) != task["source_path"]:
                raise IngestionStateError(
                    "Metadata source_file_path does not match registered source_path"
                )

            if metadata.source_file_size_bytes != task["source_size_bytes"]:
                raise IngestionStateError(
                    "Metadata source_file_size_bytes does not match registered source_size_bytes"
                )

            if metadata.schema_version != task["schema_version"]:
                raise IngestionStateError(
                    "Metadata schema_version does not match registered schema_version"
                )

            now = self._now()
            cursor = conn.execute(
                """
                UPDATE ingestion_file_states
                SET
                    status = ?,
                    source_file_id = ?,
                    source_sha256 = ?,
                    output_path = ?,
                    row_count = ?,
                    error_message = NULL,
                    updated_at = ?
                WHERE task_key = ?
                  AND status = ?
                """,
                (
                    FileStatus.SUCCESS.value,
                    metadata.source_file_id,
                    metadata.source_sha256,
                    metadata.ods_file_path,
                    metadata.row_count,
                    now,
                    task_key,
                    FileStatus.PROCESSING.value,
                ),
            )

            if cursor.rowcount != 1:
                raise IngestionStateError(f"Task {task_key!r} is not in PROCESSING state")

    def mark_failed(self, task_key: str, error_message: str) -> None:
        """Persist a conversion failure."""
        if not isinstance(error_message, str) or not error_message.strip():
            raise ValueError("error_message must be a non-empty string")

        self._transition(
            task_key,
            allowed_from={FileStatus.PROCESSING},
            target=FileStatus.FAILED,
            error_message=error_message,
        )

    def _transition(
        self,
        task_key: str,
        *,
        allowed_from: set[FileStatus],
        target: FileStatus,
        error_message: str | None = None,
    ) -> None:
        """Apply a guarded state transition."""
        placeholders = ", ".join("?" for _ in allowed_from)
        allowed_values = tuple(status.value for status in allowed_from)

        with self._connect() as conn:
            cursor = conn.execute(
                f"""
                UPDATE ingestion_file_states
                SET
                    status = ?,
                    error_message = ?,
                    updated_at = ?
                WHERE task_key = ?
                  AND status IN ({placeholders})
                """,
                (
                    target.value,
                    error_message,
                    self._now(),
                    task_key,
                    *allowed_values,
                ),
            )

            if cursor.rowcount != 1:
                raise IngestionStateError(f"Invalid state transition for task {task_key!r}")

    def get_interrupted_tasks(self) -> list[dict[str, object]]:
        """Return tasks left in PROCESSING state after interruption."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT *
                FROM ingestion_file_states
                WHERE status = ?
                ORDER BY created_at, task_key
                """,
                (FileStatus.PROCESSING.value,),
            ).fetchall()

        return [dict(row) for row in rows]

    def recover_interrupted_tasks(self, task_key: str) -> None:
        """Mark one confirmed-abandoned processing task as failed."""
        if not task_key.strip():
            raise ValueError("task_key must not be empty")

        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE ingestion_file_states
                SET
                    status = ?,
                    error_message = ?,
                    updated_at = ?
                WHERE task_key = ? AND status = ?
                """,
                (
                    FileStatus.FAILED.value,
                    "Interrupted before completion; eligible for retry",
                    self._now(),
                    task_key,
                    FileStatus.PROCESSING.value,
                ),
            )

            if cursor.rowcount != 1:
                raise IngestionStateError(f"Task {task_key!r} does not exist or is not PROCESSING")
