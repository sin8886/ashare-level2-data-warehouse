from __future__ import annotations

import fcntl
import os
from pathlib import Path
from types import TracebackType


class SOrderScanLock:
    """Prevent multiple S-order scan schedulers from running simultaneously."""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = Path(lock_path)
        self._lock_file = None

    def acquire(self) -> None:
        if self._lock_file is not None:
            raise RuntimeError("Scan lock has already been acquired")

        self.lock_path.parent.mkdir(parents=True, exist_ok=True)

        lock_file = self.lock_path.open("a+", encoding="utf-8")

        try:
            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )
        except BlockingIOError as exc:
            lock_file.close()
            raise RuntimeError(
                f"Another S-order scan is already running: {self.lock_path}"
            ) from exc
        except BaseException:
            lock_file.close()
            raise

        try:
            lock_file.seek(0)
            lock_file.truncate()
            lock_file.write(f"pid={os.getpid()}\n")
            lock_file.flush()
        except BaseException:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            lock_file.close()
            raise

        self._lock_file = lock_file

    def release(self) -> None:
        if self._lock_file is None:
            return

        lock_file = self._lock_file
        self._lock_file = None

        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            lock_file.close()

    def __enter__(self) -> SOrderScanLock:
        self.acquire()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.release()
