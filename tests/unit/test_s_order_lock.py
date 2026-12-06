from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from ashare_warehouse.audit.s_order_lock import SOrderScanLock


def run_child(lock_path: Path) -> subprocess.CompletedProcess[str]:
    code = """
import sys
from pathlib import Path
from ashare_warehouse.audit.s_order_lock import SOrderScanLock

lock = SOrderScanLock(Path(sys.argv[1]))

try:
    lock.acquire()
except RuntimeError:
    print("LOCK_BLOCKED")
else:
    print("LOCK_ACQUIRED")
    lock.release()
"""

    return subprocess.run(
        [sys.executable, "-c", code, str(lock_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=10,
    )


def test_second_process_cannot_acquire_held_lock(tmp_path: Path) -> None:
    lock_path = tmp_path / "s_order.lock"

    with SOrderScanLock(lock_path):
        result = run_child(lock_path)

    assert result.returncode == 0
    assert "LOCK_BLOCKED" in result.stdout


def test_lock_can_be_acquired_after_release(tmp_path: Path) -> None:
    lock_path = tmp_path / "s_order.lock"

    with SOrderScanLock(lock_path):
        pass

    result = run_child(lock_path)

    assert result.returncode == 0
    assert "LOCK_ACQUIRED" in result.stdout


def test_lock_can_be_released_repeatedly(tmp_path: Path) -> None:
    lock = SOrderScanLock(tmp_path / "s_order.lock")

    lock.acquire()
    lock.release()
    lock.release()

    assert lock._lock_file is None


def test_same_lock_object_cannot_acquire_twice(tmp_path: Path) -> None:
    lock = SOrderScanLock(tmp_path / "s_order.lock")

    lock.acquire()

    try:
        with pytest.raises(RuntimeError, match="already been acquired"):
            lock.acquire()
    finally:
        lock.release()
