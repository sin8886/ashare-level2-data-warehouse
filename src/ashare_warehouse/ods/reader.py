"""Streaming CSV reader with simultaneous SHA-256 calculation."""

import csv
import hashlib
import io
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Protocol


class DigestProtocol(Protocol):
    """Interface required by a hashing digest."""

    def update(self, data: bytes) -> None:
        ...

    def hexdigest(self) -> str:
        ...


class HashingRawReader(io.RawIOBase):
    """A readable raw stream that updates a digest."""

    def __init__(
        self,
        raw: io.BufferedIOBase,
        digest: DigestProtocol,
    ) -> None:
        super().__init__()
        self._raw = raw
        self._digest = digest

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: bytearray | memoryview) -> int:
        if self.closed:
            raise ValueError("I/O operation on closed reader")

        data = self._raw.read(len(buffer))

        if not data:
            return 0

        self._digest.update(data)
        buffer[: len(data)] = data
        return len(data)

    def close(self) -> None:
        if not self.closed:
            try:
                self._raw.close()
            finally:
                super().close()


@contextmanager
def open_hashed_csv(
    source_path: Path,
    encoding: str = "gb18030",
) -> Iterator[tuple[csv.reader, DigestProtocol]]:
    """Open a streaming CSV reader and calculate SHA-256 while reading."""

    digest = hashlib.sha256()

    with source_path.open("rb") as raw_file:
        hashing_reader = HashingRawReader(raw_file, digest)
        buffered_reader = io.BufferedReader(hashing_reader)

        with io.TextIOWrapper(
            buffered_reader,
            encoding=encoding,
            newline="",
        ) as text_file:
            yield csv.reader(text_file), digest
