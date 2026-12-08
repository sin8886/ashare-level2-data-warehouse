"""Tests for the SHA-256 hashing reader."""

import hashlib
import io

import pytest

from ashare_warehouse.ods.reader import HashingRawReader


def test_hashing_reader_reads_and_hashes_all_bytes() -> None:
    content = "A股Level-2数据仓库".encode("gb18030")
    expected_digest = hashlib.sha256(content).hexdigest()
    digest = hashlib.sha256()

    raw = io.BytesIO(content)
    reader = HashingRawReader(raw, digest)
    buffered = io.BufferedReader(reader)

    result = buffered.read()

    assert result == content
    assert digest.hexdigest() == expected_digest


def test_hashing_reader_supports_chunked_reads() -> None:
    content = b"0123456789" * 100
    digest = hashlib.sha256()

    reader = HashingRawReader(io.BytesIO(content), digest)
    buffered = io.BufferedReader(reader, buffer_size=32)

    chunks = []

    while True:
        chunk = buffered.read(17)
        if not chunk:
            break
        chunks.append(chunk)

    assert b"".join(chunks) == content
    assert digest.hexdigest() == hashlib.sha256(content).hexdigest()


def test_hashing_reader_closes_underlying_stream() -> None:
    raw = io.BytesIO(b"test")
    reader = HashingRawReader(raw, hashlib.sha256())

    reader.close()

    assert reader.closed
    assert raw.closed


def test_hashing_reader_rejects_read_after_close() -> None:
    reader = HashingRawReader(io.BytesIO(b"test"), hashlib.sha256())
    reader.close()

    with pytest.raises(ValueError):
        reader.readinto(bytearray(10))
