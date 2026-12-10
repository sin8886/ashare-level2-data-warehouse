"""Integration tests for the streaming CSV reader."""

import hashlib

from ashare_warehouse.ods.reader import open_hashed_csv


def test_gb18030_csv_read_and_hash(tmp_path) -> None:
    content = (
        "万得代码,交易所代码,自然日,备注,\r\n000001.SZ,000001,20261030,测试数据,\r\n"
    ).encode("gb18030")

    source = tmp_path / "sample.csv"
    source.write_bytes(content)

    with open_hashed_csv(source) as (reader, digest):
        rows = list(reader)

    assert rows[0] == ["万得代码", "交易所代码", "自然日", "备注", ""]
    assert rows[1] == ["000001.SZ", "000001", "20261030", "测试数据", ""]
    assert digest.hexdigest() == hashlib.sha256(content).hexdigest()


def test_csv_reader_preserves_quoted_commas(tmp_path) -> None:
    content = ('code,description,\n000001.SZ,"测试,包含逗号",\n').encode("gb18030")

    source = tmp_path / "quoted.csv"
    source.write_bytes(content)

    with open_hashed_csv(source) as (reader, _):
        rows = list(reader)

    assert rows[1] == ["000001.SZ", "测试,包含逗号", ""]


def test_empty_csv_has_correct_digest(tmp_path) -> None:
    content = b""
    source = tmp_path / "empty.csv"
    source.write_bytes(content)

    with open_hashed_csv(source) as (reader, digest):
        rows = list(reader)

    assert rows == []
    assert digest.hexdigest() == hashlib.sha256(content).hexdigest()


def test_csv_reader_tracks_physical_line_numbers(tmp_path) -> None:
    content = (
        'code,description,\n000001.SZ,"第一行内容\n第二行内容",\n000002.SZ,普通记录,\n'
    ).encode("gb18030")

    source = tmp_path / "multiline.csv"
    source.write_bytes(content)

    with open_hashed_csv(source) as (reader, _):
        rows = []
        line_numbers = []

        for row in reader:
            rows.append(row)
            line_numbers.append(reader.line_num)

    assert rows[1] == ["000001.SZ", "第一行内容\n第二行内容", ""]
    assert rows[2] == ["000002.SZ", "普通记录", ""]
    assert line_numbers == [1, 3, 4]
