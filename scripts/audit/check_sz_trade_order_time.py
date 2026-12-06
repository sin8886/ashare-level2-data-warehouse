import csv
from collections import Counter
from pathlib import Path

DATA_ROOT = Path("/mnt/d/WeGame/202610/20261030/20261030")
SECURITIES = ["123274.SZ", "160617.SZ", "164808.SZ"]
TRADE_FILE = "逐笔成交.csv"
ORDER_FILE = "逐笔委托.csv"
INVALID_IDS = {"", "0", " "}


def parse_time(value):
    value = (value or "").strip()
    if not value.isdigit():
        return None
    if len(value) == 8:
        value = value.zfill(9)
    elif len(value) != 9:
        return None

    hour = int(value[0:2])
    minute = int(value[2:4])
    second = int(value[4:6])
    millis = int(value[6:9])

    if hour > 23 or minute > 59 or second > 59:
        return None

    return ((hour * 60 + minute) * 60 + second) * 1000 + millis


def read_csv(path):
    with path.open("r", encoding="gb18030", newline="") as f:
        yield from csv.DictReader(f)


def audit_security(security):
    folder = DATA_ROOT / security
    order_path = folder / ORDER_FILE
    trade_path = folder / TRADE_FILE

    print(f"\n========== {security} ==========")

    order_map = {}
    duplicate_ids = set()
    order_time_invalid = 0

    for row_number, row in enumerate(read_csv(order_path), start=1):
        order_id = row["交易所委托号"]
        if order_id in INVALID_IDS:
            continue

        if order_id in order_map:
            duplicate_ids.add(order_id)
        else:
            order_map[order_id] = {
                "time": parse_time(row["时间"]),
                "row_number": row_number,
                "order_type": row["委托类型"],
                "order_code": row["委托代码"],
            }

        if parse_time(row["时间"]) is None:
            order_time_invalid += 1

    print(f"有效委托编号数: {len(order_map):,}")
    print(f"重复编号值数: {len(duplicate_ids):,}")
    print(f"委托时间解析失败记录数: {order_time_invalid:,}")

    for reference_field in ("叫卖序号", "叫买序号"):
        stats = Counter()
        examples = []

        for trade_row_number, row in enumerate(read_csv(trade_path), start=1):
            reference = row[reference_field]
            if reference in INVALID_IDS:
                continue

            stats["valid_references"] += 1

            if reference not in order_map:
                stats["unmatched"] += 1
                continue

            if reference in duplicate_ids:
                stats["duplicate_order_id_hits"] += 1
                continue

            order = order_map[reference]
            stats["matched_unique"] += 1

            trade_time = parse_time(row["时间"])
            order_time = order["time"]

            if trade_time is None or order_time is None:
                stats["time_parse_failed"] += 1
                continue

            if trade_time > order_time:
                stats["trade_after_order"] += 1
            elif trade_time == order_time:
                stats["trade_equal_order"] += 1
            else:
                stats["trade_before_order"] += 1
                if len(examples) < 5:
                    examples.append({
                        "trade_row": trade_row_number,
                        "reference": reference,
                        "trade_time": row["时间"],
                        "order_time": order_time,
                        "order_row": order["row_number"],
                    })

        print(f"\n引用字段: {reference_field}")
        for key in (
            "valid_references",
            "matched_unique",
            "unmatched",
            "duplicate_order_id_hits",
            "trade_after_order",
            "trade_equal_order",
            "trade_before_order",
            "time_parse_failed",
        ):
            print(f"{key}: {stats[key]:,}")

        if examples:
            print("时间倒挂示例（最多5条）:")
            for example in examples:
                print(example)


if __name__ == "__main__":
    for security in SECURITIES:
        audit_security(security)
