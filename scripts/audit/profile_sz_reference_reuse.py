import csv
from collections import Counter
from pathlib import Path

ROOT = Path("/mnt/d/WeGame/202610/20261030/20261030")
SECURITIES = ["159915.SZ", "300970.SZ", "123274.SZ"]
INVALID = {"", "0", " "}

for security in SECURITIES:
    path = ROOT / security / "逐笔成交.csv"
    print(f"\n========== {security} ==========")

    for field in ("叫卖序号", "叫买序号"):
        counts = Counter()

        with path.open("r", encoding="gb18030", newline="") as f:
            for row in csv.DictReader(f):
                value = row[field]
                if value not in INVALID:
                    counts[value] += 1

        distribution = Counter(counts.values())
        repeated = {key: n for key, n in counts.items() if n > 1}

        print(f"\n{field}")
        print(f"不同有效引用编号数: {len(counts):,}")
        print(f"只出现1次的编号数: {distribution[1]:,}")
        print(f"出现多次的编号数: {len(repeated):,}")
        print(f"被引用总次数（多次编号）: {sum(repeated.values()):,}")
        print(f"最大引用次数: {max(counts.values(), default=0):,}")
        print("引用次数分布:", dict(sorted(distribution.items())))
