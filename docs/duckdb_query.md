# Day 25：DuckDB 查询层与扫描基线

DuckDB 直接读取 Day 23 成功发布的 DWD Parquet，不创建数据库文件、不修改 DWD。
先安装项目依赖：

```bash
python -m pip install -e '.[dev]'
```

查询期间持有 Day 23 批次锁，仅使用状态为 `SUCCESS` 的任务；读取前后均验证对应 DWD
和隔离文件的 SHA-256。`RUNNING`、`PREPARED` 和 `FAILED` 不会作为已提交文件读取，
基线报告会列出所选范围内的这些任务。状态库只代表已登记任务，不足以证明清单或全市场覆盖。
已提交文件缺失或校验失败时明确报错，不跳过文件继续报告成功。

## 单证券样本基线

```bash
python scripts/benchmark_duckdb.py \
  --batch-root data/dwd_day23_sample \
  --data-type tick_trade \
  --trade-date 20261030 \
  --symbol 000001.SZ \
  --start 09:30:00 \
  --end 10:00:00 \
  --output reports/duckdb_day25_sample/query_baseline.json
```

输出必须是新文件；已有文件不会覆盖。更换 `--output` 即可重新运行。三次查询依次测量
所选数据集的已提交文件扫描、证券过滤、证券加时间过滤；时间区间是左闭右开。每次保存
`EXPLAIN` 计划、DuckDB JSON 物理剖析、耗时、返回行数、文件数量/体积/Parquet 总行数、
DuckDB 报告的扫描行数、扫描字节、读取字节和 row group 数量。`RECORDED` 仅表示已记录
所选范围；出现未成功的已登记任务时输出 `INCOMPLETE` 并返回非零。

这是每个场景顺序执行一次的基线，未控制冷缓存；校验文件哈希在计时之外但可能预热系统缓存。
DuckDB 的扫描/读取计数是引擎报告值，不等同于操作系统物理磁盘读取量。证券过滤优先按任务
路径选择文件，再对 DWD 的 `symbol` 列过滤；只有单证券时它不一定减少文件扫描。时间过滤
会排除 `event_time` 为空的行，不推断交易时段或价格单位。基线只包含单证券样本，不能代表
全市场或据此断言稳定的性能提升。

## 有界明细查询

```python
from datetime import time
from ashare_warehouse.query.duckdb_client import DuckDBClient

with DuckDBClient("data/dwd_day23_sample") as client:
    rows = client.fetch_events(
        "tick_trade", "20261030", "000001.SZ",
        columns=("symbol", "event_time", "trade_price_raw", "trade_price_unit_status"),
        start=time(9, 30), end=time(10), limit=100,
    )
    print(rows.to_pylist())
```

明细查询必须指定数据集、日期、单证券及字段，最多返回 1000 行，按来源记录序号排序；
来源文件 ID、路径、记录序号、物理行号和批次 ID 自动附加。字段名在 Parquet schema 中
验证，数据值使用参数绑定；无任意 SQL 接口。证券按来源文件和实际 `symbol` 双重过滤，
身份不符的行不会被归入其他证券。

查询返回原 DWD 行，**包含已隔离行**；下游需要仅使用有效行时须按来源文件 ID 和记录序号
排除隔离记录。原始价格不经换算，未知单位和事件语义不能用于核心指标。该层尚不实现
Day 26–30 的聚合或指标，也不能替代后续按清单核实全市场覆盖。
