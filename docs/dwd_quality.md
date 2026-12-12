# DWD 质量规则与隔离

Day 22 在单个 DWD Parquet 上运行 `ashare_warehouse.quality.rules.write_quarantine`。
规则来自 `configs/quality/dwd_rules.yaml`，版本随隔离文件记录。当前提供
`required`（非 null、非空字符串）和 `allowed`（值在明确集合内）两类检查。
默认检查原始证券代码、交易日和时间非空，以及 DWD 身份、时间解析状态；
集合竞价、午间休市等合法时段不会按交易阶段过滤。

```python
from ashare_warehouse.quality.rules import load_quality_rules, write_quarantine

rules = load_quality_rules("configs/quality/dwd_rules.yaml")
summary = write_quarantine(
    "path/to/dwd.parquet", "path/to/quarantine.parquet", rules=rules
)
print(summary)
```

输出为新的 Parquet：每条规则违反生成一行，保留该 DWD 行的所有字段及原值，
并增加 `rule_id`、`error_code`、`error_message`、`batch_id` 和 UTC `detected_at`。
一条输入若违反多条规则，会在隔离输出中出现多次；`quarantined_rows` 是去重后的
输入行数，`violations` 是隔离输出行数。`input_rows = valid_rows + quarantined_rows`。
没有异常时仍输出带 schema 的空文件。`source_row_number` 未记录时仍为 null，
可结合 `source_file_id`、`source_record_ordinal` 定位；不会将序号伪装成物理行号。

输入和输出必须位于不同目录；输出已存在时拒绝覆盖。输入血缘、规则字段或配置不
合法时明确失败，临时文件不会作为成功输出发布。原 DWD 保持不变；本阶段**不生成
过滤后的有效数据集**，下游若需要排除异常行，应按来源文件 ID 和记录序号处理，
不得仅依赖隔离文件的行数。

未知枚举、未验证价格或数量单位和特殊价格不会自动判为错误；规则通过不意味着
其业务语义或单位已验证。跨表关联、唯一性、范围审计及全市场批处理尚未实现。
