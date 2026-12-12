# DWD 逐笔委托标准化

Day 21 提供 `iter_standardized_orders` 和 `write_standardized_orders`，分别流式
读取一个 ODS 委托 Parquet 和写入新的 DWD Parquet。写入前核验来源，输出通过
行数和 schema 校验后发布，不覆盖已有文件或在 ODS 来源目录中写入。

- 11 个 ODS 原字段、顺序及每条记录均保留，包括独立的 `order_id` 和
  `exchange_order_id`、委托类型、委托代码及价格数量原值；不将两种编号强行关联。
- `configs/schema/order_enum_mappings.yaml` 按市场、证券或市场范围、源字段、
  原值及生效日期管理类型与方向映射；`order_type` 和 `order_code` 分别作为类型
  和方向的候选来源。证据必须覆盖相同范围、字段、原值、标准值和日期，仍需人工审核。
  字段分别输出标准值及 `VERIFIED`、`NO_MATCH`、`UNCONFIRMED`、`CONFLICT`、
  `EMPTY` 或 `NOT_EVALUATED_IDENTITY` 状态；只有唯一已验证且身份一致的规则
  生成标准值。当前规则集为空，因此不推断任何类型、方向或撤单。
- 保留来源文件 ID、路径、SHA-256、批次、入库时间、版本及源记录序号；ODS 未记录
  物理行号时标记 `NOT_RECORDED_IN_ODS`。显式提供源 CSV 和编码时，会完整核验
  单个 CSV 和 ODS 的所有字段、大小与 SHA-256，核验通过后恢复 CSV 物理起始行。
- 时间保留原值和解析状态；只有文件和行的证券代码及交易日一致时才应用配置。
  数量仅提供未换算数值与 `UNCONFIRMED` 单位状态。
- `order_price_raw` 必须匹配唯一已验证的 `tick_order` 价格 profile 才能输出
  标准价格。当前无已验证 profile；业务语义始终 `UNCONFIRMED`，不解释 `10000`、
  `2748800` 等特殊值。下游指标必须检查单位、数值、身份、时间及业务语义。

默认配置不包含真实业务映射；证据真实性、方向和撤单规则仍需独立验证。
