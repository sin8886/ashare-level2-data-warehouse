# DWD 行情标准化

Day 19 提供单个 ODS 行情 Parquet 的流式标准化，不执行全市场批处理。
入口位于 `ashare_warehouse.dwd.quotes`：

- `iter_standardized_quotes` 按批返回 Arrow `RecordBatch`，不写入数据。
- `write_standardized_quotes` 将单个 ODS 文件写为新的 DWD Parquet；输出不得已存在，
  不允许放在源文件目录内，临时文件校验后原子发布。

两个入口都要求调用方传入 `load_ods_schema` 加载的 schema 和
`load_price_profiles` 加载的价格配置。输入 schema、文件级来源和批次元数据不匹配时
明确失败。

## 输出契约

- 保留全部 67 个 ODS 原字段、顺序、字符串原值、字段元数据和空尾列。
- 每行附带证券、市场、来源文件 ID、路径、SHA-256、入库批次、入库时间、
  ODS schema 版本、价格 profile 版本和从 1 开始的 `source_record_ordinal`。
- 原始 `trade_date` 保留为字符串；只有记录身份与文件元数据一致时，
  `trade_date_standard` 才提供日期类型的值。
- 既有 ODS 没有记录 CSV 物理行号。不提供源 CSV 时，`source_row_number` 为 null，
  状态为 `NOT_RECORDED_IN_ODS`；记录序号不是物理行号。
- 可显式传入 `source_csv_path` 和 `source_encoding` 恢复物理行号。处理前流式核对
  CSV 表头、每个字段、行数、文件大小和 SHA-256；核验成功后行号为记录起始物理行，
  状态为 `VERIFIED_FROM_SOURCE`。跨行 CSV 记录不假定“一条记录等于一行”。
  此方式会额外读取源 CSV 一次和 ODS 一次，不会修改源文件。
- `event_time_raw` 保持原值。8 位时间左补零，9 位直接解析为毫秒精度
  `event_time`；`time_parse_status` 分别标记 `VALID`、`EMPTY`、
  `INVALID_FORMAT` 或 `OUT_OF_RANGE`。本阶段不推断时区、交易阶段或生成时间戳。
- 十档买卖价格和数量仍保留原列；每个价格原字段额外生成去掉 `_raw` 后缀的
  标准价格列及对应的 `_unit_status`、`_parse_status`。其他数值候选字段仅解析为
  `*_numeric_unscaled`，不做单位换算，并附有 `*_numeric_parse_status` 和
  `*_numeric_unit_status=UNCONFIRMED`。
  不推断档位零值含义，数量及金额的单位状态仍为 `UNCONFIRMED`，未验证的
  `*_numeric_unscaled` 不能直接参与核心指标。
- 每个价格字段按市场、证券、字段和日期匹配 profile。仅唯一 `VERIFIED`
  规则经准入检查后才生成标准价格；`NO_MATCH`、`UNCONFIRMED`、
  `CONFLICT` 或来源身份不符时，标准价格为 null。身份不符的行保留并标记
  `identity_status=MISMATCH`，不应用价格规则。
- 标准价格使用 `decimal256(76, 18)`，乘以 profile 因子；无法精确表示时
  输出 null 并标记 `PRECISION_EXCEEDED`，不进行静默舍入。空值和非法数值
  分别标记 `EMPTY`、`INVALID`，原值不变。
- 价格单位验证不等于价格业务语义验证；当前所有行的
  `price_semantics_status` 均为 `UNCONFIRMED`，不能据此认定零值或特殊价格
  有效。后续核心指标必须同时检查单位、数值、身份、时间及业务语义状态。

当前价格配置无已验证规则，因而所有标准价格均为空。配置版本和相应配置内容
应随运行记录保存，以支持历史重跑；本模块不验证证据的真实性。
