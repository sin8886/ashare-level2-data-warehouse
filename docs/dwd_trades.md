# DWD 逐笔成交标准化

Day 20 提供单个 ODS 逐笔成交 Parquet 的流式标准化，不执行全市场批处理。
`ashare_warehouse.dwd.trades.iter_standardized_trades` 按批返回 Arrow RecordBatch；
`write_standardized_trades` 写入新的 DWD Parquet，核对行数和 schema 后原子发布，
不覆盖已有文件或在 ODS 来源目录内写入。两个接口均使用 Day 19 的 ODS schema、
价格 profile、解析与来源校验；输入或来源不合法时抛出 `QuoteStandardizationError`
或 `PriceProfileError`。

## 字段与安全边界

- 13 个 ODS 原字段、顺序及原值全部保留，包括成交编号、成交代码、委托代码、
  `bs_flag`、买卖委托引用和空尾列；输入的每条记录按原顺序输出，不执行去重。
- 重复候选仅比较**同一输入文件内全部原字段及原值**：首次出现标记
  `RAW_EXACT_FIRST_OBSERVED`，后续完全相同的记录标记
  `RAW_EXACT_REPEAT_CANDIDATE`。候选不是已确认的业务重复，首次出现也不代表
  唯一，所有记录均保留。时间、价格或成交编号相同都不能单独作为删除依据。
  `source_file_id` 和 `source_record_ordinal` 标识输入文件内的位置，不是跨文件
  业务主键。候选检测使用临时 SQLite 文件，处理期间需要额外本地磁盘空间，
  正常结束或异常退出时清理；进程被强制终止时临时文件可能需要人工清理。
- `trade_direction_source=bs_flag` 表示原始方向候选字段，不表示其语义已验证。
  `trade_direction` 始终为空，非空标记状态为 `UNCONFIRMED`，空标记为 `EMPTY`；
  原始 `trade_code`、`order_code` 和 `bs_flag` 不被解释为成交或撤单。
- 保留来源文件 ID、路径、SHA-256、批次、入库时间、ODS schema 版本、profile
  版本和源记录序号。ODS 不含物理行号时标记 `NOT_RECORDED_IN_ODS`；
  显式提供源 CSV 和编码后，逐条核验所有字段、大小和 SHA-256，才能恢复记录
  起始物理行。核验会完整读取指定的单个 CSV 和 ODS。
- 证券和交易日须与 ODS 文件元数据一致才标记 `identity_status=VALID`；
  时间保留原值并解析为毫秒时间，非法值有独立状态，不推断交易阶段。
- `trade_price_raw` 只在证券、市场、字段、日期均匹配唯一已验证 profile 且
  身份一致时生成 `trade_price`。未命中、未验证、冲突或身份不匹配均不输出
  标准价格。价格 profile 不会跨行情和逐笔成交匹配；当前配置没有已验证规则。
- 数量只提供 `trade_quantity_numeric_unscaled` 及解析状态，单位仍为
  `UNCONFIRMED`；价格业务语义和事件语义也均未确认。下游核心指标必须检查
  单位、数值、身份、时间及业务语义，不能直接使用未验证字段。

方向映射、撤单语义、引用关联及业务唯一键需要独立证据；本模块不推断这些
规则，也不验证 profile 引用证据的真实性。
