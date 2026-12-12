# Day 26：盘口快照主题指标

本模块按 **证券 × 交易日 × 来源快照记录** 输出，不按时间去重或聚合。
`configs/schema/price_profiles.yaml` 和 `configs/schema/quote_metric_rules.yaml`
目前没有已验证规则，因此真实数据的核心指标全部为空；**不得将样本 `/1000` 结论或
价格单位推广到其他字段或证券**。各指标都带独立状态，空值不是零。

单证券示例（输出文件必须不存在）：

```bash
OUT="data/dws_day26_$(date +%Y%m%d_%H%M%S)/trade_date=20261030/quote_metrics/000001.SZ.parquet"
python scripts/build_quote_metrics.py \
  --batch-root data/dwd_day23_sample \
  --trade-date 20261030 --symbol 000001.SZ --levels 10 \
  --output "$OUT"
echo "$OUT"
```

输入仅限 Day 23 状态为 `SUCCESS` 的单个行情文件；读取期间持有批次锁，在处理前后
校验 DWD 和隔离文件哈希。输出与 DWD 行数一致；被隔离行仍保留且所有指标状态为
`QUARANTINED`。输出保留来源文件 ID、路径、行序号、批次等，元数据记录输入 DWD 和隔离
Parquet 路径及哈希、两份配置路径及哈希、版本和档位数。可由这些信息回查 DWD 原始字段；
不会覆盖输入、覆盖已有输出或删除重复快照。处理逐批读取，隔离行索引使用系统临时目录；
发布要求输出文件系统支持硬链接。

## 计算与边界

- 买一、卖一必须同时通过价格 Profile、盘口语义证据及 DWD 数值校验；缺失、冲突、未验证、
  版本不符、身份/时间无效或隔离均不计算。逐字段按当前已验证 Profile 因子重算并与 DWD
  标准价格核对，不能只信任 DWD 状态标签。
- 双边可用时，Spread = 卖一 - 买一；Mid = (买一 + 卖一) / 2；Relative Spread = Spread /
  精确 Mid。`CROSSED` 仅记录买一高于卖一的观测，不推断交易时段或认定数据错误。
- Depth 是所选前 N 档（`--levels` 为 1–10）的数量之和；每档价格、数量、档位顺序、单位和
  零值语义均须有对应验证。单侧不同档位单位不一致时该侧为空；两侧单位不一致时不计算
  Imbalance。Imbalance = (买方 Depth - 卖方 Depth) / (买方 Depth + 卖方 Depth)；
  分母为零时为空并标记 `ZERO_DENOMINATOR`。
- 原始价格数值等于 `10000` 或 `2748800`（含等价数字格式）时标记
  `SPECIAL_PRICE_UNCONFIRMED` 并拒绝参与指标，不解释其含义。负价格或负数量不参与计算；
  价格/数量为零按已验证规则分别处理，不默认将空值补零。
- 指标使用 `decimal256(76,18)`，计算结果按 18 位小数、四舍六入五成双舍入；溢出显式置空。
  Mid 非零但舍入为零时，Relative Spread 置空并标记 `MID_ROUNDED_TO_ZERO`。
- 当前 DWD 数量仅有未缩放值和未验证单位；DWS 只有在**独立数量规则**通过验证后才按该规则
  转换，绝不借用价格因子。真实规则必须由具备证据的人员审核，代码不能证明证据真实。

## 验证规则配置

`quote_metric_rules.yaml` 顶层只允许 `rules_version`、`book_rules`、`volume_rules`。
没有命中、未验证或多个规则命中均拒绝准入。规则日期采用有界、闭区间的 `YYYYMMDD`
字符串；`SECURITY` 必须指定对应市场的证券，`MARKET` 的 `symbol` 必须为 null。

- 每条 `book_rules` 必须包含 `market`、`scope`、`symbol`、`effective_from`、
  `effective_to`、`validation_status`、`max_level`、`level_order`、`price_unit`、
  `zero_price`、`zero_volume`、`evidence`。验证通过时，`level_order` 必须是
  `LEVEL_1_BEST`，零值策略必须明确为 `VALID` 或 `MISSING`，价格单位必须明确。
  证据须覆盖指定档数内买卖价格和数量字段的档位/侧别、顺序及零值语义，并支持所声明的
  标准价格单位。
- 每条 `volume_rules` 必须包含相同的市场/证券/日期范围及 `field_name`、
  `validation_status`、`unit`、`scale_factor`、`evidence`。验证通过时单位须明确，
  因子须为正的十进制字符串，分别针对一个 `bid_volume_N_raw` 或 `ask_volume_N_raw`
  字段，不因一档或一侧验证通过而自动推广到其他字段。
- 每个 `evidence` 必须包含 `reference`、`market`、`scope`、`symbol`、
  `effective_from`、`effective_to`、`data_type`、`fields`。数据类型必须是
  `market_snapshot`；市场和证券范围必须与规则相同，证据日期必须覆盖规则日期。
  盘口证据字段必须恰好列出 1 至 `max_level` 档的所有 `bid_price_N_raw`、
  `ask_price_N_raw`、`bid_volume_N_raw`、`ask_volume_N_raw`；数量证据必须恰好列出
  对应一个数量字段。引用及其事实充分性必须人工审核。

规则构造、加载和匹配均校验约束；这是明确的 API 契约，不声称 Python 对象无法被人为绕过。
