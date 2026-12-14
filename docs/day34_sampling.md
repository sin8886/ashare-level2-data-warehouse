# Day 34：分层抽样和独立核验

## 范围

先按交易所分组，再按每只证券三份源文件的总字节数在交易所内排序，分为小、中、大
三个等人数层。每层根据种子和证券代码的 SHA-256 排名抽取证券；相同输入和种子产生
相同样本。字节大小只是分层依据，不表示证券类型或交易活跃度。

样本来自指定 Day 31 并行运行的 Manifest 范围；不证明 Manifest 覆盖整个市场。
抽样报告记录输入哈希、每层总体和样本、证券及检查点路径。缺少已抽中的检查点时
标记 `INCOMPLETE` 并返回非零，不自动替换样本。抽样只检查检查点是否存在；
后续核验才检查所用文件的内容与哈希。

## 生成样本

以下示例为已完成的 20261030 批次创建独立的新结果目录：

```bash
OUT=$(mktemp -d data/day34_sample_XXXXXXXX)
.venv/bin/python -B scripts/sample_day34.py \
  --manifest reports/manifest/file_manifest.csv \
  --run-root data/day31_parallel_full_20261213 \
  --legacy-root data/day31_full_20261213 \
  --seed day34-v1 --per-stratum 1 \
  --output "$OUT/sample.json"
echo "结果目录: $OUT"
```

使用相同历史批次时，Manifest 的 SHA-256 必须与运行请求一致；也必须指定原始运行的
legacy 根目录。输出文件不能已存在，也不能位于历史批次目录内。若抽样返回非零，
须先处理错误，不应将部分结果解释为成功。

## 核验单只证券

从 `sample.json` 的 `sample` 选取 `symbol` 和 `pipeline_root`。以下示例仅用于说明，
结果路径必须是新文件：

```bash
PIPELINE=data/day31_parallel_full_20261213/shards/0083/pipeline
DATA_ROOT=/mnt/d/WeGame/202610/20261030/20261030
ok=1

for KIND in market_snapshot tick_trade tick_order; do
  .venv/bin/python -B scripts/verify_day34_raw.py \
    --pipeline-root "$PIPELINE" --data-root "$DATA_ROOT" \
    --mapping configs/schema/field_mapping.yaml \
    --symbol 501018.SH --trade-date 20261030 --data-type "$KIND" \
    --sample-size 10 --seed day34-v1 \
    --output "$OUT/501018.SH_${KIND}_raw.json" || { ok=0; break; }
done

if [ "$ok" = 1 ]; then
  .venv/bin/python -B scripts/verify_day34_metrics.py \
    --pipeline-root "$PIPELINE" --config-root configs/schema \
    --symbol 501018.SH --trade-date 20261030 \
    --output "$OUT/501018.SH_metrics.json"
else
  echo "原始行核验失败，停止该证券的后续核验。"
fi
```

原始行核验按固定种子抽取 CSV 记录，逐字段比较原始 CSV、ODS、DWD 和行级血缘，
独立解析原始时间并与 DWD 时间及状态比较，并记录记录序号及 CSV 记录结束物理行号。
读取整个选中源文件以校验 SHA-256 和行数；
不会读取未选证券，也不会将未采样记录的字段标记为已核对。历史 DWD 未记录物理行号
时，报告中物理行号来自本次 CSV 读取，不伪称是历史 DWD 血缘。
如需补充核对已定位的异常记录，可重复指定 `--include-ordinal`；这些记录在随机样本
之外加入，报告中的 `included_ordinals` 明确区分定向抽样，不代替随机样本。

DWS 核验独立从 DWD 和隔离文件复算全部分钟的成交、委托记录计数和分类计数；
检查每个行情快照的血缘、指标空值和状态。仅支持历史配置中的空规则集，并验证相关
配置、DWD、隔离文件和 DWS 文件的哈希；遇到非空规则集明确拒绝，而非猜测语义。
原始行和 DWS 核验期间持有对应证券的 DWD 批次锁；锁被占用时明确失败。
当前价格、数量、金额和事件语义尚未验证，财务指标不可计算；市场聚合不在本工具
核验范围内。输出的 `MATCHED` 仅针对报告明确列出的检查，不能视为完整市场验收。

## 2026-12-14 样本结果

种子 `day34-v1`、每层一只，从 Manifest 的 7,710 只证券中选出六只：
`600818.SH`、`688268.SH`、`688200.SH`、`002122.SZ`、`300795.SZ`、
`000880.SZ`。三类数据各抽取十条，共 180 条原始记录核对一致；同时核对
22,053 条行情快照的血缘、指标空值及状态，复算 1,378 个成交分钟和
1,490 个委托分钟的记录及分类计数，均一致。六只样本无隔离记录。

另定向检查有隔离记录的 `501018.SH`：4,984 条行情快照、239 个成交分钟和
253 个委托分钟核对一致，其中委托含一条隔离记录。该隔离记录来源序号为 1，
另通过 `--include-ordinal 1` 核对其 CSV、ODS、DWD 原始字段和时间，一致。
定向补充不属于上述六只随机样本。相关单元测试 26 项通过。

报告位于 `data/day34_sample_Kdq3mlJR/`：原始行报告记录来源哈希及抽样序号，
DWS 报告记录文件哈希与核验范围。以上结论不代表全市场逐行核验，也不验证
未批准单位的财务指标或市场级聚合。
