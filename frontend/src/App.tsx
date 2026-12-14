import { useEffect, useState, type ReactNode } from "react";
import {
  clock,
  count,
  get,
  text,
  type Collection,
  type Detail,
  type EventPage,
  type Metrics,
  type Page,
  type Row,
  type SecurityQuality,
  type Value,
} from "./api";

type Load<T> =
  | { status: "loading" }
  | { status: "error"; message: string }
  | { status: "ready"; data: T };

function message(error: unknown): string {
  return error instanceof Error ? error.message : "发生未知错误";
}

function State({ children }: { children: ReactNode }) {
  return <div className="state">{children}</div>;
}

function PanelTitle({ eyebrow, title, action }: { eyebrow: string; title: string; action?: ReactNode }) {
  return (
    <div className="panel-title">
      <div><div className="eyebrow">{eyebrow}</div><h2>{title}</h2></div>
      {action}
    </div>
  );
}

function DateLabel({ value }: { value: string }) {
  return <>{value.length === 8 ? `${value.slice(0, 4)} / ${value.slice(4, 6)} / ${value.slice(6)}` : value}</>;
}

function Header({ date, dates, onDate, symbol, connection }: {
  date: string; dates: string[]; onDate: (date: string) => void; symbol: string | null;
  connection: Load<string[]>["status"];
}) {
  return (
    <header className="header">
      <a className="brand" href="#" aria-label="返回市场总览">
        <span className="brand-icon">L<span>2</span></span>
        <span><strong>MARKET<span className="accent"> / </span>LAB</strong><small>A-SHARE DATA TERMINAL</small></span>
      </a>
      <nav className="topnav">
        <a className={!symbol ? "active" : ""} href="#">市场总览</a>
        <span className={symbol ? "active" : ""}>证券详情</span>
      </nav>
      <div className="header-right">
        <span className={`environment ${connection === "ready" ? "connected" : connection === "loading" ? "connecting" : "disconnected"}`}><i /> {connection === "ready" ? "数据服务正常" : connection === "loading" ? "正在连接" : "服务不可用"}</span>
        <label className="date-select"><span>交易日期</span>
          <select value={date} onChange={(event) => onDate(event.target.value)} aria-label="交易日期">
            {dates.map((day) => <option value={day} key={day}>{day}</option>)}
          </select>
        </label>
      </div>
    </header>
  );
}

function Metric({ label, value, note, color }: {
  label: string; value: string; note: string; color?: string;
}) {
  return (
    <div className="metric">
      <div className="metric-label">{label}<span>↗</span></div>
      <div className={`metric-value ${color ?? ""}`}>{value}</div>
      <div className="metric-note">{note}</div>
    </div>
  );
}

function numeric(value: Value | undefined): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null;
}

function seconds(value: Value | undefined): number | null {
  if (typeof value !== "string") return null;
  const parts = value.split(":").map(Number);
  return parts.length >= 2 && parts.every(Number.isFinite) ? parts[0] * 3600 + parts[1] * 60 + (parts[2] ?? 0) : null;
}

function BarChart({ rows, field, timeField }: { rows: Row[]; field: string; timeField: string }) {
  const points = rows
    .map((row) => ({ time: seconds(row[timeField]), value: numeric(row[field]), label: clock(row[timeField]) }))
    .filter((point): point is { time: number; value: number; label: string } =>
      point.time !== null && point.value !== null && point.value >= 0);
  if (!points.length) return <State>该时间范围没有可展示的记录。</State>;
  const max = Math.max(1, ...points.map((point) => point.value));
  const minTime = Math.min(...points.map((point) => point.time));
  const maxTime = Math.max(...points.map((point) => point.time));
  const span = Math.max(1, maxTime - minTime);
  return (
    <div className="chart-wrap">
      <div className="chart-max">{count(max)} <span>记录</span></div>
      <svg className="chart" viewBox="0 0 760 170" role="img" aria-label="按时间分布的原始记录数" preserveAspectRatio="none">
        {[0, 1, 2, 3].map((line) => <line key={line} x1="0" x2="760" y1={line * 50 + 10} y2={line * 50 + 10} className="gridline" />)}
        {points.map((point, index) => {
          const x = ((point.time - minTime) / span) * 750;
          const height = Math.max(1, (point.value / max) * 145);
          return <rect key={`${point.time}-${index}`} x={x} y={160 - height} width="4" height={height} rx="1" className="bar">
            <title>{point.label} · {count(point.value)} 条原始记录</title>
          </rect>;
        })}
      </svg>
      <div className="chart-axis"><span>{points[0].label}</span><span>{points[points.length - 1].label}</span></div>
    </div>
  );
}

function SecuritySearch({ date }: { date: string }) {
  const [query, setQuery] = useState("");
  const [offset, setOffset] = useState(0);
  const [state, setState] = useState<Load<Page>>({ status: "loading" });
  useEffect(() => {
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      setState({ status: "loading" });
      get<Page>("/api/securities/search", { trade_date: date, q: query, limit: 8, offset }, controller.signal)
        .then((data) => setState({ status: "ready", data }))
        .catch((error: unknown) => { if (!controller.signal.aborted) setState({ status: "error", message: message(error) }); });
    }, 200);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [date, query, offset]);
  return (
    <section className="panel search-panel">
      <PanelTitle eyebrow="SECURITIES" title="证券检索" action={<span className="muted small">按代码搜索</span>} />
      <div className="searchbox"><span>⌕</span><input value={query} maxLength={16} placeholder="输入代码，如 600818" onChange={(event) => { setOffset(0); setQuery(event.target.value); }} /></div>
      {state.status === "loading" && <State>正在加载证券…</State>}
      {state.status === "error" && <State>加载失败：{state.message}</State>}
      {state.status === "ready" && (
        <>
          {state.data.items.length === 0 ? <State>没有匹配的证券。</State> : (
            <div className="security-list">
              {state.data.items.map((row) => (
                <a className="security-row" key={text(row.symbol)} href={`#${encodeURIComponent(text(row.symbol))}`}>
                  <span className="market-badge">{text(row.market)}</span>
                  <span className="security-id"><strong>{text(row.symbol)}</strong><small>证券 · 数据详情</small></span>
                  <span className="security-volume">{count(row.quote_raw_records)}<small>行情记录</small></span>
                  <span className="chevron">↗</span>
                </a>
              ))}
            </div>
          )}
          <div className="pagination">
            <span>按证券代码排序</span>
            <div><button disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - 8))}>上一页</button>
              <button disabled={!state.data.has_more} onClick={() => setOffset(offset + 8)}>下一页</button></div>
          </div>
        </>
      )}
    </section>
  );
}

function Market({ date }: { date: string }) {
  const [state, setState] = useState<Load<[Collection, Collection, Collection]>>({ status: "loading" });
  const [market, setMarket] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    setState({ status: "loading" });
    Promise.all([
      get<Collection>("/api/market/overview", { trade_date: date }, controller.signal),
      get<Collection>("/api/market/timeseries", { trade_date: date }, controller.signal),
      get<Collection>("/api/quality/overview", { trade_date: date }, controller.signal),
    ]).then((data) => {
      setState({ status: "ready", data });
      setMarket(typeof data[0].items[0]?.market === "string" ? data[0].items[0].market : "");
    }).catch((error: unknown) => { if (!controller.signal.aborted) setState({ status: "error", message: message(error) }); });
    return () => controller.abort();
  }, [date]);
  if (state.status === "loading") return <State>正在读取市场数据…</State>;
  if (state.status === "error") return <State>市场数据不可用：{state.message}</State>;
  const [overview, timeseries, quality] = state.data;
  if (!overview.items.length) return <State>该日期没有已发布的市场数据。</State>;
  const total = (field: string): number | null => {
    const values = overview.items.map((row) => numeric(row[field]));
    return values.some((value) => value === null)
      ? null
      : values.reduce<number>((sum, value) => sum + (value ?? 0), 0);
  };
  const chartRows = timeseries.items.filter((row) => row.market === market);
  return (
    <>
      <div className="page-heading">
        <div><div className="eyebrow">MARKET INTELLIGENCE <span className="divider">/</span> OVERVIEW</div><h1>市场总览<span className="heading-dot">.</span></h1><p>从覆盖到活跃度，查看已发布数据的真实状态。</p></div>
        <div className="asof"><span>交易日期</span><strong><DateLabel value={date} /></strong></div>
      </div>
      <div className="scope-banner"><span className="scope-icon">i</span><span><strong>清单范围视图</strong>　数据仅覆盖本次 Manifest，不代表全市场。原始记录数不等于已确认成交笔数。</span><span className="scope-tag">{overview.scope.scope_label}</span></div>
      <div className="metric-grid">
        <Metric label="清单证券" value={count(total("expected_symbols"))} note="本次已发布范围" color="white" />
        <Metric label="行情原始记录" value={count(total("quote_raw_records"))} note="仅含可分桶记录" />
        <Metric label="逐笔成交原始记录" value={count(total("trade_raw_records"))} note="不是已确认成交笔数" />
        <Metric label="逐笔委托原始记录" value={count(total("order_raw_records"))} note="仅含可分桶记录" />
      </div>
      <div className="dashboard-grid">
        <div className="main-column">
          <section className="panel chart-panel">
            <PanelTitle eyebrow="INTRADAY ACTIVITY" title="日内记录分布" action={<div className="segmented">{overview.items.map((row) => <button key={text(row.market)} className={market === row.market ? "selected" : ""} onClick={() => setMarket(text(row.market))}>{text(row.market)}</button>)}</div>} />
            <div className="chart-subtitle"><span className="legend-dot" /> 逐笔成交原始记录 / 分钟 <span>不代表已确认成交</span></div>
            <BarChart rows={chartRows} field="trade_raw_records" timeField="minute_start" />
            {timeseries.truncated && <div className="warning">市场时间序列结果已截断。</div>}
          </section>
          <section className="panel">
            <PanelTitle eyebrow="INPUT COVERAGE" title="市场数据覆盖" />
            <div className="table-scroll"><table><thead><tr><th>市场</th><th>证券数</th><th>行情输入</th><th>成交输入</th><th>委托输入</th><th>未分桶记录</th></tr></thead>
              <tbody>{overview.items.map((row) => <tr key={text(row.market)}><td><span className="market-badge">{text(row.market)}</span></td><td>{count(row.expected_symbols)}</td><td>{count(row.quote_input_symbols)}</td><td>{count(row.trade_input_symbols)}</td><td>{count(row.order_input_symbols)}</td><td>{count(numeric(row.quote_unbucketed_records) === null || numeric(row.trade_unbucketed_records) === null || numeric(row.order_unbucketed_records) === null ? null : Number(row.quote_unbucketed_records) + Number(row.trade_unbucketed_records) + Number(row.order_unbucketed_records))}</td></tr>)}</tbody>
            </table></div>
          </section>
        </div>
        <div className="side-column">
          <SecuritySearch date={date} />
          <section className="panel">
            <PanelTitle eyebrow="DATA QUALITY" title="数据质量状态" action={<span className="status-tag">ADS</span>} />
            {quality.items.length === 0 ? <State>暂无质量记录。</State> : quality.items.map((row, index) => (
              <div className="quality-row" key={`${text(row.market)}-${text(row.topic)}-${index}`}>
                <div><strong>{text(row.market)} <span className="topic">{text(row.topic)}</span></strong><small>{text(row.input_status)} · {count(row.securities)} 证券</small></div>
                <div className="quality-count">{count(row.quarantined_rows)}<small>隔离记录</small></div>
              </div>
            ))}
            <div className="quality-foot">未知事件语义和单位不会被自动验证。</div>
          </section>
        </div>
      </div>
    </>
  );
}

function StatusValue({ value, status, unit, unitRequired = false }: { value: Value | undefined; status: Value | undefined; unit: Value | undefined; unitRequired?: boolean }) {
  const hasUnit = typeof unit === "string" && unit.trim() !== "";
  const approved = (status === "OK" || status === "OK_OBSERVED") && (!unitRequired || hasUnit);
  return <div><strong>{approved && value != null ? text(value) : "—"}</strong><small>{text(status)}{approved && unit ? ` · ${text(unit)}` : ""}</small></div>;
}

function EventTable({ date, symbol, start, end }: { date: string; symbol: string; start: string; end: string }) {
  const [kind, setKind] = useState<"trades" | "orders" | null>(null);
  const [cursor, setCursor] = useState(0);
  const [history, setHistory] = useState<number[]>([]);
  const [state, setState] = useState<Load<EventPage> | null>(null);
  useEffect(() => { setKind(null); setCursor(0); setHistory([]); setState(null); }, [date, symbol, start, end]);
  useEffect(() => {
    if (!kind) return;
    const controller = new AbortController();
    setState({ status: "loading" });
    get<EventPage>(`/api/events/${kind}`, { symbol, trade_date: date, start, end, limit: 20, after: cursor }, controller.signal)
      .then((data) => setState({ status: "ready", data }))
      .catch((error: unknown) => { if (!controller.signal.aborted) setState({ status: "error", message: message(error) }); });
    return () => controller.abort();
  }, [kind, cursor, symbol, date, start, end]);
  const select = (value: "trades" | "orders") => { setCursor(0); setHistory([]); setKind(value); };
  return <section className="panel event-panel">
    <PanelTitle eyebrow="RAW EVENTS" title="逐笔原始记录" action={<div className="segmented"><button className={kind === "trades" ? "selected" : ""} onClick={() => select("trades")}>逐笔成交</button><button className={kind === "orders" ? "selected" : ""} onClick={() => select("orders")}>逐笔委托</button></div>} />
    <p className="panel-description">按证券、日期和时间范围读取；包含隔离行。价格和数量为原始值，单位及事件语义可能未验证。</p>
    {!state && <State>选择记录类型后加载。</State>}
    {state?.status === "loading" && <State>正在读取逐笔记录…</State>}
    {state?.status === "error" && <State>逐笔数据不可用：{state.message}</State>}
    {state?.status === "ready" && <>
      {state.data.items.length === 0 ? <State>该范围没有记录。</State> : <div className="table-scroll"><table><thead><tr><th>来源序号</th><th>时间</th><th>原始价格</th><th>价格状态</th><th>原始数量</th><th>事件语义</th></tr></thead>
        <tbody>{state.data.items.map((row) => <tr key={text(row.source_record_ordinal)}><td>{text(row.source_record_ordinal)}</td><td>{clock(row.event_time)}</td><td>{text(kind === "trades" ? row.trade_price_raw : row.order_price_raw)}</td><td>{text(kind === "trades" ? row.trade_price_unit_status : row.order_price_unit_status)}</td><td>{text(kind === "trades" ? row.trade_quantity_raw : row.order_quantity_raw)}</td><td>{text(row.event_semantics_status)}</td></tr>)}</tbody></table></div>}
      <div className="pagination"><span>按来源序号排序</span><div><button disabled={!history.length} onClick={() => { setCursor(history[history.length - 1]); setHistory(history.slice(0, -1)); }}>上一页</button><button disabled={state.data.next_cursor === null} onClick={() => { if (state.data.next_cursor !== null) { setHistory([...history, cursor]); setCursor(state.data.next_cursor); } }}>下一页</button></div></div>
    </>}
  </section>;
}

function Security({ date, symbol }: { date: string; symbol: string }) {
  const [range, setRange] = useState<[string, string]>(["09:30:00", "15:00:00"]);
  const [state, setState] = useState<Load<[Detail, Metrics, SecurityQuality]>>({ status: "loading" });
  useEffect(() => {
    const controller = new AbortController();
    setState({ status: "loading" });
    Promise.all([
      get<Detail>(`/api/securities/${encodeURIComponent(symbol)}/detail`, { trade_date: date }, controller.signal),
      get<Metrics>(`/api/securities/${encodeURIComponent(symbol)}/metrics`, { trade_date: date, start: range[0], end: range[1], limit: 5000 }, controller.signal),
      get<SecurityQuality>(`/api/securities/${encodeURIComponent(symbol)}/quality`, { trade_date: date }, controller.signal),
    ]).then((data) => setState({ status: "ready", data }))
      .catch((error: unknown) => { if (!controller.signal.aborted) setState({ status: "error", message: message(error) }); });
    return () => controller.abort();
  }, [date, symbol, range]);
  if (state.status === "loading") return <State>正在读取证券数据…</State>;
  if (state.status === "error") return <State>证券数据不可用：{state.message}</State>;
  const [detail, metrics, quality] = state.data;
  if (!detail.data) return <State>该证券在当前日期没有已发布的数据。<br /><a className="accent" href="#">返回市场总览</a></State>;
  const row = detail.data;
  const book = metrics.book.items.at(-1);
  const truncated = [metrics.activity, metrics.book, metrics.trades, metrics.orders].some((item) => item.truncated);
  return <>
    <div className="breadcrumb"><a href="#">市场总览</a><span>/</span><span>证券详情</span></div>
    <div className="page-heading security-heading"><div><div className="eyebrow">SECURITY / DETAIL</div><h1>{symbol}<span className="heading-dot">.</span></h1><p>证券日内数据与已验证指标状态</p></div><div className="asof"><span>交易日期</span><strong><DateLabel value={date} /></strong></div></div>
    <div className="scope-banner"><span className="scope-icon">i</span><span><strong>口径提示</strong>　原始记录不等于已确认事件；未验证的指标保留为空，不推断单位。</span><span className="scope-tag">{detail.scope.scope_label}</span></div>
    <div className="metric-grid">
      <Metric label="行情原始记录" value={count(row.quote_raw_records)} note={`数据状态 · ${text(row.quote_status)}`} />
      <Metric label="逐笔成交原始记录" value={count(row.trade_raw_records)} note={`数据状态 · ${text(row.trade_status)}`} />
      <Metric label="逐笔委托原始记录" value={count(row.order_raw_records)} note={`数据状态 · ${text(row.order_status)}`} />
      <Metric label="未知成交事件" value={count(row.unknown_trade_event_records)} note="未知不等于已确认成交" />
    </div>
    <div className="dashboard-grid">
      <div className="main-column">
        <section className="panel chart-panel">
          <PanelTitle eyebrow="INTRADAY ACTIVITY" title="日内记录分布" action={<div className="segmented">{([["全天", "09:30:00", "15:00:00"], ["上午", "09:30:00", "11:30:00"], ["下午", "13:00:00", "15:00:00"]] as const).map(([name, from, to]) => <button key={name} className={range[0] === from && range[1] === to ? "selected" : ""} onClick={() => setRange([from, to])}>{name}</button>)}</div>} />
          <div className="chart-subtitle"><span className="legend-dot" /> 逐笔成交原始记录 / 分钟 <span>区间左闭右开</span></div>
          <BarChart rows={metrics.activity.items} field="trade_raw_records" timeField="minute_start" />
          {truncated && <div className="warning">结果已截断，缩小时间范围可查看其余记录。</div>}
        </section>
        <EventTable date={date} symbol={symbol} start={range[0]} end={range[1]} />
      </div>
      <div className="side-column">
        <section className="panel">
          <PanelTitle eyebrow="ORDER BOOK" title="盘口快照指标" action={<span className="status-tag">ADS</span>} />
          <p className="panel-description">所选区间已返回的最近一条快照 · {clock(book?.event_time)}{metrics.book.truncated ? "（结果已截断）" : ""}</p>
          {!book ? <State>该范围没有盘口快照。</State> : <div className="book-grid">
            <div className="book-cell"><span>买一价</span><StatusValue value={book.best_bid} status={book.best_bid_status} unit={book.price_unit} unitRequired /></div>
            <div className="book-cell"><span>卖一价</span><StatusValue value={book.best_ask} status={book.best_ask_status} unit={book.price_unit} unitRequired /></div>
            <div className="book-cell"><span>买方深度</span><StatusValue value={book.bid_depth} status={book.bid_depth_status} unit={book.bid_depth_unit} unitRequired /></div>
            <div className="book-cell"><span>卖方深度</span><StatusValue value={book.ask_depth} status={book.ask_depth_status} unit={book.ask_depth_unit} unitRequired /></div>
          </div>}
          {book && ["best_bid_status", "best_ask_status", "bid_depth_status", "ask_depth_status"].every((key) => book[key] === "BOOK_NO_MATCH" || book[key] === "BID_BOOK_NO_MATCH") && <div className="unavailable-note"><span>!</span><div><strong>盘口指标暂不可用</strong><small>当前记录没有匹配到已验证规则；原始价格单位未确认，因此不展示估算值。</small></div></div>}
          <div className="quality-foot">此处展示 ADS 汇总指标，并非逐档盘口。</div>
        </section>
        <section className="panel">
          <PanelTitle eyebrow="DATA QUALITY" title="证券数据质量" action={<span className="status-tag">ADS</span>} />
          {quality.items.length === 0 ? <State>暂无该证券的质量明细。</State> : quality.items.map((row) => (
            <div className="quality-row" key={text(row.topic)}>
              <div><strong>{text(row.topic)}</strong><small>{text(row.input_status)} · 有效 {count(row.eligible_rows)}</small></div>
              <div className="quality-count">{count(row.quarantined_rows)}<small>隔离记录</small></div>
            </div>
          ))}
          <div className="quality-foot">未分类成交事件：{count(row.unknown_trade_event_records)} 条；未验证不代表零。</div>
        </section>
        <section className="panel">
          <PanelTitle eyebrow="DAILY SUMMARY" title="证券日汇总" />
          <div className="summary-row"><span>成交笔数</span><StatusValue value={row.trade_count} status={row.trade_count_status} unit={null} /></div>
          <div className="summary-row"><span>成交数量</span><StatusValue value={row.trade_volume} status={row.trade_volume_status} unit={row.quantity_unit} unitRequired /></div>
          <div className="summary-row"><span>成交金额</span><StatusValue value={row.trade_amount} status={row.trade_amount_status} unit={row.amount_unit} unitRequired /></div>
        </section>
      </div>
    </div>
  </>;
}

export default function App() {
  const [symbol, setSymbol] = useState<string | null>(() => window.location.hash.slice(1) || null);
  const [dates, setDates] = useState<Load<string[]>>({ status: "loading" });
  const [date, setDate] = useState("");
  useEffect(() => {
    const changed = () => setSymbol(window.location.hash.slice(1) || null);
    window.addEventListener("hashchange", changed);
    return () => window.removeEventListener("hashchange", changed);
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    get<{ items: string[] }>("/api/dates", {}, controller.signal).then((data) => {
      setDates({ status: "ready", data: data.items });
      setDate(data.items[0] ?? "");
    }).catch((error: unknown) => { if (!controller.signal.aborted) setDates({ status: "error", message: message(error) }); });
    return () => controller.abort();
  }, []);
  return <div className="app">
    <Header date={date} dates={dates.status === "ready" ? dates.data : []} onDate={setDate} symbol={symbol} connection={dates.status} />
    <main className="content">
      {dates.status === "loading" && <State>正在连接数据服务…</State>}
      {dates.status === "error" && <State>无法连接数据服务：{dates.message}<br />请检查 API 配置和运行状态。</State>}
      {dates.status === "ready" && !date && <State>没有可用交易日期。</State>}
      {dates.status === "ready" && date && (symbol ? <Security date={date} symbol={symbol} /> : <Market date={date} />)}
    </main>
    <footer><span>MARKET / LAB　<span className="footer-line">│</span>　A-SHARE LEVEL-2 DATA WAREHOUSE</span><span>只读视图 · 数据口径以状态字段为准</span></footer>
  </div>;
}
