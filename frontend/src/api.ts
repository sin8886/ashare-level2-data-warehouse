export type Value = string | number | boolean | null;
export type Row = Record<string, Value>;

export interface Scope {
  trade_date: string;
  available: boolean;
  scope_label: string;
  scope_interpretation: string;
  integrity: string;
}

export interface Collection {
  scope: Scope;
  items: Row[];
  truncated?: boolean;
}

export interface Page extends Collection {
  limit: number;
  offset: number;
  has_more: boolean;
}

export interface Series {
  items: Row[];
  truncated: boolean;
}

export interface Metrics {
  scope: Scope;
  symbol: string;
  activity: Series;
  book: Series;
  trades: Series;
  orders: Series;
}

export interface EventPage extends Collection {
  next_cursor: number | null;
  includes_quarantined_rows: boolean;
}

export interface Detail {
  scope: Scope;
  symbol: string;
  data: Row | null;
}

export interface SecurityQuality extends Collection {
  symbol: string;
}

export async function get<T>(
  path: string,
  params: Record<string, string | number>,
  signal: AbortSignal,
): Promise<T> {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => query.set(key, String(value)));
  const response = await fetch(`${path}?${query.toString()}`, { signal });
  if (!response.ok) {
    let detail = `请求失败 (${response.status})`;
    const body: unknown = await response.json().catch(() => null);
    if (typeof body === "object" && body !== null && "detail" in body) {
      const message = (body as { detail: unknown }).detail;
      if (typeof message === "string") detail = message;
    }
    throw new Error(detail);
  }
  return (await response.json()) as T;
}

export function text(value: Value | undefined): string {
  return value == null || value === "" ? "—" : String(value);
}

export function count(value: Value | undefined): string {
  return typeof value === "number" && Number.isFinite(value)
    ? new Intl.NumberFormat("zh-CN").format(value)
    : "—";
}

export function clock(value: Value | undefined): string {
  return typeof value === "string" ? value.slice(0, 8) : "—";
}
