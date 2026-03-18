export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue };

export interface ApiResult<T = unknown> {
  ok: boolean;
  status: number;
  data: T;
}

export interface StreamTick {
  symbol?: string;
  price?: number;
  timestamp?: string;
  [key: string]: unknown;
}

export interface SearchSymbolResult {
  symbol?: string;
  name?: string;
  type?: string;
  exchange?: string;
  currency?: string;
  country?: string;
  sector?: string;
  industry?: string;
  market_cap?: number;
  [key: string]: unknown;
}

export interface SearchResponse {
  source?: string;
  query?: string;
  count?: number;
  results?: SearchSymbolResult[];
}
