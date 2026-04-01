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
  instrument_id?: string;
  symbol?: string;
  name?: string;
  type?: string;
  exchange?: string;
  currency?: string;
  country?: string;
  sector?: string;
  industry?: string;
  market_cap?: number;
  instrument?: {
    instrument_id?: string;
    symbol?: string;
    exchange?: string;
    [key: string]: unknown;
  };
  instrument_identifiers?: {
    instrument_id?: string;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

export interface SearchResponse {
  source?: string;
  query?: string;
  count?: number;
  results?: SearchSymbolResult[];
}
