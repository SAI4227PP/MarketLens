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
