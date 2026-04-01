export const APP_WS_MAX_REQ_ID_LEN = 128;
export const APP_WS_MAX_COMMAND_LEN = 64;
export const APP_WS_MAX_OUTBOUND_FRAME_BYTES = 256 * 1024;
export const APP_WS_MAX_INBOUND_FRAME_BYTES = 1024 * 1024;

export interface AppWSFrame {
  m: string;
  p: unknown;
}

export interface AppWSErrorPayload {
  code?: string;
  message?: string;
}

export interface AppWSSearchSymbolsRequest {
  q: string;
  limit?: number;
}

export interface AppWSStockLoadRequest {
  symbol?: string;
  instrument_id?: string;
  limit?: number;
}

export type AppWSInboundMessage =
  | { kind: "snapshot"; reqId: string; data: unknown }
  | { kind: "error"; reqId: string; error: { code: string; message: string } }
  | { kind: "complete"; reqId: string }
  | { kind: "stream"; subscriptionId: string; data: unknown }
  | { kind: "invalid" };

const wsTextEncoder = new TextEncoder();

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

export function normalizeAppWSPayload(payload: unknown): Record<string, unknown> {
  if (isRecord(payload)) {
    return payload;
  }
  return {};
}

export function normalizeAppWSCommand(command: string): string {
  return command.trim().toLowerCase();
}

export function validateAppWSCommand(command: string): void {
  const normalized = normalizeAppWSCommand(command);
  if (!normalized) {
    throw new Error("Websocket command is required");
  }
  if (normalized.length > APP_WS_MAX_COMMAND_LEN) {
    throw new Error("Websocket command is too long");
  }
  if (!/^[a-z0-9_]+$/.test(normalized)) {
    throw new Error("Websocket command has invalid characters");
  }
}

export function validateAppWSReqId(reqId: string): void {
  const normalized = reqId.trim();
  if (!normalized) {
    throw new Error("Websocket req_id is required");
  }
  if (normalized.length > APP_WS_MAX_REQ_ID_LEN) {
    throw new Error("Websocket req_id is too long");
  }
}

export function encodeAppWSRequestFrame(
  command: string,
  reqId: string,
  payload: unknown
): string {
  const normalizedCommand = normalizeAppWSCommand(command);
  const normalizedReqId = reqId.trim();

  validateAppWSCommand(normalizedCommand);
  validateAppWSReqId(normalizedReqId);

  const frame: AppWSFrame = {
    m: normalizedCommand,
    p: [normalizedReqId, normalizeAppWSPayload(payload)]
  };

  const encoded = JSON.stringify(frame);
  const frameSize = wsTextEncoder.encode(encoded).length;
  if (frameSize > APP_WS_MAX_OUTBOUND_FRAME_BYTES) {
    throw new Error("Websocket request frame is too large");
  }
  return encoded;
}

function toReqId(value: unknown): string {
  return typeof value === "string" ? value.trim() : "";
}

function normalizeErrorPayload(value: unknown): { code: string; message: string } {
  if (!isRecord(value)) {
    return { code: "ERROR", message: "Websocket request failed" };
  }

  const code = typeof value.code === "string" && value.code.trim() ? value.code.trim() : "ERROR";
  const message =
    typeof value.message === "string" && value.message.trim()
      ? value.message.trim()
      : "Websocket request failed";

  return { code, message };
}

export function decodeAppWSInboundFrame(raw: unknown): AppWSInboundMessage {
  if (typeof raw !== "string") {
    return { kind: "invalid" };
  }

  if (wsTextEncoder.encode(raw).length > APP_WS_MAX_INBOUND_FRAME_BYTES) {
    return { kind: "invalid" };
  }

  let frame: AppWSFrame;
  try {
    frame = JSON.parse(raw) as AppWSFrame;
  } catch {
    return { kind: "invalid" };
  }

  if (!isRecord(frame) || typeof frame.m !== "string") {
    return { kind: "invalid" };
  }

  const params = Array.isArray(frame.p) ? frame.p : [];
  const reqId = toReqId(params[0]);
  try {
    validateAppWSReqId(reqId);
  } catch {
    return { kind: "invalid" };
  }

  const kind = frame.m.trim().toLowerCase();
  if (kind === "snapshot") {
    return { kind: "snapshot", reqId, data: params[1] };
  }

  if (kind === "error") {
    return { kind: "error", reqId, error: normalizeErrorPayload(params[1]) };
  }

  if (kind === "complete") {
    return { kind: "complete", reqId };
  }

  if (kind === "stream") {
    return { kind: "stream", subscriptionId: reqId, data: params[1] };
  }

  return { kind: "invalid" };
}
