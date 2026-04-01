const API_BASE = (process.env.NEXT_PUBLIC_API_BASE_URL ?? "/api/backend").replace(/\/$/, "");

export class ApiError extends Error {
  status: number;
  body: string;

  constructor(status: number, body: string, message?: string) {
    super(message ?? `Request failed ${status}`);
    this.name = "ApiError";
    this.status = status;
    this.body = body;
  }
}

function buildUrl(path: string, params?: Record<string, string | number | undefined>) {
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  const url = `${API_BASE}${normalizedPath}`;

  const searchParams = new URLSearchParams();
  if (params) {
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined && value !== "") {
        searchParams.set(key, String(value));
      }
    }
  }

  const query = searchParams.toString();
  return query ? `${url}?${query}` : url;
}

export async function apiGet<T>(
  path: string,
  params?: Record<string, string | number | undefined>,
  init?: RequestInit
): Promise<T> {
  const res = await fetch(buildUrl(path, params), {
    cache: "no-store",
    ...init
  });

  const text = await res.text();
  if (!res.ok) {
    throw new ApiError(res.status, text, `Request failed ${res.status}: ${text.slice(0, 200)}`);
  }

  try {
    return JSON.parse(text) as T;
  } catch {
    return text as T;
  }
}
