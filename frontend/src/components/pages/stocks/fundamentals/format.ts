export function asRecord(value: unknown): Record<string, unknown> | null {
  return value && typeof value === "object" ? (value as Record<string, unknown>) : null;
}

export function formatMetric(value: unknown): string {
  if (typeof value === "number") {
    return Number.isFinite(value)
      ? value.toLocaleString(undefined, { maximumFractionDigits: 2 })
      : "-";
  }

  if (typeof value === "boolean") {
    return value ? "Yes" : "No";
  }

  if (typeof value === "string") {
    return value.trim() ? value : "-";
  }

  if (Array.isArray(value)) {
    const items = value
      .map((item) => {
        if (typeof item === "string") return item.trim();
        if (typeof item === "number") return Number.isFinite(item) ? String(item) : "";
        if (typeof item === "boolean") return item ? "Yes" : "No";
        return "";
      })
      .filter((item) => item.length > 0);

    return items.length > 0 ? items.join(", ") : "-";
  }

  return "-";
}

export function formatList(value: unknown, max = 12): string {
  if (!Array.isArray(value)) return "-";
  const items = value.filter((v) => typeof v === "string").slice(0, max) as string[];
  if (items.length === 0) return "-";
  return items.join(", ") + (value.length > max ? " ..." : "");
}
