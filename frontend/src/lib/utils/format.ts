export function formatNumber(value: unknown, fallback = "-"): string {
  if (typeof value !== "number" || Number.isNaN(value)) return fallback;
  if (Math.abs(value) >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(2)}B`;
  if (Math.abs(value) >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M`;
  if (Math.abs(value) >= 1_000) return `${(value / 1_000).toFixed(2)}K`;
  return value.toFixed(2);
}

export function toChartData(source: unknown): Array<{ name: string; value: number; volume: number; momentum: number }> {
  if (!Array.isArray(source)) {
    return [
      { name: "Mon", value: 101, volume: 44, momentum: 55 },
      { name: "Tue", value: 103, volume: 51, momentum: 58 },
      { name: "Wed", value: 99, volume: 62, momentum: 47 },
      { name: "Thu", value: 108, volume: 49, momentum: 66 },
      { name: "Fri", value: 111, volume: 53, momentum: 71 },
      { name: "Sat", value: 109, volume: 46, momentum: 64 },
      { name: "Sun", value: 113, volume: 58, momentum: 75 }
    ];
  }

  const mapped = source.slice(0, 20).map((item, index) => {
    if (typeof item === "object" && item !== null) {
      const rec = item as Record<string, unknown>;
      const rawName = rec.symbol ?? rec.name ?? rec.date ?? `P${index + 1}`;
      const rawValue = rec.value ?? rec.price ?? rec.close ?? rec.score ?? index + 1;
      const rawVolume = rec.volume ?? rec.market_cap ?? rec.count ?? (index + 1) * 10;
      const rawMomentum = rec.momentum ?? rec.return ?? rec.change ?? rec.zscore ?? index + 5;
      return {
        name: String(rawName),
        value: Number(rawValue) || index + 1,
        volume: Number(rawVolume) || (index + 1) * 10,
        momentum: Number(rawMomentum) || index + 5
      };
    }

    return {
      name: `P${index + 1}`,
      value: Number(item) || index + 1,
      volume: (index + 1) * 10,
      momentum: index + 3
    };
  });

  return mapped.length > 0 ? mapped : toChartData(null);
}
