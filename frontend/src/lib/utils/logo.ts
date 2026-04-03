export function buildInstrumentLogoUrl(symbol: string, instrumentId?: string): string | null {
  const id = String(instrumentId ?? "").trim();
  const sym = String(symbol ?? "").trim().toUpperCase();
  if (!id || !sym) return null;
  return `https://logo.trackeatfit.me/${encodeURIComponent(id)}/${encodeURIComponent(sym)}.svg`;
}

