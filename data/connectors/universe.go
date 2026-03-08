package connectors

import "strings"

type UniverseFilters struct {
	ExcludeSymbols []string `yaml:"exclude_symbols"`
}

type UniverseConfig struct {
	SymbolMode      string          `yaml:"symbol_mode"`
	Symbols         []string        `yaml:"symbols"`
	IncludeSymbols  []string        `yaml:"include_symbols"`
	MaxSymbols      int             `yaml:"max_symbols"`
	UniverseFilters UniverseFilters `yaml:"universe_filters"`
}

func ResolveUniverse(cfg UniverseConfig, providerUniverse []string) []string {
	mode := strings.ToLower(strings.TrimSpace(cfg.SymbolMode))

	base := cfg.Symbols
	if len(base) == 0 && len(cfg.IncludeSymbols) > 0 {
		base = cfg.IncludeSymbols
	}
	if mode == "all" || len(base) == 0 {
		base = providerUniverse
	}

	excluded := map[string]struct{}{}
	for _, s := range cfg.UniverseFilters.ExcludeSymbols {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key != "" {
			excluded[key] = struct{}{}
		}
	}

	out := make([]string, 0, len(base))
	seen := map[string]struct{}{}
	for _, s := range base {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key == "" {
			continue
		}
		if _, found := excluded[key]; found {
			continue
		}
		if _, found := seen[key]; found {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}

	if cfg.MaxSymbols > 0 && len(out) > cfg.MaxSymbols {
		out = out[:cfg.MaxSymbols]
	}

	if len(out) == 0 {
		// Respect exclusions even for fallback path.
		for _, s := range providerUniverse {
			key := strings.ToUpper(strings.TrimSpace(s))
			if key == "" {
				continue
			}
			if _, found := excluded[key]; found {
				continue
			}
			return []string{key}
		}
		if _, found := excluded["SPY"]; !found {
			return []string{"SPY"}
		}
		return []string{}
	}
	return out
}

func defaultAlpacaUniverse() []string {
	return []string{
		"AAPL", "MSFT", "NVDA", "AMZN", "META", "GOOGL", "GOOG", "TSLA", "AVGO", "NFLX",
		"JPM", "V", "MA", "UNH", "XOM", "LLY", "JNJ", "PG", "HD", "COST",
		"ABBV", "MRK", "CVX", "PEP", "KO", "ADBE", "AMD", "CRM", "BAC", "WMT",
		"ORCL", "CSCO", "TMO", "MCD", "ACN", "ABT", "DHR", "LIN", "TXN", "NEE",
		"AMAT", "QCOM", "INTU", "NOW", "PM", "HON", "RTX", "LOW", "UNP", "SPGI",
		"SPY", "QQQ", "IWM", "DIA", "XLF", "XLK", "XLE", "XLV", "SMH", "SOXX",
	}
}

func defaultFinnhubUniverse() []string {
	return []string{
		"AAPL", "MSFT", "NVDA", "AMZN", "META", "TSLA", "GOOGL", "NFLX", "AMD", "INTC",
		"JPM", "BAC", "GS", "MS", "WFC", "C", "BLK", "SCHW", "SPGI", "ICE",
		"XOM", "CVX", "COP", "SLB", "EOG", "PXD", "OXY", "MPC", "VLO", "PSX",
		"UNH", "LLY", "JNJ", "MRK", "PFE", "ABT", "TMO", "DHR", "ISRG", "SYK",
		"SPY", "QQQ", "IWM", "DIA", "VTI", "XLK", "XLF", "XLE", "TLT", "HYG",
	}
}
