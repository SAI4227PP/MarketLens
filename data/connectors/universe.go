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
			excluded[strings.ReplaceAll(key, ".", "-")] = struct{}{}
			excluded[strings.ReplaceAll(key, "-", ".")] = struct{}{}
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

func ResolveUniverseFromMaster(cfg UniverseConfig, masterUniverse []string) []string {
	masterUniverse = dedupeSymbols(masterUniverse)
	if cfg.MaxSymbols > 0 && len(masterUniverse) > cfg.MaxSymbols {
		masterUniverse = masterUniverse[:cfg.MaxSymbols]
	}

	masterSet := map[string]struct{}{}
	masterByAlias := map[string]string{}
	registerMaster := func(symbol string) {
		key := strings.ToUpper(strings.TrimSpace(symbol))
		if key == "" {
			return
		}
		masterSet[key] = struct{}{}
		if _, ok := masterByAlias[key]; !ok {
			masterByAlias[key] = key
		}
		dash := strings.ReplaceAll(key, ".", "-")
		dot := strings.ReplaceAll(key, "-", ".")
		if _, ok := masterByAlias[dash]; !ok {
			masterByAlias[dash] = key
		}
		if _, ok := masterByAlias[dot]; !ok {
			masterByAlias[dot] = key
		}
	}
	for _, s := range masterUniverse {
		registerMaster(s)
	}
	if len(masterSet) == 0 {
		return []string{}
	}

	mode := strings.ToLower(strings.TrimSpace(cfg.SymbolMode))
	requested := cfg.Symbols
	if len(requested) == 0 && len(cfg.IncludeSymbols) > 0 {
		requested = cfg.IncludeSymbols
	}

	base := masterUniverse
	if mode != "all" && len(requested) > 0 {
		base = requested
	}

	excluded := map[string]struct{}{}
	for _, s := range cfg.UniverseFilters.ExcludeSymbols {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key != "" {
			excluded[key] = struct{}{}
			excluded[strings.ReplaceAll(key, ".", "-")] = struct{}{}
			excluded[strings.ReplaceAll(key, "-", ".")] = struct{}{}
		}
	}

	out := make([]string, 0, len(base))
	seen := map[string]struct{}{}
	for _, s := range base {
		key := strings.ToUpper(strings.TrimSpace(s))
		if key == "" {
			continue
		}
		canonical, ok := masterByAlias[key]
		if !ok {
			continue
		}
		if _, found := excluded[canonical]; found {
			continue
		}
		if _, found := seen[canonical]; found {
			continue
		}
		seen[canonical] = struct{}{}
		out = append(out, canonical)
	}

	if cfg.MaxSymbols > 0 && len(out) > cfg.MaxSymbols {
		out = out[:cfg.MaxSymbols]
	}
	return out
}

func dedupeSymbols(in []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		key := strings.ToUpper(strings.TrimSpace(raw))
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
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
