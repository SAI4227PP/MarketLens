package ingestion

import (
	"errors"
	"marketlens/data/connectors"
	"strings"
	"time"
)

var (
	ErrInvalidEvent = errors.New("invalid market event")
)

func Normalize(in connectors.MarketEvent, maxStalenessMs int64) (connectors.MarketEvent, error) {
	return NormalizeBySource(in, maxStalenessMs)
}

func NormalizeBySource(in connectors.MarketEvent, maxStalenessMs int64) (connectors.MarketEvent, error) {
	switch strings.ToLower(strings.TrimSpace(in.Source)) {
	case "alpaca":
		return NormalizeAlpaca(in, maxStalenessMs)
	default:
		return normalizeCommon(in, maxStalenessMs)
	}
}

func NormalizeAlpaca(in connectors.MarketEvent, maxStalenessMs int64) (connectors.MarketEvent, error) {
	out, err := normalizeCommon(in, maxStalenessMs)
	if err != nil {
		return connectors.MarketEvent{}, err
	}

	switch out.EventType {
	case "q", "l":
		if out.Bid <= 0 || out.Ask <= 0 || out.Bid >= out.Ask {
			return connectors.MarketEvent{}, ErrInvalidEvent
		}
	case "t", "b", "u", "d", "s", "x", "c", "system", "snapshot":
		// Accepted channels for current Alpaca connector mapping.
	default:
		return connectors.MarketEvent{}, ErrInvalidEvent
	}

	return out, nil
}

func normalizeCommon(in connectors.MarketEvent, maxStalenessMs int64) (connectors.MarketEvent, error) {
	if in.Symbol == "" || in.Source == "" || in.EventType == "" || in.Size < 0 {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}

	requiresPrice := map[string]bool{
		"t": true, // trades
		"b": true, // bars
		"u": true, // updated bars
		"d": true, // daily bars
	}
	if requiresPrice[in.EventType] && in.Price <= 0 {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}

	// Trades may not carry quote fields; only reject if one-sided quote is present
	// or an explicitly provided bid/ask pair is invalid.
	hasBid := in.Bid > 0
	hasAsk := in.Ask > 0
	if hasBid != hasAsk {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}
	if hasBid && hasAsk && in.Bid >= in.Ask {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}

	// Quotes and snapshots can be bid/ask-driven in current Alpaca flow.
	switch in.EventType {
	case "q", "l":
		if !(in.Bid > 0 && in.Ask > 0 && in.Ask > in.Bid) {
			return connectors.MarketEvent{}, ErrInvalidEvent
		}
		// Keep downstream compatibility for consumers expecting quote price.
		if in.Price <= 0 {
			in.Price = (in.Bid + in.Ask) / 2.0
		}
	case "snapshot":
		if in.Price <= 0 {
			if !(in.Bid > 0 && in.Ask > 0 && in.Ask > in.Bid) {
				return connectors.MarketEvent{}, ErrInvalidEvent
			}
			// Normalize bid/ask-only snapshots to a derived midpoint.
			in.Price = (in.Bid + in.Ask) / 2.0
		} else if hasBid && hasAsk && in.Ask <= in.Bid {
			return connectors.MarketEvent{}, ErrInvalidEvent
		}
	}

	now := time.Now().UTC().UnixMilli()
	if now-in.EventTime > maxStalenessMs {
		in.Quality = "stale"
	}

	if in.IngestTime == 0 {
		in.IngestTime = now
	}
	in.Exchange = normalizeEventExchange(in.Source, in.Exchange)
	in.Currency = normalizeEventCurrency(in.Source, in.Currency)
	return in, nil
}

func normalizeEventExchange(source, rawExchange string) string {
	ex := strings.ToUpper(strings.TrimSpace(rawExchange))
	if ex != "" {
		return ex
	}
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec":
		return "NASDAQ"
	default:
		return ""
	}
}

func normalizeEventCurrency(source, rawCurrency string) string {
	ccy := strings.ToUpper(strings.TrimSpace(rawCurrency))
	if ccy != "" {
		return ccy
	}
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "INR"
	case "alpaca", "nasdaq", "sec":
		return "USD"
	default:
		return ""
	}
}
