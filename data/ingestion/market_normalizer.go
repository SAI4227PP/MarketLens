package ingestion

import (
	"errors"
	"marketlens/data/connectors"
	"time"
)

var (
	ErrInvalidEvent = errors.New("invalid market event")
)

func Normalize(in connectors.MarketEvent, maxStalenessMs int64) (connectors.MarketEvent, error) {
	if in.Symbol == "" || in.Source == "" || in.Price <= 0 || in.Size < 0 {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}
	if in.Bid <= 0 || in.Ask <= 0 || in.Bid >= in.Ask {
		return connectors.MarketEvent{}, ErrInvalidEvent
	}

	now := time.Now().UTC().UnixMilli()
	if now-in.EventTime > maxStalenessMs {
		in.Quality = "stale"
	}

	if in.IngestTime == 0 {
		in.IngestTime = now
	}
	return in, nil
}
