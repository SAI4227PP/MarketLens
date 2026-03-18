package connectors

import (
	"context"
	"strings"
)

// MarketEvent is the canonical event contract used across ingestion and feature pipelines.
type MarketEvent struct {
	InstrumentID string
	Symbol     string
	Source     string
	Exchange   string
	Currency   string
	EventType  string
	EventTime  int64
	IngestTime int64
	Sequence   int64
	Price      float64
	Size       float64
	Bid        float64
	Ask        float64
	Quality    string
}

// MarketQuote is the canonical quote contract for connector-level quote snapshots.
type MarketQuote struct {
	Symbol     string
	Source     string
	Exchange   string
	Currency   string
	EventType  string
	EventTime  int64
	IngestTime int64
	Sequence   int64
	Price      float64
	Size       float64
	Bid        float64
	Ask        float64
	Quality    string
}

type Connector interface {
	Name() string
	Next(ctx context.Context) (MarketEvent, error)
	Close() error
}

// StrictMarketPayload provides one canonical persisted payload shape for trade/quote events.
func StrictMarketPayload(evt MarketEvent, raw any) map[string]any {
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))

	return map[string]any{
		"schemaVersion": "market_event_v1",
		"instrument_id": evt.InstrumentID,
		"symbol":        symbol,
		"source":        source,
		"exchange":      exchange,
		"currency":      currency,
		"eventType":     eventType,
		"eventTime":     evt.EventTime,
		"ingestTime":    evt.IngestTime,
		"sequence":      evt.Sequence,
		"price":         evt.Price,
		"size":          evt.Size,
		"bid":           evt.Bid,
		"ask":           evt.Ask,
		"quality":       evt.Quality,
		"raw":           raw,
	}
}

// MarketQuoteFromEvent projects a MarketEvent into canonical quote shape.
func MarketQuoteFromEvent(evt MarketEvent) MarketQuote {
	return MarketQuote{
		Symbol:     strings.ToUpper(strings.TrimSpace(evt.Symbol)),
		Source:     strings.ToLower(strings.TrimSpace(evt.Source)),
		Exchange:   strings.ToUpper(strings.TrimSpace(evt.Exchange)),
		Currency:   strings.ToUpper(strings.TrimSpace(evt.Currency)),
		EventType:  strings.ToLower(strings.TrimSpace(evt.EventType)),
		EventTime:  evt.EventTime,
		IngestTime: evt.IngestTime,
		Sequence:   evt.Sequence,
		Price:      evt.Price,
		Size:       evt.Size,
		Bid:        evt.Bid,
		Ask:        evt.Ask,
		Quality:    evt.Quality,
	}
}
