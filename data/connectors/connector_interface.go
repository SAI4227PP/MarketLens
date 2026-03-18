package connectors

import (
	"context"
	"strings"
)

// MarketEvent is the canonical event contract used across ingestion and feature pipelines.
type MarketEvent struct {
	InstrumentID string
	Symbol       string
	Source       string
	Exchange     string
	Currency     string

	EventType    string // t, q, snapshot
	EventTime    int64
	IngestTime   int64
	Sequence     int64

	Price        float64 // trade + snapshot
	Size         float64 // trade only
	Bid          float64 // quote + snapshot
	Ask          float64 // quote + snapshot
	BidSize      float64 // quote + snapshot
	AskSize      float64 // quote + snapshot

	IsSynthetic  bool    // true for snapshot
	Quality      string
}

type Connector interface {
	Name() string
	Next(ctx context.Context) (MarketEvent, error)
	Close() error
}

// StrictMarketPayload provides one canonical persisted payload shape for connector events.
// Canonical keys use snake_case to match downstream stream/storage schemas.
func StrictMarketPayload(evt MarketEvent, raw any) map[string]any {
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	switch eventType {
	case "t":
		return strictTradePayload(evt, raw)
	case "q":
		return strictQuotePayload(evt, raw)
	case "snapshot":
		return strictSnapshotPayload(evt, raw)
	default:
		return strictDefaultPayload(evt, raw)
	}
}

func strictBasePayload(evt MarketEvent, raw any) map[string]any {
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	if symbol == "" || eventType == "" || evt.EventTime <= 0 {
		return nil
	}
	instrumentID := strings.TrimSpace(evt.InstrumentID)
	if instrumentID == "" {
		instrumentID = symbol
	}
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	payload := map[string]any{
		"schema_version": 1,
		"instrument_id": instrumentID,
		"symbol":        symbol,
		"source":        source,
		"exchange":      exchange,
		"currency":      currency,
		"event_type":    eventType,
		"event_time":    evt.EventTime,
		"ingest_time":   evt.IngestTime,
		"sequence":      evt.Sequence,
		"is_synthetic":  evt.IsSynthetic,
		"quality":       evt.Quality,
	}
	if raw != nil {
		payload["raw"] = raw
	}
	return payload
}

func strictTradePayload(evt MarketEvent, raw any) map[string]any {
	if evt.Price <= 0 || evt.Size <= 0 {
		return nil
	}
	payload := strictBasePayload(evt, raw)
	if payload == nil {
		return nil
	}
	if evt.Price > 0 {
		payload["price"] = evt.Price
	}
	if evt.Size > 0 {
		payload["size"] = evt.Size
	}
	// Trade payload intentionally omits bid/ask.
	return payload
}

func strictQuotePayload(evt MarketEvent, raw any) map[string]any {
	if evt.Bid <= 0 || evt.Ask <= 0 || evt.Ask < evt.Bid {
		return nil
	}
	payload := strictBasePayload(evt, raw)
	if payload == nil {
		return nil
	}
	// Quote payload intentionally omits price.
	payload["bid"] = evt.Bid
	payload["ask"] = evt.Ask
	if evt.BidSize > 0 {
		payload["bid_size"] = evt.BidSize
	}
	if evt.AskSize > 0 {
		payload["ask_size"] = evt.AskSize
	}
	return payload
}

func strictSnapshotPayload(evt MarketEvent, raw any) map[string]any {
	if evt.Price <= 0 && (evt.Bid <= 0 || evt.Ask <= 0) {
		return nil
	}
	if evt.Bid > 0 && evt.Ask > 0 && evt.Ask < evt.Bid {
		return nil
	}
	payload := strictBasePayload(evt, raw)
	if payload == nil {
		return nil
	}
	// Enforce snapshot semantic without mutating input struct.
	payload["is_synthetic"] = true
	if evt.Price > 0 {
		payload["price"] = evt.Price
	}
	if evt.Bid > 0 {
		payload["bid"] = evt.Bid
	}
	if evt.Ask > 0 {
		payload["ask"] = evt.Ask
	}
	if evt.BidSize > 0 {
		payload["bid_size"] = evt.BidSize
	}
	if evt.AskSize > 0 {
		payload["ask_size"] = evt.AskSize
	}
	return payload
}

func strictDefaultPayload(evt MarketEvent, raw any) map[string]any {
	payload := strictBasePayload(evt, raw)
	if payload == nil {
		return nil
	}
	if evt.Price > 0 {
		payload["price"] = evt.Price
	}
	if evt.Size > 0 {
		payload["size"] = evt.Size
	}
	if evt.Bid > 0 {
		payload["bid"] = evt.Bid
	}
	if evt.Ask > 0 {
		payload["ask"] = evt.Ask
	}
	if evt.BidSize > 0 {
		payload["bid_size"] = evt.BidSize
	}
	if evt.AskSize > 0 {
		payload["ask_size"] = evt.AskSize
	}
	return payload
}
