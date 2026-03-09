package connectors

import "context"

// MarketEvent is the canonical event contract used across ingestion and feature pipelines.
type MarketEvent struct {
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
