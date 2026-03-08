package ingestion

import (
	"context"
	"marketlens/data/connectors"
)

type Handler func(connectors.MarketEvent)

type WebsocketIngestor struct {
	connector connectors.Connector
	maxStale  int64
}

func NewWebsocketIngestor(c connectors.Connector, maxStaleMs int64) *WebsocketIngestor {
	return &WebsocketIngestor{connector: c, maxStale: maxStaleMs}
}

func (w *WebsocketIngestor) Run(ctx context.Context, handler Handler) error {
	for {
		evt, err := w.connector.Next(ctx)
		if err != nil {
			return err
		}
		normalized, err := Normalize(evt, w.maxStale)
		if err != nil {
			continue
		}
		handler(normalized)
	}
}
