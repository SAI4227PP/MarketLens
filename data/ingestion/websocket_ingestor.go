package ingestion

import (
	"context"
	"fmt"
	"marketlens/data/connectors"
	"strings"
)

type Handler func(connectors.MarketEvent)
type Publisher func(context.Context, connectors.MarketEvent) error
type Normalizer func(connectors.MarketEvent, int64) (connectors.MarketEvent, error)

type WebsocketIngestor struct {
	connector   connectors.Connector
	maxStale    int64
	publishers []Publisher
	normalizers map[string]Normalizer
}

func NewWebsocketIngestor(c connectors.Connector, maxStaleMs int64) *WebsocketIngestor {
	return &WebsocketIngestor{
		connector:   c,
		maxStale:    maxStaleMs,
		normalizers: map[string]Normalizer{},
	}
}

func (w *WebsocketIngestor) AddPublisher(p Publisher) {
	w.publishers = append(w.publishers, p)
}

func (w *WebsocketIngestor) RegisterSourceNormalizer(source string, n Normalizer) {
	key := strings.ToLower(strings.TrimSpace(source))
	if key == "" || n == nil {
		return
	}
	w.normalizers[key] = n
}

func (w *WebsocketIngestor) Run(ctx context.Context, handler Handler) error {
	for {
		evt, err := w.connector.Next(ctx)
		if err != nil {
			return err
		}

		normalizer := NormalizeBySource
		if n, ok := w.normalizers[strings.ToLower(strings.TrimSpace(evt.Source))]; ok {
			normalizer = n
		}

		normalized, err := normalizer(evt, w.maxStale)
		if err != nil {
			continue
		}
		for _, publish := range w.publishers {
			if err := publish(ctx, normalized); err != nil {
				return fmt.Errorf("publisher failed for symbol=%s event_type=%s: %w", normalized.Symbol, normalized.EventType, err)
			}
		}
		handler(normalized)
	}
}
