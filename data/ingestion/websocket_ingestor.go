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
	connector         connectors.Connector
	maxStale          int64
	publishers        []Publisher
	rawPublishers     []Publisher
	invalidPublishers []Publisher
	normalizers       map[string]Normalizer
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

func (w *WebsocketIngestor) AddRawPublisher(p Publisher) {
	w.rawPublishers = append(w.rawPublishers, p)
}

func (w *WebsocketIngestor) AddInvalidPublisher(p Publisher) {
	w.invalidPublishers = append(w.invalidPublishers, p)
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
		for _, publishRaw := range w.rawPublishers {
			if err := publishRaw(ctx, evt); err != nil {
				return fmt.Errorf("raw publisher failed for symbol=%s event_type=%s: %w", evt.Symbol, evt.EventType, err)
			}
		}

		normalizer := NormalizeBySource
		if n, ok := w.normalizers[strings.ToLower(strings.TrimSpace(evt.Source))]; ok {
			normalizer = n
		}

		normalized, err := normalizer(evt, w.maxStale)
		if err != nil {
			invalid := evt
			invalid.Quality = "invalid:" + strings.TrimSpace(err.Error())
			for _, publishInvalid := range w.invalidPublishers {
				if perr := publishInvalid(ctx, invalid); perr != nil {
					return fmt.Errorf("invalid publisher failed for symbol=%s event_type=%s: %w", invalid.Symbol, invalid.EventType, perr)
				}
			}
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
