package streaming

import (
	"context"
	"marketlens/data/connectors"
	"sort"
	"strings"
	"sync"
	"time"
)

type MarketStateEngine struct {
	mu          sync.RWMutex
	latest      map[string]connectors.MarketEvent
	subscribers map[int]chan connectors.MarketEvent
	nextSubID   int
	maxSymbols  int
}

func NewMarketStateEngine(maxSymbols int) *MarketStateEngine {
	if maxSymbols <= 0 {
		maxSymbols = 50000
	}
	return &MarketStateEngine{
		latest:      make(map[string]connectors.MarketEvent, maxSymbols),
		subscribers: map[int]chan connectors.MarketEvent{},
		maxSymbols:  maxSymbols,
	}
}

func (m *MarketStateEngine) Publish(_ context.Context, evt connectors.MarketEvent) error {
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	if symbol == "" {
		return nil
	}
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	key := exchange + "|" + symbol
	if key == "|" {
		return nil
	}

	m.mu.Lock()
	prev, ok := m.latest[key]
	if ok && prev.EventTime > evt.EventTime {
		m.mu.Unlock()
		return nil
	}
	m.latest[key] = evt
	if len(m.latest) > m.maxSymbols {
		m.evictOldestLocked(len(m.latest) - m.maxSymbols)
	}
	subs := make([]chan connectors.MarketEvent, 0, len(m.subscribers))
	for _, ch := range m.subscribers {
		subs = append(subs, ch)
	}
	m.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- evt:
		default:
		}
	}
	return nil
}

func (m *MarketStateEngine) Subscribe(buffer int) (<-chan connectors.MarketEvent, func()) {
	if buffer <= 0 {
		buffer = 512
	}
	ch := make(chan connectors.MarketEvent, buffer)

	m.mu.Lock()
	id := m.nextSubID
	m.nextSubID++
	m.subscribers[id] = ch
	m.mu.Unlock()

	cancel := func() {
		m.mu.Lock()
		if existing, ok := m.subscribers[id]; ok {
			delete(m.subscribers, id)
			close(existing)
		}
		m.mu.Unlock()
	}
	return ch, cancel
}

func (m *MarketStateEngine) Snapshot(limit int, source string) []map[string]any {
	if limit <= 0 {
		limit = 200
	}
	source = strings.ToLower(strings.TrimSpace(source))

	m.mu.RLock()
	rows := make([]connectors.MarketEvent, 0, len(m.latest))
	for _, evt := range m.latest {
		if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
			continue
		}
		rows = append(rows, evt)
	}
	m.mu.RUnlock()

	sort.Slice(rows, func(i, j int) bool {
		if rows[i].EventTime == rows[j].EventTime {
			if rows[i].Exchange == rows[j].Exchange {
				return rows[i].Symbol < rows[j].Symbol
			}
			return rows[i].Exchange < rows[j].Exchange
		}
		return rows[i].EventTime > rows[j].EventTime
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}

	out := make([]map[string]any, 0, len(rows))
	for _, evt := range rows {
		out = append(out, map[string]any{
			"instrument_id": evt.InstrumentID,
			"symbol":        evt.Symbol,
			"exchange":      evt.Exchange,
			"source":        evt.Source,
			"currency":      evt.Currency,
			"event_type":    evt.EventType,
			"event_time":    evt.EventTime,
			"ingest_time":   evt.IngestTime,
			"sequence":      evt.Sequence,
			"price":         evt.Price,
			"size":          evt.Size,
			"bid":           evt.Bid,
			"ask":           evt.Ask,
			"quality":       evt.Quality,
		})
	}
	return out
}

func (m *MarketStateEngine) evictOldestLocked(n int) {
	if n <= 0 {
		return
	}
	type pair struct {
		key string
		ts  int64
	}
	items := make([]pair, 0, len(m.latest))
	for k, v := range m.latest {
		items = append(items, pair{key: k, ts: v.EventTime})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ts < items[j].ts })
	for i := 0; i < n && i < len(items); i++ {
		delete(m.latest, items[i].key)
	}
}

func snapshotEventToMarketEvent(source, symbol string, price, volume, bid, ask float64) connectors.MarketEvent {
	nowMs := time.Now().UTC().UnixMilli()
	evtPrice := price
	if evtPrice <= 0 && bid > 0 && ask > 0 && ask > bid {
		evtPrice = (bid + ask) / 2.0
	}
	return connectors.MarketEvent{
		Symbol:     strings.ToUpper(strings.TrimSpace(symbol)),
		Source:     strings.ToLower(strings.TrimSpace(source)),
		Exchange:   "XNAS",
		Currency:   "USD",
		EventType:  "q",
		EventTime:  nowMs,
		IngestTime: nowMs,
		Sequence:   nowMs,
		Price:      evtPrice,
		Size:       volume,
		Bid:        bid,
		Ask:        ask,
		Quality:    "snapshot",
	}
}
