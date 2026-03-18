package streaming

import (
	"context"
	"encoding/json"
	"errors"
	"marketlens/data/connectors"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

type RedisStream struct {
	Key    string
	client *redis.Client
}

func NewRedisStream(addr, key string) *RedisStream {
	return &RedisStream{
		Key: key,
		client: redis.NewClient(&redis.Options{
			Addr: addr,
		}),
	}
}

func (r *RedisStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if r.client == nil {
		return errors.New("redis client is not initialized")
	}
	// Redis is used as a latest-price cache, not an append-only stream.
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	if !isCacheableEventType(eventType) {
		return nil
	}
	if evt.IsSynthetic {
		return nil
	}
	price := evt.Price
	if eventType == "q" && price <= 0 && evt.Bid > 0 && evt.Ask > 0 && evt.Ask > evt.Bid {
		price = (evt.Bid + evt.Ask) / 2.0
	}
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	if symbol == "" || price <= 0 {
		return nil
	}
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	exchange := defaultExchangeForSource(evt)
	quality := strings.TrimSpace(evt.Quality)

	values := map[string]any{
		"instrument_id": strings.TrimSpace(evt.InstrumentID),
		"symbol":      symbol,
		"exchange":    exchange,
		"source":      source,
		"currency":    currency,
		"event_type":  eventType,
		"event_time":  evt.EventTime,
		"ingest_time": evt.IngestTime,
		"sequence":    evt.Sequence,
		"price":       strconv.FormatFloat(price, 'f', -1, 64),
		"size":        strconv.FormatFloat(evt.Size, 'f', -1, 64),
		"bid":         strconv.FormatFloat(evt.Bid, 'f', -1, 64),
		"ask":         strconv.FormatFloat(evt.Ask, 'f', -1, 64),
		"quality":     quality,
	}

	raw, err := r.client.HGet(ctx, r.Key, symbol).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if raw != "" {
		prev := map[string]any{}
		if jsonErr := json.Unmarshal([]byte(raw), &prev); jsonErr == nil {
			prevEventTime := int64(toFloat(prev["event_time"]))
			prevSeq := int64(toFloat(prev["sequence"]))
			if prevEventTime > evt.EventTime {
				return nil
			}
			if prevEventTime == evt.EventTime && prevSeq > evt.Sequence {
				return nil
			}
		}
	}

	packed, err := json.Marshal(values)
	if err != nil {
		return err
	}
	return r.client.HSet(ctx, r.Key, symbol, packed).Err()
}

func isCacheableEventType(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "t", "q":
		return true
	default:
		return false
	}
}

func defaultExchangeForSource(evt connectors.MarketEvent) string {
	if ex := strings.ToUpper(strings.TrimSpace(evt.Exchange)); ex != "" {
		return ex
	}
	switch strings.ToLower(strings.TrimSpace(evt.Source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func (r *RedisStream) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}

func toFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int64:
		return float64(n)
	case int:
		return float64(n)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	default:
		return 0
	}
}
