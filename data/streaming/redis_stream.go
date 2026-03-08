package streaming

import (
	"context"
	"errors"
	"marketlens/data/connectors"
	"strconv"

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

	values := map[string]any{
		"symbol":      evt.Symbol,
		"source":      evt.Source,
		"event_type":  evt.EventType,
		"event_time":  evt.EventTime,
		"ingest_time": evt.IngestTime,
		"sequence":    evt.Sequence,
		"price":       strconv.FormatFloat(evt.Price, 'f', -1, 64),
		"size":        strconv.FormatFloat(evt.Size, 'f', -1, 64),
		"bid":         strconv.FormatFloat(evt.Bid, 'f', -1, 64),
		"ask":         strconv.FormatFloat(evt.Ask, 'f', -1, 64),
		"quality":     evt.Quality,
	}

	return r.client.XAdd(ctx, &redis.XAddArgs{
		Stream: r.Key,
		Values: values,
	}).Err()
}

func (r *RedisStream) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}
