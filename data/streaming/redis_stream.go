package streaming

import "marketlens/data/connectors"

type RedisStream struct {
	Key string
	Buf []connectors.MarketEvent
}

func NewRedisStream(key string) *RedisStream {
	return &RedisStream{Key: key, Buf: make([]connectors.MarketEvent, 0, 1024)}
}

func (r *RedisStream) Publish(evt connectors.MarketEvent) {
	r.Buf = append(r.Buf, evt)
}
