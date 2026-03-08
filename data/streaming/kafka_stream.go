package streaming

import "marketlens/data/connectors"

type KafkaStream struct {
	Topic string
	Buf   []connectors.MarketEvent
}

func NewKafkaStream(topic string) *KafkaStream {
	return &KafkaStream{Topic: topic, Buf: make([]connectors.MarketEvent, 0, 1024)}
}

func (k *KafkaStream) Publish(evt connectors.MarketEvent) {
	k.Buf = append(k.Buf, evt)
}
