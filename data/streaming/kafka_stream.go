package streaming

import (
	"context"
	"encoding/binary"
	"fmt"
	"marketlens/data/connectors"
	"strings"
	"sync"
	"time"

	"github.com/linkedin/goavro/v2"
	"github.com/segmentio/kafka-go"
)

type KafkaStream struct {
	TopicPrefix string
	brokers     []string
	writers     map[string]*kafka.Writer
	codecs      map[string]*goavro.Codec
	schemaIDs   map[string]int
	mu          sync.Mutex
}

func NewKafkaStream(brokers []string, topicPrefix string) *KafkaStream {
	if topicPrefix == "" {
		topicPrefix = "market"
	}
	return &KafkaStream{
		TopicPrefix: topicPrefix,
		brokers:     brokers,
		writers:     make(map[string]*kafka.Writer),
		codecs:      make(map[string]*goavro.Codec),
		schemaIDs: map[string]int{
			"trades":   1001,
			"quotes":   1002,
			"bars":     1003,
			"meta":     1004,
			"snapshots": 1005,
			"snapshot":  1005,
			"raw":      1006,
			"invalid":  1007,
		},
	}
}

func (k *KafkaStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	evt = normalizeKafkaEvent(evt)
	channel := eventTypeTopic(evt.EventType)
	return k.PublishToChannel(ctx, evt, channel)
}

func (k *KafkaStream) PublishToChannel(ctx context.Context, evt connectors.MarketEvent, channel string) error {
	return k.PublishToChannelWithKey(ctx, evt, channel, evt.Symbol)
}

func (k *KafkaStream) PublishToChannelWithKey(ctx context.Context, evt connectors.MarketEvent, channel string, key string) error {
	evt = normalizeKafkaEvent(evt)
	channel = normalizeChannel(channel)
	payload, err := k.encodeAvroConfluent(channel, evt)
	if err != nil {
		return err
	}
	exchange := exchangeForKafkaEvent(evt)

	topic := k.resolveTopic(evt, channel)
	writer := k.writerForTopic(topic)

	partitionKey := strings.ToUpper(strings.TrimSpace(key))
	if partitionKey == "" {
		partitionKey = evt.Symbol
	}

	msg := kafka.Message{
		Key:   []byte(partitionKey),
		Value: payload,
		Time:  time.Now().UTC(),
		Headers: []kafka.Header{
			{Key: "exchange", Value: []byte(exchange)},
			{Key: "source", Value: []byte(evt.Source)},
			{Key: "currency", Value: []byte(evt.Currency)},
			{Key: "event_type", Value: []byte(evt.EventType)},
		},
	}
	return writer.WriteMessages(ctx, msg)
}

func (k *KafkaStream) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()

	var errs []string
	for topic, writer := range k.writers {
		if err := writer.Close(); err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", topic, err))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("kafka close errors: %s", strings.Join(errs, "; "))
	}
	return nil
}

func (k *KafkaStream) resolveTopic(evt connectors.MarketEvent, channel string) string {
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	if source == "" {
		source = "unknown"
	}
	return fmt.Sprintf("%s.%s.%s", k.TopicPrefix, source, channel)
}

// CanonicalTopicsForSource returns the standard topics for a market data source.
// Example:
// - alpaca  -> market.alpaca.trades,  market.alpaca.quotes,  market.alpaca.snapshots,  market.alpaca.bars,  market.alpaca.meta
// - nse     -> market.nse.trades,     market.nse.quotes,     market.nse.snapshots,     market.nse.bars,     market.nse.meta
// Note:
// - SEC filing events are published by SEC engine to a dedicated topic:
//   market.sec.filings (not part of this 4-topic market-data mapping).
func (k *KafkaStream) CanonicalTopicsForSource(source string) []string {
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	return []string{
		fmt.Sprintf("%s.%s.trades", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.quotes", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.snapshots", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.bars", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.meta", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.raw", k.TopicPrefix, src),
		fmt.Sprintf("%s.%s.invalid", k.TopicPrefix, src),
	}
}

func (k *KafkaStream) writerForTopic(topic string) *kafka.Writer {
	k.mu.Lock()
	defer k.mu.Unlock()

	if writer, ok := k.writers[topic]; ok {
		return writer
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(k.brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		BatchSize:              1000,
		BatchTimeout:           10 * time.Millisecond,
		Compression:            kafka.Snappy,
		AllowAutoTopicCreation: true,
		Async:                  true,
	}
	k.writers[topic] = writer
	return writer
}

func eventTypeTopic(eventType string) string {
	eventType = strings.ToLower(strings.TrimSpace(eventType))
	// Topic mapping:
	// - market.<source>.trades: t, c, x
	// - market.<source>.quotes: q, l
	// - market.<source>.snapshots: snapshot
	// - market.<source>.bars:     b, u, d
	// - market.<source>.meta:     s, system and unknown fallback
	switch eventType {
	case "t":
		return "trades"
	case "x":
		return "trades" // cancel-errors merged into trades
	case "c":
		return "trades" // corrections merged into trades
	case "q":
		return "quotes"
	case "l":
		return "quotes" // LULD merged into quotes
	case "snapshot":
		return "snapshots"
	case "b":
		return "bars"
	case "u":
		return "bars" // updated-bars merged into bars
	case "d":
		return "bars" // daily-bars merged into bars
	case "s":
		return "meta" // statuses/halts/notices
	case "system":
		return "meta" // connector/system health messages
	case "system_disconnect":
		return "meta" // explicit disconnect health events
	default:
		return "meta"
	}
}

func (k *KafkaStream) encodeAvroConfluent(channel string, evt connectors.MarketEvent) ([]byte, error) {
	codec, err := k.codecForChannel(channel)
	if err != nil {
		return nil, err
	}
	schemaID, ok := k.schemaIDs[channel]
	if !ok {
		schemaID = k.schemaIDs["meta"]
	}

	record := buildKafkaRecordByChannel(channel, evt)

	binaryPayload, err := codec.BinaryFromNative(nil, record)
	if err != nil {
		return nil, err
	}

	// Confluent wire format: magic-byte(0) + schema-id(4-bytes BE) + avro payload.
	wire := make([]byte, 1+4+len(binaryPayload))
	wire[0] = 0
	binary.BigEndian.PutUint32(wire[1:5], uint32(schemaID))
	copy(wire[5:], binaryPayload)
	return wire, nil
}

func buildKafkaRecordByChannel(channel string, evt connectors.MarketEvent) map[string]any {
	base := map[string]any{
		"instrument_id": evt.InstrumentID,
		"symbol":        evt.Symbol,
		"exchange":      evt.Exchange,
		"source":        evt.Source,
		"currency":      evt.Currency,
		"event_type":    evt.EventType,
		"event_time":    evt.EventTime,
		"ingest_time":   evt.IngestTime,
		"sequence":      evt.Sequence,
		"is_synthetic":  evt.IsSynthetic,
		"quality":       evt.Quality,
		"schema_ver":    int32(1),
	}

	switch normalizeChannel(channel) {
	case "trades":
		base["price"] = evt.Price
		base["size"] = evt.Size
		return base
	case "quotes":
		base["bid"] = evt.Bid
		base["ask"] = evt.Ask
		base["bid_size"] = evt.BidSize
		base["ask_size"] = evt.AskSize
		return base
	case "snapshots":
		base["is_synthetic"] = true
		base["price"] = evt.Price
		base["bid"] = evt.Bid
		base["ask"] = evt.Ask
		base["bid_size"] = evt.BidSize
		base["ask_size"] = evt.AskSize
		return base
	default:
		base["price"] = evt.Price
		base["size"] = evt.Size
		base["bid"] = evt.Bid
		base["ask"] = evt.Ask
		base["bid_size"] = evt.BidSize
		base["ask_size"] = evt.AskSize
		return base
	}
}

func (k *KafkaStream) codecForChannel(channel string) (*goavro.Codec, error) {
	k.mu.Lock()
	defer k.mu.Unlock()

	if codec, ok := k.codecs[channel]; ok {
		return codec, nil
	}

	schema := schemaForChannel(channel)
	codec, err := goavro.NewCodec(schema)
	if err != nil {
		return nil, fmt.Errorf("avro codec init failed channel=%s: %w", channel, err)
	}
	k.codecs[channel] = codec
	return codec, nil
}

func schemaForChannel(channel string) string {
	switch normalizeChannel(channel) {
	case "trades":
		return `{
	  "type":"record",
	  "name":"MarketTradeEventV1",
	  "namespace":"marketlens.avro",
	  "fields":[
	    {"name":"instrument_id","type":["null","string"],"default":null},
	    {"name":"symbol","type":"string"},
	    {"name":"exchange","type":"string"},
	    {"name":"source","type":"string"},
	    {"name":"currency","type":"string"},
	    {"name":"event_type","type":"string"},
	    {"name":"event_time","type":"long"},
	    {"name":"ingest_time","type":"long"},
	    {"name":"sequence","type":"long"},
	    {"name":"price","type":"double"},
	    {"name":"size","type":"double"},
	    {"name":"is_synthetic","type":"boolean"},
	    {"name":"quality","type":"string"},
	    {"name":"schema_ver","type":"int"}
	  ]
	}`
	case "quotes":
		return `{
	  "type":"record",
	  "name":"MarketQuoteEventV1",
	  "namespace":"marketlens.avro",
	  "fields":[
	    {"name":"instrument_id","type":["null","string"],"default":null},
	    {"name":"symbol","type":"string"},
	    {"name":"exchange","type":"string"},
	    {"name":"source","type":"string"},
	    {"name":"currency","type":"string"},
	    {"name":"event_type","type":"string"},
	    {"name":"event_time","type":"long"},
	    {"name":"ingest_time","type":"long"},
	    {"name":"sequence","type":"long"},
	    {"name":"bid","type":"double"},
	    {"name":"ask","type":"double"},
	    {"name":"bid_size","type":"double","default":0},
	    {"name":"ask_size","type":"double","default":0},
	    {"name":"is_synthetic","type":"boolean"},
	    {"name":"quality","type":"string"},
	    {"name":"schema_ver","type":"int"}
	  ]
	}`
	case "snapshots":
		return `{
	  "type":"record",
	  "name":"MarketSnapshotEventV1",
	  "namespace":"marketlens.avro",
	  "fields":[
	    {"name":"instrument_id","type":["null","string"],"default":null},
	    {"name":"symbol","type":"string"},
	    {"name":"exchange","type":"string"},
	    {"name":"source","type":"string"},
	    {"name":"currency","type":"string"},
	    {"name":"event_type","type":"string"},
	    {"name":"event_time","type":"long"},
	    {"name":"ingest_time","type":"long"},
	    {"name":"sequence","type":"long"},
	    {"name":"price","type":"double"},
	    {"name":"bid","type":"double"},
	    {"name":"ask","type":"double"},
	    {"name":"bid_size","type":"double","default":0},
	    {"name":"ask_size","type":"double","default":0},
	    {"name":"is_synthetic","type":"boolean"},
	    {"name":"quality","type":"string"},
	    {"name":"schema_ver","type":"int"}
	  ]
	}`
	default:
		return `{
	  "type":"record",
	  "name":"MarketEventV1",
	  "namespace":"marketlens.avro",
	  "fields":[
	    {"name":"instrument_id","type":["null","string"],"default":null},
	    {"name":"symbol","type":"string"},
	    {"name":"exchange","type":"string"},
	    {"name":"source","type":"string"},
	    {"name":"currency","type":"string"},
	    {"name":"event_type","type":"string"},
	    {"name":"event_time","type":"long"},
	    {"name":"ingest_time","type":"long"},
	    {"name":"sequence","type":"long"},
	    {"name":"price","type":"double"},
	    {"name":"size","type":"double"},
	    {"name":"bid","type":"double"},
	    {"name":"ask","type":"double"},
	    {"name":"bid_size","type":"double","default":0},
	    {"name":"ask_size","type":"double","default":0},
	    {"name":"is_synthetic","type":"boolean"},
	    {"name":"quality","type":"string"},
	    {"name":"schema_ver","type":"int"}
	  ]
	}`
	}
}

func normalizeChannel(channel string) string {
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "trades", "quotes", "bars", "meta", "snapshots", "raw", "invalid":
		return strings.ToLower(strings.TrimSpace(channel))
	case "snapshot":
		return "snapshots"
	default:
		return "meta"
	}
}

func normalizeKafkaEvent(evt connectors.MarketEvent) connectors.MarketEvent {
	evt.Symbol = strings.ToUpper(strings.TrimSpace(evt.Symbol))
	evt.Source = strings.ToLower(strings.TrimSpace(evt.Source))
	evt.EventType = strings.ToLower(strings.TrimSpace(evt.EventType))
	if evt.Symbol == "" {
		evt.Symbol = "UNKNOWN"
	}
	if evt.Source == "" {
		evt.Source = "unknown"
	}
	if evt.EventType == "" {
		evt.EventType = "s"
	}
	evt.Exchange = strings.ToUpper(strings.TrimSpace(evt.Exchange))
	if evt.Exchange == "" {
		evt.Exchange = defaultExchangeForKafkaSource(evt.Source)
	}
	evt.Currency = strings.ToUpper(strings.TrimSpace(evt.Currency))
	if evt.Currency == "" {
		evt.Currency = defaultCurrencyForKafkaSource(evt.Source)
	}
	return evt
}

func defaultCurrencyForKafkaSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "INR"
	case "alpaca", "nasdaq", "sec", "economic":
		return "USD"
	default:
		return ""
	}
}

func defaultExchangeForKafkaSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func exchangeForKafkaEvent(evt connectors.MarketEvent) string {
	if ex := strings.ToUpper(strings.TrimSpace(evt.Exchange)); ex != "" {
		return ex
	}
	switch strings.ToLower(strings.TrimSpace(evt.Source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return "UNKNOWN"
	}
}
