package streaming

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"marketlens/data/connectors"
	heatmapengine "marketlens/data/engines/heatmap"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linkedin/goavro/v2"
	"github.com/segmentio/kafka-go"
)

// KafkaMarketProcessor consumes provider market topics and fans out to in-process sinks.
// Pipeline: Kafka -> Candle + Redis + ClickHouse (+ Postgres bars).
type KafkaMarketProcessor struct {
	readers    []*kafka.Reader
	channels   []string
	source     string
	codecs     map[string]*goavro.Codec
	invalidW   *kafka.Writer
	redis      *RedisStream
	candles    *CandleBuilderEngine
	heatmap    *heatmapengine.HeatmapEngine
	clickhouse *ClickHouseStream
	postgres   *PostgresStream
	wg         sync.WaitGroup
	closeOnce  sync.Once
	decodedCount     int64
	indicesDecodedCount int64
	decodeErrorCount int64
	publishErrorCount int64
	invalidPublishCount int64
	lastKafkaLagMs int64
}

func NewKafkaMarketProcessor(
	brokers []string,
	topicPrefix string,
	source string,
	groupID string,
	redis *RedisStream,
	clickhouse *ClickHouseStream,
	postgres *PostgresStream,
) (*KafkaMarketProcessor, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers are required for market processor")
	}
	topicPrefix = strings.TrimSpace(topicPrefix)
	if topicPrefix == "" {
		topicPrefix = "market"
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		groupID = "marketlens_stream_processor_" + src
	}

	channels := []string{"trades", "quotes", "bars", "meta", "snapshots", "indices"}
	if src == "nse" {
		// NSE connector publishes derived trades + snapshots + index heatmap payloads.
		// Avoid binding consumers to channels that may never be created.
		channels = []string{"trades", "snapshots", "indices", "calendar_announcements", "calendar_actions"}
	} else if src == "alpaca" {
		// Alpaca connector publishes trades/quotes/snapshots/meta.
		// Avoid binding to channels that are not produced.
		channels = []string{"trades", "quotes", "meta", "snapshots"}
	}
	readers := make([]*kafka.Reader, 0, len(channels))
	for _, channel := range channels {
		topic := fmt.Sprintf("%s.%s.%s", topicPrefix, src, channel)
		startOffset := kafka.LastOffset
		if src == "nse" {
			switch channel {
			case "calendar_announcements", "calendar_actions", "calendar_events":
				// Calendar snapshots are periodic and relatively low-volume; consuming from
				// earliest prevents startup races where producer publishes before consumer attaches.
				startOffset = kafka.FirstOffset
			}
		}
		readers = append(readers, kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			GroupID:        groupID,
			Topic:          topic,
			MinBytes:       1,
			MaxBytes:       10e6,
			CommitInterval: time.Second,
			StartOffset:    startOffset,
		}))
	}

	codecs := make(map[string]*goavro.Codec, len(channels))
	for _, channel := range channels {
		codec, err := goavro.NewCodec(schemaForChannel(channel))
		if err != nil {
			for _, reader := range readers {
				_ = reader.Close()
			}
			return nil, fmt.Errorf("kafka processor avro codec init failed channel=%s: %w", channel, err)
		}
		codecs[channel] = codec
	}

	return &KafkaMarketProcessor{
		readers:    readers,
		channels:   channels,
		source:     src,
		codecs:     codecs,
		invalidW: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  fmt.Sprintf("%s.%s.invalid", topicPrefix, src),
			Balancer:               &kafka.Hash{},
			RequiredAcks:           kafka.RequireAll,
			BatchSize:              1000,
			BatchTimeout:           10 * time.Millisecond,
			Compression:            kafka.Snappy,
			AllowAutoTopicCreation: true,
			Async:                  true,
		},
		redis:      redis,
		candles:    NewCandleBuilderEngine(redis),
		heatmap:    heatmapengine.NewHeatmapEngineDefault(),
		clickhouse: clickhouse,
		postgres:   postgres,
	}, nil
}

func (p *KafkaMarketProcessor) Run(ctx context.Context) error {
	if p == nil {
		return nil
	}
	// Safeguard: if processor restarts after partial sink write failures,
	// replay latest Redis snapshot into Postgres before consuming new Kafka messages.
	if p.redis != nil && p.postgres != nil {
		replayCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := p.replayLatestRedisToPostgres(replayCtx); err != nil {
			log.Printf("kafka processor replay warning source=%s: %v", p.source, err)
		}
		cancel()
	}
	if p.candles != nil {
		p.candles.Start()
	}
	errCh := make(chan error, len(p.readers))
	for i, reader := range p.readers {
		channel := p.channels[i]
		p.wg.Add(1)
		go p.readLoop(ctx, reader, channel, errCh)
	}

	select {
	case <-ctx.Done():
		_ = p.Close()
		return nil
	case err := <-errCh:
		_ = p.Close()
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
}

func (p *KafkaMarketProcessor) readLoop(ctx context.Context, reader *kafka.Reader, channel string, errCh chan<- error) {
	defer p.wg.Done()
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return
			}
			select {
			case errCh <- fmt.Errorf("kafka processor read failed channel=%s: %w", channel, err):
			default:
			}
			return
		}
		if !msg.Time.IsZero() {
			lagMs := time.Since(msg.Time).Milliseconds()
			if lagMs < 0 {
				lagMs = 0
			}
			atomic.StoreInt64(&p.lastKafkaLagMs, lagMs)
		}

		if isCalendarChannel(channel) {
			record, derr := p.decodeCalendarEvent(channel, msg.Value)
			if derr != nil {
				atomic.AddInt64(&p.decodeErrorCount, 1)
				_ = p.publishInvalid(ctx, channel, msg, derr)
				continue
			}
			if err := validateCalendarEventRecord(record); err != nil {
				atomic.AddInt64(&p.decodeErrorCount, 1)
				_ = p.publishInvalid(ctx, channel, msg, err)
				continue
			}
			atomic.AddInt64(&p.decodedCount, 1)
			if err := p.publishCalendarToSinks(ctx, channel, record); err != nil {
				atomic.AddInt64(&p.publishErrorCount, 1)
				_ = p.publishInvalid(ctx, channel, msg, err)
				select {
				case errCh <- err:
				default:
				}
				return
			}
			continue
		}

		evt, err := p.decodeEvent(channel, msg.Value)
		if strings.EqualFold(channel, "indices") {
			record, derr := decodeIndexHeatmapRecord(msg.Value, p.codecs[channel])
			if derr != nil {
				atomic.AddInt64(&p.decodeErrorCount, 1)
				_ = p.publishInvalid(ctx, channel, msg, derr)
				continue
			}
			if err := validateIndexHeatmapRecord(record); err != nil {
				atomic.AddInt64(&p.decodeErrorCount, 1)
				_ = p.publishInvalid(ctx, channel, msg, err)
				continue
			}
			if p.heatmap != nil {
				snapshot, deltas, ingestErr := p.heatmap.IngestRecordWithDeltas(record)
				if ingestErr != nil {
					atomic.AddInt64(&p.publishErrorCount, 1)
					_ = p.publishInvalid(ctx, channel, msg, ingestErr)
					continue
				}
				if p.redis != nil {
					sectors, sectorErr := p.heatmap.BuildGlobalSectorView()
					if sectorErr != nil {
						atomic.AddInt64(&p.publishErrorCount, 1)
						_ = p.publishInvalid(ctx, channel, msg, sectorErr)
						continue
					}
					summary := map[string]any{
						"index_name":    snapshot.IndexName,
						"timestamp":     snapshot.Timestamp,
						"generated_at":  snapshot.GeneratedAt,
						"summary":       snapshot.Summary,
						"sectors_count": len(sectors),
					}
					globalDelta, _ := p.heatmap.LatestGlobalDelta()
					if redisErr := p.redis.PublishHeatmapViews(ctx, snapshot.IndexName, snapshot, sectors, summary, deltas, globalDelta); redisErr != nil {
						atomic.AddInt64(&p.publishErrorCount, 1)
						_ = p.publishInvalid(ctx, channel, msg, redisErr)
						continue
					}
				}
			}
			atomic.AddInt64(&p.indicesDecodedCount, 1)
			continue
		}
		if err != nil {
			atomic.AddInt64(&p.decodeErrorCount, 1)
			_ = p.publishInvalid(ctx, channel, msg, err)
			continue
		}
		if err := validateMarketEvent(evt); err != nil {
			atomic.AddInt64(&p.decodeErrorCount, 1)
			_ = p.publishInvalid(ctx, channel, msg, err)
			continue
		}
		atomic.AddInt64(&p.decodedCount, 1)
		if err := p.publishToSinks(ctx, evt); err != nil {
			atomic.AddInt64(&p.publishErrorCount, 1)
			_ = p.publishInvalid(ctx, channel, msg, err)
			select {
			case errCh <- err:
			default:
			}
			return
		}
	}
}

func isCalendarChannel(channel string) bool {
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "calendar_announcements", "calendar_actions", "calendar_events", "events":
		return true
	default:
		return false
	}
}

func (p *KafkaMarketProcessor) decodeCalendarEvent(channel string, wire []byte) (map[string]any, error) {
	if len(wire) < 5 {
		return nil, errors.New("invalid calendar avro payload")
	}
	if wire[0] != 0 {
		return nil, errors.New("invalid calendar avro magic byte")
	}
	_ = binary.BigEndian.Uint32(wire[1:5])

	codec, ok := p.codecs[channel]
	if !ok || codec == nil {
		return nil, fmt.Errorf("missing codec for channel=%s", channel)
	}
	native, _, err := codec.NativeFromBinary(wire[5:])
	if err != nil {
		return nil, err
	}
	record, ok := native.(map[string]any)
	if !ok {
		return nil, errors.New("invalid calendar avro record payload")
	}
	return record, nil
}

func validateCalendarEventRecord(record map[string]any) error {
	if record == nil {
		return errors.New("invalid calendar payload: nil")
	}
	if strings.TrimSpace(asString(record["event_id"])) == "" {
		return errors.New("invalid calendar payload: missing event_id")
	}
	op := strings.ToLower(strings.TrimSpace(asString(record["op"])))
	switch op {
	case "insert", "update", "delete":
	default:
		return errors.New("invalid calendar payload: bad op")
	}
	return nil
}

func (p *KafkaMarketProcessor) publishCalendarToSinks(ctx context.Context, channel string, record map[string]any) error {
	normalizeCalendarRecordTextField(record)
	normalizeCalendarRecordAttachmentField(record)

	if p.redis != nil {
		if err := p.redis.PublishCalendarEvent(ctx, p.source, channel, record); err != nil {
			return fmt.Errorf("redis calendar publish failed: %w", err)
		}
	}
	if p.postgres != nil {
		if err := p.postgres.PublishCalendarEvent(ctx, channel, record); err != nil {
			return fmt.Errorf("postgres calendar publish failed: %w", err)
		}
	}
	return nil
}

func normalizeCalendarRecordTextField(record map[string]any) {
	if record == nil {
		return
	}
	text := strings.TrimSpace(asString(record["attachment_text"]))
	if text == "" {
		text = strings.TrimSpace(asString(record["attchmntText"]))
	}
	if text == "" {
		text = strings.TrimSpace(asString(record["attachmentText"]))
	}
	if text != "" {
		record["attachment_text"] = text
	}

	delete(record, "attchmntText")
	delete(record, "attachmentText")
	delete(record, "announcementText")
	delete(record, "announcement_text")
}

func normalizeCalendarRecordAttachmentField(record map[string]any) {
	if record == nil {
		return
	}
	attachment := strings.TrimSpace(asString(record["attachment_url"]))
	if attachment == "" {
		attachment = strings.TrimSpace(asString(record["attachment_uri"]))
	}
	if attachment == "" {
		attachment = strings.TrimSpace(asString(record["attachmentUrl"]))
	}
	if attachment == "" {
		attachment = strings.TrimSpace(asString(record["attachmentUri"]))
	}
	if attachment == "" {
		attachment = strings.TrimSpace(asString(record["attchmntFile"]))
	}
	if attachment != "" {
		record["attachment_url"] = attachment
	}

	delete(record, "attachment_uri")
	delete(record, "attachmentUrl")
	delete(record, "attachmentUri")
	delete(record, "attchmntFile")
}

func (p *KafkaMarketProcessor) decodeEvent(channel string, wire []byte) (connectors.MarketEvent, error) {
	if strings.EqualFold(channel, "indices") {
		return connectors.MarketEvent{}, nil
	}
	if len(wire) < 5 {
		return connectors.MarketEvent{}, errors.New("invalid kafka avro payload")
	}
	if wire[0] != 0 {
		return connectors.MarketEvent{}, errors.New("invalid kafka avro magic byte")
	}
	_ = binary.BigEndian.Uint32(wire[1:5]) // schema id currently not used for routing.

	codec, ok := p.codecs[channel]
	if !ok || codec == nil {
		return connectors.MarketEvent{}, fmt.Errorf("missing codec for channel=%s", channel)
	}
	native, _, err := codec.NativeFromBinary(wire[5:])
	if err != nil {
		return connectors.MarketEvent{}, err
	}
	record, ok := native.(map[string]any)
	if !ok {
		return connectors.MarketEvent{}, errors.New("invalid avro record payload")
	}

	evt := connectors.MarketEvent{
		InstrumentID: asString(record["instrument_id"]),
		Symbol:       strings.ToUpper(strings.TrimSpace(asString(record["symbol"]))),
		Exchange:     strings.ToUpper(strings.TrimSpace(asString(record["exchange"]))),
		Source:       strings.ToLower(strings.TrimSpace(asString(record["source"]))),
		Currency:     strings.ToUpper(strings.TrimSpace(asString(record["currency"]))),
		EventType:    strings.ToLower(strings.TrimSpace(asString(record["event_type"]))),
		EventTime:    asInt64(record["event_time"]),
		IngestTime:   asInt64(record["ingest_time"]),
		Sequence:     asInt64(record["sequence"]),
		Price:        asFloat64(record["price"]),
		Size:         asFloat64(record["size"]),
		Bid:          asFloat64(record["bid"]),
		Ask:          asFloat64(record["ask"]),
		BidSize:      asFloat64(record["bid_size"]),
		AskSize:      asFloat64(record["ask_size"]),
		IsSynthetic:  asBool(record["is_synthetic"]),
		Quality:      asString(record["quality"]),
	}
	if evt.EventType == "" {
		evt.EventType = defaultEventTypeForChannel(channel)
	}
	return evt, nil
}

func (p *KafkaMarketProcessor) publishToSinks(ctx context.Context, evt connectors.MarketEvent) error {
	if p.candles != nil {
		if err := p.candles.Publish(ctx, evt); err != nil {
			return fmt.Errorf("candle builder publish failed: %w", err)
		}
	}
	if p.redis != nil {
		if err := p.redis.Publish(ctx, evt); err != nil {
			return fmt.Errorf("redis publish failed: %w", err)
		}
	}
	if p.clickhouse != nil {
		if err := p.clickhouse.Publish(ctx, evt); err != nil {
			// ClickHouse is an auxiliary analytics sink for this realtime path.
			// Keep Kafka->Redis/WebSocket flow alive when ClickHouse is unavailable/misconfigured.
			log.Printf("kafka processor sink warning: clickhouse publish failed source=%s symbol=%s: %v", evt.Source, evt.Symbol, err)
		}
	}
	if p.postgres != nil {
		if err := p.postgres.Publish(ctx, evt); err != nil {
			// Keep realtime flow (Kafka->Redis/WS) alive when Postgres sink is unavailable/migrating.
			log.Printf("kafka processor sink warning: postgres publish failed source=%s symbol=%s: %v", evt.Source, evt.Symbol, err)
		}
	}
	return nil
}

func (p *KafkaMarketProcessor) Close() error {
	if p == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		if p.candles != nil {
			p.candles.Close()
		}
		for _, reader := range p.readers {
			_ = reader.Close()
		}
		if p.invalidW != nil {
			_ = p.invalidW.Close()
		}
		p.wg.Wait()
	})
	return nil
}

func (p *KafkaMarketProcessor) Metrics() map[string]int64 {
	out := map[string]int64{
		"decoded_total":         atomic.LoadInt64(&p.decodedCount),
		"indices_decoded_total": atomic.LoadInt64(&p.indicesDecodedCount),
		"decode_errors_total":   atomic.LoadInt64(&p.decodeErrorCount),
		"publish_errors_total":  atomic.LoadInt64(&p.publishErrorCount),
		"invalid_published_total": atomic.LoadInt64(&p.invalidPublishCount),
		"kafka_lag_ms":          atomic.LoadInt64(&p.lastKafkaLagMs),
	}
	if p.heatmap != nil {
		for k, v := range p.heatmap.Metrics() {
			out["heatmap_"+k] = v
		}
	}
	return out
}

func (p *KafkaMarketProcessor) replayLatestRedisToPostgres(ctx context.Context) error {
	if p == nil || p.redis == nil || p.postgres == nil {
		return nil
	}
	const replayLimit = 5000
	rows, err := p.redis.LatestSnapshot(ctx, replayLimit, p.source)
	if err != nil {
		return fmt.Errorf("redis snapshot read failed: %w", err)
	}
	for _, row := range rows {
		evt := connectors.MarketEvent{
			InstrumentID: strings.TrimSpace(asString(row["instrument_id"])),
			Symbol:       strings.ToUpper(strings.TrimSpace(asString(row["symbol"]))),
			Exchange:     strings.ToUpper(strings.TrimSpace(asString(row["exchange"]))),
			Source:       strings.ToLower(strings.TrimSpace(asString(row["source"]))),
			Currency:     strings.ToUpper(strings.TrimSpace(asString(row["currency"]))),
			EventType:    strings.ToLower(strings.TrimSpace(asString(row["event_type"]))),
			EventTime:    asInt64(row["event_time"]),
			IngestTime:   asInt64(row["ingest_time"]),
			Sequence:     asInt64(row["sequence"]),
			Price:        asFloat64(row["price"]),
			Size:         asFloat64(row["size"]),
			Bid:          asFloat64(row["bid"]),
			Ask:          asFloat64(row["ask"]),
			BidSize:      asFloat64(row["bid_size"]),
			AskSize:      asFloat64(row["ask_size"]),
			Quality:      strings.TrimSpace(asString(row["quality"])),
		}
		if evt.InstrumentID == "" || evt.Symbol == "" || evt.Source == "" || evt.EventType == "" || evt.EventTime <= 0 {
			continue
		}
		if err := p.postgres.Publish(ctx, evt); err != nil {
			return fmt.Errorf("postgres replay publish failed symbol=%s: %w", evt.Symbol, err)
		}
	}
	return nil
}

func (p *KafkaMarketProcessor) LatestHeatmap(indexName string) (heatmapengine.HeatmapSnapshot, bool) {
	if p == nil || p.heatmap == nil {
		return heatmapengine.HeatmapSnapshot{}, false
	}
	return p.heatmap.Latest(indexName)
}

func (p *KafkaMarketProcessor) AllHeatmaps() map[string]heatmapengine.HeatmapSnapshot {
	if p == nil || p.heatmap == nil {
		return map[string]heatmapengine.HeatmapSnapshot{}
	}
	return p.heatmap.AllLatest()
}

func decodeIndexHeatmapRecord(wire []byte, codec *goavro.Codec) (map[string]any, error) {
	if len(wire) < 5 {
		return nil, errors.New("invalid indices avro payload")
	}
	if wire[0] != 0 {
		return nil, errors.New("invalid indices avro magic byte")
	}
	_ = binary.BigEndian.Uint32(wire[1:5]) // schema id
	if codec == nil {
		return nil, errors.New("missing codec for indices channel")
	}
	native, _, err := codec.NativeFromBinary(wire[5:])
	if err != nil {
		return nil, err
	}
	record, ok := native.(map[string]any)
	if !ok {
		return nil, errors.New("invalid indices avro record payload")
	}
	return record, nil
}

func validateIndexHeatmapRecord(record map[string]any) error {
	if record == nil {
		return errors.New("invalid indices avro record payload")
	}
	indexName := strings.TrimSpace(asString(record["index_name"]))
	if indexName == "" {
		return errors.New("invalid indices payload: missing index_name")
	}
	timestamp := strings.TrimSpace(asString(record["timestamp"]))
	if timestamp == "" {
		return errors.New("invalid indices payload: missing timestamp")
	}
	rawConstituents, ok := record["constituents"].([]any)
	if !ok || len(rawConstituents) == 0 {
		return errors.New("invalid indices payload: missing constituents")
	}
	return nil
}

func (p *KafkaMarketProcessor) publishInvalid(ctx context.Context, channel string, msg kafka.Message, reason error) error {
	if p == nil || p.invalidW == nil {
		return nil
	}
	body := map[string]any{
		"channel": channel,
		"topic":   msg.Topic,
		"key":     string(msg.Key),
		"reason":  strings.TrimSpace(reason.Error()),
		"time":    time.Now().UTC().Format(time.RFC3339Nano),
		"headers": headersToMap(msg.Headers),
		"value_b64": encodeBase64(msg.Value),
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	atomic.AddInt64(&p.invalidPublishCount, 1)
	return p.invalidW.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key,
		Value: raw,
		Time:  time.Now().UTC(),
		Headers: []kafka.Header{
			{Key: "type", Value: []byte("dlq")},
			{Key: "channel", Value: []byte(channel)},
		},
	})
}

func headersToMap(in []kafka.Header) map[string]string {
	out := make(map[string]string, len(in))
	for _, h := range in {
		out[strings.TrimSpace(h.Key)] = string(h.Value)
	}
	return out
}

func encodeBase64(in []byte) string {
	if len(in) == 0 {
		return ""
	}
	const table = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	var buf bytes.Buffer
	buf.Grow(((len(in) + 2) / 3) * 4)
	for i := 0; i < len(in); i += 3 {
		var b0, b1, b2 byte
		b0 = in[i]
		hasB1 := i+1 < len(in)
		hasB2 := i+2 < len(in)
		if hasB1 {
			b1 = in[i+1]
		}
		if hasB2 {
			b2 = in[i+2]
		}
		buf.WriteByte(table[b0>>2])
		buf.WriteByte(table[((b0&0x03)<<4)|(b1>>4)])
		if hasB1 {
			buf.WriteByte(table[((b1&0x0f)<<2)|(b2>>6)])
		} else {
			buf.WriteByte('=')
		}
		if hasB2 {
			buf.WriteByte(table[b2&0x3f])
		} else {
			buf.WriteByte('=')
		}
	}
	return buf.String()
}

func defaultEventTypeForChannel(channel string) string {
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "trades":
		return "t"
	case "quotes":
		return "q"
	case "snapshots", "snapshot":
		return "snapshot"
	case "bars":
		return "b"
	default:
		return "s"
	}
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case map[string]any:
		// Avro unions may decode into {"string":"..."}.
		if raw, ok := t["string"]; ok {
			return asString(raw)
		}
	case nil:
		return ""
	}
	return fmt.Sprintf("%v", v)
}

func asInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int32:
		return int64(t)
	case int:
		return int64(t)
	case float64:
		return int64(t)
	case map[string]any:
		if raw, ok := t["long"]; ok {
			return asInt64(raw)
		}
	case nil:
		return 0
	}
	return 0
}

func asFloat64(v any) float64 {
	switch t := v.(type) {
	case float64:
		return t
	case float32:
		return float64(t)
	case int64:
		return float64(t)
	case int32:
		return float64(t)
	case int:
		return float64(t)
	case map[string]any:
		if raw, ok := t["double"]; ok {
			return asFloat64(raw)
		}
	case nil:
		return 0
	}
	return 0
}

func asBool(v any) bool {
	switch t := v.(type) {
	case bool:
		return t
	case map[string]any:
		if raw, ok := t["boolean"]; ok {
			return asBool(raw)
		}
	}
	return false
}

func validateMarketEvent(evt connectors.MarketEvent) error {
	if strings.TrimSpace(evt.InstrumentID) == "" {
		return errors.New("invalid event: missing instrument_id")
	}
	if strings.TrimSpace(evt.Symbol) == "" {
		return errors.New("invalid event: missing symbol")
	}
	if strings.TrimSpace(evt.Source) == "" {
		return errors.New("invalid event: missing source")
	}
	if strings.TrimSpace(evt.EventType) == "" {
		return errors.New("invalid event: missing event type")
	}
	if evt.EventTime <= 0 {
		return errors.New("invalid event: missing event time")
	}
	if evt.IsSynthetic && strings.ToLower(strings.TrimSpace(evt.EventType)) == "t" {
		return errors.New("invalid event: synthetic trade not allowed")
	}
	if evt.Size < 0 {
		return errors.New("invalid event: negative size")
	}
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	switch eventType {
	case "t":
		if evt.Price <= 0 {
			return errors.New("invalid trade event: price must be > 0")
		}
		if evt.Size <= 0 && strings.ToLower(strings.TrimSpace(evt.Source)) != "nse" {
			return errors.New("invalid trade event: size must be > 0")
		}
	case "q":
		if evt.Bid <= 0 || evt.Ask <= 0 || evt.Ask < evt.Bid {
			return errors.New("invalid quote event: bid/ask must be valid")
		}
	case "snapshot":
		if evt.Price <= 0 && (evt.Bid <= 0 || evt.Ask <= 0) {
			return errors.New("invalid snapshot event: need price or valid bid/ask")
		}
		if evt.Bid > 0 && evt.Ask > 0 && evt.Ask < evt.Bid {
			return errors.New("invalid snapshot event: ask must be >= bid")
		}
	}
	return nil
}

