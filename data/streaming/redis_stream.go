package streaming

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"marketlens/data/connectors"
	heatmapengine "marketlens/data/engines/heatmap"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisStream struct {
	Key                  string
	ltpKey               string
	bboKey               string
	calendarKeyPrefix    string
	lastCandlePrefix     string
	finalCandlePrefix    string
	updatesChannel       string
	candleUpdatesPrefix  string
	hashTTL              time.Duration
	client               *redis.Client
	heatmapPublishOK     int64
	heatmapPublishFail   int64
	redisRetryCount      int64
}

const (
	redisOpTimeout           = 2 * time.Second
	maxHeatmapPayloadSz      = 1_000_000
	heatmapIndexesSetKey     = "heatmap:indexes"
	heatmapGlobalSectorKey   = "heatmap:sector:ALL"
	heatmapSnapshotWriteEvery = int64(10)
	heatmapReplayStreamPrefix = "heatmap:replay"
	heatmapReplayMaxLen       = int64(512)
	heatmapReplayReadMax      = int64(256)
)

func NewRedisStream(addr, key string) *RedisStream {
	base := strings.TrimSpace(key)
	if base == "" {
		base = "market.price.latest"
	}
	return &RedisStream{
		Key:                  base,
		ltpKey:               base + ":ltp",
		bboKey:               base + ":bbo",
		calendarKeyPrefix:    base + ":calendar",
		lastCandlePrefix:     base + ":candle",
		finalCandlePrefix:    base + ":candle_final",
		updatesChannel:       base + ":updates",
		candleUpdatesPrefix:  base + ":candles:updates",
		// Keep latest cache indefinitely. This prevents false "market closed/no data"
		// behavior when upstream is temporarily blocked (e.g. NSE 403).
		hashTTL:              0,
		client: redis.NewClient(&redis.Options{
			Addr:         addr,
			PoolSize:     50,
			MinIdleConns: 10,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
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
	// Snapshot events are synthetic by design and should still refresh cache layers.
	if evt.IsSynthetic && eventType != "snapshot" {
		return nil
	}
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	if symbol == "" {
		return nil
	}
	instrumentID := strings.TrimSpace(evt.InstrumentID)
	if instrumentID == "" {
		// Canonical identity across connectors/kafka is instrument_id.
		// Skip cache update when identity is missing instead of falling back to symbol.
		return nil
	}
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	exchange := defaultExchangeForSource(evt)
	quality := strings.TrimSpace(evt.Quality)

	if evt.Bid > 0 && evt.Ask > 0 && evt.Ask >= evt.Bid {
		if err := r.publishBidAsk(ctx, instrumentID, symbol, source, exchange, currency, eventType, evt.EventTime, evt.IngestTime, evt.Sequence, evt.Bid, evt.Ask, quality); err != nil {
			return err
		}
	}

	price := evt.Price
	if (eventType == "q" || eventType == "snapshot") && price <= 0 && evt.Bid > 0 && evt.Ask > 0 && evt.Ask >= evt.Bid {
		price = (evt.Bid + evt.Ask) / 2.0
	}
	if price <= 0 {
		return nil
	}
	if err := r.publishLTP(ctx, instrumentID, symbol, source, exchange, currency, eventType, evt.EventTime, evt.IngestTime, evt.Sequence, price, evt.Size, quality); err != nil {
		return err
	}

	values := map[string]any{
		"instrument_id": instrumentID,
		"symbol":      symbol,
		"exchange":    exchange,
		"source":      source,
		"currency":    currency,
		"event_type":  eventType,
		"event_time":  evt.EventTime,
		"ingest_time": evt.IngestTime,
		"sequence":    evt.Sequence,
		"quality":     quality,
	}
	if !isQuoteEventType(eventType) {
		values["price"] = strconv.FormatFloat(price, 'f', -1, 64)
		if !isSnapshotEventType(eventType) {
			values["size"] = strconv.FormatFloat(evt.Size, 'f', -1, 64)
		}
	}
	if evt.Bid > 0 && !isTradeEventType(eventType) {
		values["bid"] = strconv.FormatFloat(evt.Bid, 'f', -1, 64)
	}
	if evt.Ask > 0 && !isTradeEventType(eventType) {
		values["ask"] = strconv.FormatFloat(evt.Ask, 'f', -1, 64)
	}
	if evt.BidSize > 0 && !isTradeEventType(eventType) {
		values["bid_size"] = strconv.FormatFloat(evt.BidSize, 'f', -1, 64)
	}
	if evt.AskSize > 0 && !isTradeEventType(eventType) {
		values["ask_size"] = strconv.FormatFloat(evt.AskSize, 'f', -1, 64)
	}

	packed, err := json.Marshal(values)
	if err != nil {
		return err
	}
	fieldKey := redisMarketFieldKey(source, instrumentID)
	if fieldKey == "" {
		return nil
	}
	legacyFieldKey := redisInstrumentFieldKey(instrumentID)
	shouldWrite, err := r.shouldUpsertByEventWithLegacy(ctx, r.Key, fieldKey, legacyFieldKey, evt.EventTime, evt.Sequence)
	if err != nil {
		return err
	}
	if !shouldWrite {
		return nil
	}

	pipe := r.client.Pipeline()
	pipe.HSet(ctx, r.Key, fieldKey, packed)
	if legacyFieldKey != "" && legacyFieldKey != fieldKey {
		pipe.HDel(ctx, r.Key, legacyFieldKey)
	}
	pipe.Persist(ctx, r.Key)
	r.queueHashExpiry(ctx, pipe, r.Key)
	pipe.Publish(ctx, r.updatesChannel, packed)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStream) PublishCalendarEvent(ctx context.Context, source string, channel string, record map[string]any) error {
	if r == nil || r.client == nil {
		return errors.New("redis client is not initialized")
	}
	if record == nil {
		return errors.New("calendar record is nil")
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = strings.ToLower(strings.TrimSpace(redisAsString(record["source"])))
	}
	if src == "" {
		src = "unknown"
	}
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "" {
		ch = "calendar_events"
	}
	eventID := strings.TrimSpace(redisAsString(record["event_id"]))
	if eventID == "" {
		return errors.New("calendar record missing event_id")
	}
	op := strings.ToLower(strings.TrimSpace(redisAsString(record["op"])))
	if op == "" {
		op = "update"
		record["op"] = op
	}

	announcement := strings.TrimSpace(redisAsString(firstNonEmptyMapValue(record,
		"attachment_text",
		"attchmntText",
		"announcementText",
	)))
	if announcement != "" {
		record["attachment_text"] = announcement
	}
	delete(record, "announcementText")
	delete(record, "attchmntText")
	delete(record, "attachmentText")
	delete(record, "announcement_text")

	attachment := strings.TrimSpace(redisAsString(firstNonEmptyMapValue(record,
		"attchmntFile",
		"attachmentUrl",
		"attachmentUri",
		"attachment_uri",
		"attachment_url",
	)))
	if attachment != "" {
		record["attachment_url"] = attachment
	}
	delete(record, "attachment_uri")
	delete(record, "attachmentUrl")
	delete(record, "attachmentUri")
	delete(record, "attchmntFile")

	body, err := json.Marshal(record)
	if err != nil {
		return err
	}

	baseKey := r.calendarCacheKey(src, ch)
	updatesChannel := r.calendarCacheUpdatesChannel(src, ch)
	fieldKey := strings.ToUpper(strings.TrimSpace(eventID))

	pipe := r.client.Pipeline()
	if op == "delete" {
		pipe.HDel(ctx, baseKey, fieldKey)
	} else {
		pipe.HSet(ctx, baseKey, fieldKey, body)
		pipe.Persist(ctx, baseKey)
		r.queueHashExpiry(ctx, pipe, baseKey)
	}
	pipe.Publish(ctx, updatesChannel, body)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStream) calendarCacheKey(source, channel string) string {
	base := strings.TrimSpace(r.calendarKeyPrefix)
	if base == "" {
		base = strings.TrimSpace(r.Key) + ":calendar"
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "" {
		ch = "calendar_events"
	}
	return fmt.Sprintf("%s:%s:%s", base, src, ch)
}

func (r *RedisStream) calendarCacheUpdatesChannel(source, channel string) string {
	return r.calendarCacheKey(source, channel) + ":updates"
}

func (r *RedisStream) SubscribeCalendarEvents(ctx context.Context, buffer int, source, channel string) (<-chan map[string]any, func(), error) {
	if r == nil || r.client == nil {
		return nil, nil, errors.New("redis client is not initialized")
	}
	if buffer <= 0 {
		buffer = 512
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	channels := parseCalendarChannels(channel)
	if len(channels) == 0 {
		channels = []string{"calendar_announcements", "calendar_actions"}
	}

	var (
		pubsub *redis.PubSub
		err    error
	)
	updateTopics := make([]string, 0, len(channels))
	for _, ch := range channels {
		updateTopics = append(updateTopics, r.calendarCacheUpdatesChannel(src, ch))
	}
	pubsub = r.client.Subscribe(ctx, updateTopics...)
	if pubsub == nil {
		return nil, nil, errors.New("redis pubsub is not initialized")
	}
	if _, err = pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}

	out := make(chan map[string]any, buffer)
	msgs := pubsub.Channel()
	done := make(chan struct{})
	go func() {
		defer close(out)
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}
				row := map[string]any{}
				if err := json.Unmarshal([]byte(msg.Payload), &row); err != nil {
					continue
				}
				if strings.TrimSpace(redisAsString(row["source"])) == "" {
					row["source"] = src
				}
				if strings.TrimSpace(redisAsString(row["calendar_channel"])) == "" {
					row["calendar_channel"] = calendarChannelFromUpdatesTopic(msg.Channel)
				}
				select {
				case out <- row:
				default:
				}
			}
		}
	}()
	cancel := func() {
		_ = pubsub.Close()
		<-done
	}
	return out, cancel, nil
}

func (r *RedisStream) LatestCalendarSnapshot(ctx context.Context, source, channel string, limit int) ([]map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	if limit <= 0 {
		limit = 200
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	channels := parseCalendarChannels(channel)
	if len(channels) == 0 {
		channels = []string{"calendar_announcements", "calendar_actions"}
	}

	rows := make([]map[string]any, 0, 256)
	for _, c := range channels {
		key := r.calendarCacheKey(src, c)
		rawRows, err := r.client.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, err
		}
		for _, raw := range rawRows {
			row := map[string]any{}
			if err := json.Unmarshal([]byte(raw), &row); err != nil {
				continue
			}
			if strings.TrimSpace(redisAsString(row["source"])) == "" {
				row["source"] = src
			}
			if strings.TrimSpace(redisAsString(row["calendar_channel"])) == "" {
				row["calendar_channel"] = c
			}
			rows = append(rows, row)
		}
	}

	sort.Slice(rows, func(i, j int) bool {
		iu := int64(toFloat(rows[i]["updated_at"]))
		ju := int64(toFloat(rows[j]["updated_at"]))
		if iu == ju {
			ie := strings.ToUpper(strings.TrimSpace(redisAsString(rows[i]["event_id"])))
			je := strings.ToUpper(strings.TrimSpace(redisAsString(rows[j]["event_id"])))
			return ie < je
		}
		return iu > ju
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func parseCalendarChannels(raw string) []string {
	selected := map[string]struct{}{}
	for _, part := range strings.Split(raw, ",") {
		ch := normalizeCalendarChannelToken(part)
		if ch == "" {
			continue
		}
		if ch == "all" {
			selected["calendar_announcements"] = struct{}{}
			selected["calendar_actions"] = struct{}{}
			continue
		}
		selected[ch] = struct{}{}
	}
	if len(selected) == 0 {
		return nil
	}
	preferred := []string{"calendar_announcements", "calendar_actions", "calendar_events"}
	out := make([]string, 0, len(selected))
	for _, ch := range preferred {
		if _, ok := selected[ch]; ok {
			out = append(out, ch)
		}
	}
	return out
}

func normalizeCalendarChannelToken(channel string) string {
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "announcements", "announcement", "calendar_announcements":
		return "calendar_announcements"
	case "actions", "action", "calendar_actions":
		return "calendar_actions"
	case "events", "event", "calendar_events":
		return "calendar_events"
	case "all", "*":
		return "all"
	default:
		return ""
	}
}

func firstNonEmptyMapValue(row map[string]any, keys ...string) any {
	for _, key := range keys {
		v, ok := row[key]
		if !ok {
			continue
		}
		s := strings.TrimSpace(redisAsString(v))
		if s == "" || s == "-" || strings.EqualFold(s, "null") || strings.EqualFold(s, "n/a") {
			continue
		}
		return v
	}
	return nil
}

func calendarChannelFromUpdatesTopic(topic string) string {
	t := strings.TrimSpace(topic)
	if t == "" {
		return ""
	}
	parts := strings.Split(t, ":")
	if len(parts) < 2 {
		return ""
	}
	idx := len(parts) - 2
	if idx < 0 || idx >= len(parts) {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(parts[idx]))
}

func (r *RedisStream) SubscribeMarket(ctx context.Context, buffer int) (<-chan connectors.MarketEvent, func(), error) {
	if r == nil || r.client == nil {
		return nil, nil, errors.New("redis client is not initialized")
	}
	if buffer <= 0 {
		buffer = 512
	}
	pubsub := r.client.Subscribe(ctx, r.updatesChannel)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}
	out := make(chan connectors.MarketEvent, buffer)
	msgs := pubsub.Channel()
	done := make(chan struct{})
	go func() {
		defer close(out)
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}
				evt, err := redisPayloadToMarketEvent(msg.Payload)
				if err != nil {
					continue
				}
				select {
				case out <- evt:
				default:
				}
			}
		}
	}()
	cancel := func() {
		_ = pubsub.Close()
		<-done
	}
	return out, cancel, nil
}

func (r *RedisStream) LatestSnapshot(ctx context.Context, limit int, source string) ([]map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	if limit <= 0 {
		limit = 200
	}
	source = strings.ToLower(strings.TrimSpace(source))
	rawRows, err := r.client.HGetAll(ctx, r.Key).Result()
	if err != nil {
		return nil, err
	}
	rows := make([]connectors.MarketEvent, 0, len(rawRows))
	for _, raw := range rawRows {
		evt, parseErr := redisPayloadToMarketEvent(raw)
		if parseErr != nil {
			continue
		}
		if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
			continue
		}
		rows = append(rows, evt)
	}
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
		row := map[string]any{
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
			"bid_size":      evt.BidSize,
			"ask_size":      evt.AskSize,
			"quality":       evt.Quality,
		}
		row = sanitizeLatestSnapshotRow(row)
		out = append(out, row)
	}
	return out, nil
}

func (r *RedisStream) PublishLastCandle(ctx context.Context, candle Candle) error {
	return r.publishCandle(ctx, r.lastCandlePrefix, candle)
}

func (r *RedisStream) PublishFinalCandle(ctx context.Context, candle Candle) error {
	return r.publishCandle(ctx, r.finalCandlePrefix, candle)
}

func (r *RedisStream) publishCandle(ctx context.Context, prefix string, candle Candle) error {
	if r == nil || r.client == nil {
		return errors.New("redis client is not initialized")
	}
	symbol := strings.ToUpper(strings.TrimSpace(candle.Symbol))
	if symbol == "" {
		return nil
	}
	interval := strings.TrimSpace(strings.ToLower(candle.Interval))
	if interval == "" {
		return nil
	}
	key := strings.TrimSpace(prefix) + ":" + interval
	payload := map[string]any{
		"instrument_id": strings.TrimSpace(candle.InstrumentID),
		"symbol":        symbol,
		"exchange":      strings.ToUpper(strings.TrimSpace(candle.Exchange)),
		"source":        strings.ToLower(strings.TrimSpace(candle.Source)),
		"currency":      strings.ToUpper(strings.TrimSpace(candle.Currency)),
		"interval":      interval,
		"start_time":    candle.StartTime,
		"end_time":      candle.EndTime,
		"event_time":    candle.EventTime,
		"updated_at":    candle.UpdatedAt,
		"open":          strconv.FormatFloat(candle.Open, 'f', -1, 64),
		"high":          strconv.FormatFloat(candle.High, 'f', -1, 64),
		"low":           strconv.FormatFloat(candle.Low, 'f', -1, 64),
		"close":         strconv.FormatFloat(candle.Close, 'f', -1, 64),
		"volume":        strconv.FormatFloat(candle.Volume, 'f', -1, 64),
		"trades_count":  candle.TradesCount,
		"vwap":          strconv.FormatFloat(candle.VWAP, 'f', -1, 64),
		"bid":           strconv.FormatFloat(candle.Bid, 'f', -1, 64),
		"ask":           strconv.FormatFloat(candle.Ask, 'f', -1, 64),
	}
	kind := "last"
	if strings.TrimSpace(prefix) == strings.TrimSpace(r.finalCandlePrefix) {
		kind = "final"
	}
	payload["candle_kind"] = kind
	fieldKey := redisInstrumentFieldKey(candle.InstrumentID)
	if fieldKey == "" {
		return nil
	}
	raw, err := r.client.HGet(ctx, key, fieldKey).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if raw != "" {
		prev := map[string]any{}
		if jsonErr := json.Unmarshal([]byte(raw), &prev); jsonErr == nil {
			prevStart := int64(toFloat(prev["start_time"]))
			prevUpdatedAt := int64(toFloat(prev["updated_at"]))
			if prevStart > candle.StartTime {
				return nil
			}
			if prevStart == candle.StartTime && prevUpdatedAt > candle.UpdatedAt {
				return nil
			}
		}
	}
	packed, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	pipe := r.client.Pipeline()
	pipe.HSet(ctx, key, fieldKey, packed)
	r.queueHashExpiry(ctx, pipe, key)
	publishSource := strings.ToLower(strings.TrimSpace(candle.Source))
	if publishSource == "" {
		publishSource = "unknown"
	}
	channel := r.candleUpdateChannel(publishSource, kind, interval)
	pipe.Publish(ctx, channel, packed)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStream) SubscribeCandles(ctx context.Context, buffer int, interval string, includeFinal bool, source string) (<-chan map[string]any, func(), error) {
	if r == nil || r.client == nil {
		return nil, nil, errors.New("redis client is not initialized")
	}
	if buffer <= 0 {
		buffer = 512
	}
	interval = strings.ToLower(strings.TrimSpace(interval))
	if interval == "" {
		interval = "1m"
	}
	source = strings.ToLower(strings.TrimSpace(source))
	sourcePattern := source
	if sourcePattern == "" {
		sourcePattern = "*"
	}
	patterns := []string{
		r.candleUpdateChannel(sourcePattern, "last", interval),
	}
	if includeFinal {
		patterns = append(patterns, r.candleUpdateChannel(sourcePattern, "final", interval))
	}

	pubsub := r.client.PSubscribe(ctx, patterns...)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}

	out := make(chan map[string]any, buffer)
	msgs := pubsub.Channel()
	done := make(chan struct{})

	go func() {
		defer close(out)
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}
				row := map[string]any{}
				if err := json.Unmarshal([]byte(msg.Payload), &row); err != nil {
					continue
				}
				if strings.TrimSpace(redisAsString(row["instrument_id"])) == "" {
					continue
				}
				if strings.TrimSpace(redisAsString(row["symbol"])) == "" {
					continue
				}
				if interval != "" && strings.ToLower(strings.TrimSpace(redisAsString(row["interval"]))) != interval {
					continue
				}
				if source != "" && strings.ToLower(strings.TrimSpace(redisAsString(row["source"]))) != source {
					continue
				}
				kind := strings.ToLower(strings.TrimSpace(redisAsString(row["candle_kind"])))
				if !includeFinal && kind == "final" {
					continue
				}
				select {
				case out <- row:
				default:
				}
			}
		}
	}()

	cancel := func() {
		_ = pubsub.Close()
		<-done
	}
	return out, cancel, nil
}

func (r *RedisStream) LatestCandleSnapshot(ctx context.Context, interval string, final bool, limit int, source string) ([]map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	if limit <= 0 {
		limit = 200
	}
	interval = strings.ToLower(strings.TrimSpace(interval))
	if interval == "" {
		interval = "1m"
	}
	source = strings.ToLower(strings.TrimSpace(source))

	prefix := r.lastCandlePrefix
	kind := "last"
	if final {
		prefix = r.finalCandlePrefix
		kind = "final"
	}
	key := strings.TrimSpace(prefix) + ":" + interval
	rawRows, err := r.client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(rawRows))
	for _, raw := range rawRows {
		row := map[string]any{}
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			continue
		}
		// Enforce new identity shape in snapshots.
		if strings.TrimSpace(redisAsString(row["instrument_id"])) == "" {
			continue
		}
		if strings.TrimSpace(redisAsString(row["symbol"])) == "" {
			continue
		}
		if source != "" && strings.ToLower(strings.TrimSpace(redisAsString(row["source"]))) != source {
			continue
		}
		row["candle_kind"] = kind
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		iu := int64(toFloat(rows[i]["updated_at"]))
		ju := int64(toFloat(rows[j]["updated_at"]))
		if iu == ju {
			return strings.ToUpper(strings.TrimSpace(redisAsString(rows[i]["symbol"]))) < strings.ToUpper(strings.TrimSpace(redisAsString(rows[j]["symbol"])))
		}
		return iu > ju
	})
	if len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func isCacheableEventType(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "t", "q", "snapshot":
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

func (r *RedisStream) publishLTP(
	ctx context.Context,
	instrumentID string,
	symbol string,
	source string,
	exchange string,
	currency string,
	eventType string,
	eventTime int64,
	ingestTime int64,
	sequence int64,
	price float64,
	size float64,
	quality string,
) error {
	if r == nil || r.client == nil {
		return errors.New("redis client is not initialized")
	}
	if price <= 0 || strings.TrimSpace(symbol) == "" {
		return nil
	}
	fieldKey := redisMarketFieldKey(source, instrumentID)
	if fieldKey == "" {
		return nil
	}
	legacyFieldKey := redisInstrumentFieldKey(instrumentID)
	shouldWrite, err := r.shouldUpsertByEventWithLegacy(ctx, r.ltpKey, fieldKey, legacyFieldKey, eventTime, sequence)
	if err != nil {
		return err
	}
	if !shouldWrite {
		return nil
	}
	values := map[string]any{
		"instrument_id": strings.TrimSpace(instrumentID),
		"symbol":        strings.ToUpper(strings.TrimSpace(symbol)),
		"exchange":      strings.ToUpper(strings.TrimSpace(exchange)),
		"source":        strings.ToLower(strings.TrimSpace(source)),
		"currency":      strings.ToUpper(strings.TrimSpace(currency)),
		"event_type":    strings.ToLower(strings.TrimSpace(eventType)),
		"event_time":    eventTime,
		"ingest_time":   ingestTime,
		"sequence":      sequence,
		"price":         strconv.FormatFloat(price, 'f', -1, 64),
		"size":          strconv.FormatFloat(size, 'f', -1, 64),
		"quality":       strings.TrimSpace(quality),
	}
	packed, err := json.Marshal(values)
	if err != nil {
		return err
	}
	pipe := r.client.Pipeline()
	pipe.HSet(ctx, r.ltpKey, fieldKey, packed)
	if legacyFieldKey != "" && legacyFieldKey != fieldKey {
		pipe.HDel(ctx, r.ltpKey, legacyFieldKey)
	}
	pipe.Persist(ctx, r.ltpKey)
	r.queueHashExpiry(ctx, pipe, r.ltpKey)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStream) publishBidAsk(
	ctx context.Context,
	instrumentID string,
	symbol string,
	source string,
	exchange string,
	currency string,
	eventType string,
	eventTime int64,
	ingestTime int64,
	sequence int64,
	bid float64,
	ask float64,
	quality string,
) error {
	if r == nil || r.client == nil {
		return errors.New("redis client is not initialized")
	}
	if bid <= 0 || ask <= 0 || ask < bid || strings.TrimSpace(symbol) == "" {
		return nil
	}
	fieldKey := redisMarketFieldKey(source, instrumentID)
	if fieldKey == "" {
		return nil
	}
	legacyFieldKey := redisInstrumentFieldKey(instrumentID)
	shouldWrite, err := r.shouldUpsertByEventWithLegacy(ctx, r.bboKey, fieldKey, legacyFieldKey, eventTime, sequence)
	if err != nil {
		return err
	}
	if !shouldWrite {
		return nil
	}
	values := map[string]any{
		"instrument_id": strings.TrimSpace(instrumentID),
		"symbol":        strings.ToUpper(strings.TrimSpace(symbol)),
		"exchange":      strings.ToUpper(strings.TrimSpace(exchange)),
		"source":        strings.ToLower(strings.TrimSpace(source)),
		"currency":      strings.ToUpper(strings.TrimSpace(currency)),
		"event_type":    strings.ToLower(strings.TrimSpace(eventType)),
		"event_time":    eventTime,
		"ingest_time":   ingestTime,
		"sequence":      sequence,
		"bid":           strconv.FormatFloat(bid, 'f', -1, 64),
		"ask":           strconv.FormatFloat(ask, 'f', -1, 64),
		"quality":       strings.TrimSpace(quality),
	}
	packed, err := json.Marshal(values)
	if err != nil {
		return err
	}
	pipe := r.client.Pipeline()
	pipe.HSet(ctx, r.bboKey, fieldKey, packed)
	if legacyFieldKey != "" && legacyFieldKey != fieldKey {
		pipe.HDel(ctx, r.bboKey, legacyFieldKey)
	}
	pipe.Persist(ctx, r.bboKey)
	r.queueHashExpiry(ctx, pipe, r.bboKey)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisStream) queueHashExpiry(ctx context.Context, pipe redis.Pipeliner, key string) {
	if r == nil || pipe == nil || r.hashTTL <= 0 {
		return
	}
	if strings.TrimSpace(key) == "" {
		return
	}
	pipe.Expire(ctx, key, r.hashTTL)
}

func (r *RedisStream) shouldUpsertByEvent(ctx context.Context, key string, fieldKey string, eventTime int64, sequence int64) (bool, error) {
	if r == nil || r.client == nil {
		return false, errors.New("redis client is not initialized")
	}
	field := strings.ToUpper(strings.TrimSpace(fieldKey))
	if field == "" {
		return false, nil
	}
	raw, err := r.client.HGet(ctx, key, field).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return true, nil
		}
		return false, err
	}
	if raw == "" {
		return true, nil
	}
	prev := map[string]any{}
	if jsonErr := json.Unmarshal([]byte(raw), &prev); jsonErr != nil {
		return true, nil
	}
	prevEventTime := int64(toFloat(prev["event_time"]))
	prevSeq := int64(toFloat(prev["sequence"]))
	if prevEventTime > eventTime {
		return false, nil
	}
	if prevEventTime == eventTime && prevSeq > sequence {
		return false, nil
	}
	return true, nil
}

func (r *RedisStream) shouldUpsertByEventWithLegacy(
	ctx context.Context,
	key string,
	fieldKey string,
	legacyFieldKey string,
	eventTime int64,
	sequence int64,
) (bool, error) {
	shouldWrite, err := r.shouldUpsertByEvent(ctx, key, fieldKey, eventTime, sequence)
	if err != nil || !shouldWrite {
		return shouldWrite, err
	}
	legacy := strings.ToUpper(strings.TrimSpace(legacyFieldKey))
	field := strings.ToUpper(strings.TrimSpace(fieldKey))
	if legacy == "" || legacy == field {
		return true, nil
	}
	raw, err := r.client.HGet(ctx, key, legacy).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return true, nil
		}
		return false, err
	}
	prevEventTime, prevSeq, ok := redisExtractEventOrder(raw)
	if !ok {
		return true, nil
	}
	if prevEventTime > eventTime {
		return false, nil
	}
	if prevEventTime == eventTime && prevSeq > sequence {
		return false, nil
	}
	return true, nil
}

func redisExtractEventOrder(raw string) (int64, int64, bool) {
	if strings.TrimSpace(raw) == "" {
		return 0, 0, false
	}
	prev := map[string]any{}
	if err := json.Unmarshal([]byte(raw), &prev); err != nil {
		return 0, 0, false
	}
	return int64(toFloat(prev["event_time"])), int64(toFloat(prev["sequence"])), true
}

func (r *RedisStream) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *RedisStream) PublishHeatmapViews(
	ctx context.Context,
	indexName string,
	snapshot any,
	sectorView any,
	summary any,
	indexDelta heatmapengine.HeatmapDeltaBatch,
	globalDelta heatmapengine.HeatmapDeltaBatch,
) error {
	if r == nil || r.client == nil {
		return errors.New("redis client is not initialized")
	}
	suffix := redisHeatmapIndexKey(indexName)
	if suffix == "" {
		return errors.New("heatmap index name is required")
	}

	sectorRaw, err := marshalVersionedHeatmapPayload(indexName, sectorView)
	if err != nil {
		return err
	}
	summaryRaw, err := marshalVersionedHeatmapPayload(indexName, summary)
	if err != nil {
		return err
	}

	compressedSector, err := gzipData(sectorRaw)
	if err != nil {
		return err
	}
	compressedSummary, err := gzipData(summaryRaw)
	if err != nil {
		return err
	}
	ttl := heatmapTTL(time.Now().UTC())
	ttlSec := int64(ttl / time.Second)
	if ttlSec <= 0 {
		ttlSec = 1
	}
	// Keep latest heatmap snapshots in Redis even when upstream is temporarily blocked.
	// Payload ttl_sec remains for client-side staleness heuristics.
	storeTTL := time.Duration(0)

	indexKey := "heatmap:index:" + suffix
	summaryKey := "heatmap:summary:" + suffix
	updateChannel := r.heatmapUpdateChannel(indexName)
	globalChannel := r.heatmapUpdateChannel("GLOBAL")
	effectiveIndexDelta := indexDelta
	if strings.TrimSpace(effectiveIndexDelta.Type) == "" {
		effectiveIndexDelta.Type = "delta_batch"
	}
	if strings.TrimSpace(effectiveIndexDelta.Index) == "" {
		effectiveIndexDelta.Index = strings.TrimSpace(indexName)
	}
	publishIndexDelta := strings.TrimSpace(effectiveIndexDelta.Type) != "" && len(effectiveIndexDelta.Data) > 0

	effectiveGlobalDelta := globalDelta
	if strings.TrimSpace(effectiveGlobalDelta.Type) == "" && strings.EqualFold(strings.TrimSpace(effectiveIndexDelta.Type), "global_delta") {
		effectiveGlobalDelta = effectiveIndexDelta
	}
	if strings.TrimSpace(effectiveGlobalDelta.Type) == "" {
		effectiveGlobalDelta.Type = "global_delta"
	}
	if strings.TrimSpace(effectiveGlobalDelta.Index) == "" {
		effectiveGlobalDelta.Index = "GLOBAL"
	}
	publishGlobalDelta := strings.TrimSpace(effectiveGlobalDelta.Type) != "" && len(effectiveGlobalDelta.Data) > 0

	snapshotSeq := heatmapSnapshotSeq(snapshot)
	shouldWriteSnapshot := snapshotSeq <= 1 || (snapshotSeq%heatmapSnapshotWriteEvery) == 0

	var compressedSnapshot []byte
	if shouldWriteSnapshot {
		snapshotRaw, serr := marshalVersionedHeatmapPayload(indexName, snapshot)
		if serr != nil {
			return serr
		}
		compressedSnapshot, err = gzipData(snapshotRaw)
		if err != nil {
			return err
		}
		if len(compressedSnapshot) > maxHeatmapPayloadSz {
			return errors.New("heatmap payload too large")
		}
	}

	nowMs := time.Now().UTC().UnixMilli()
	var compressedUpdatePayload []byte
	if publishIndexDelta {
		updatePayload, uerr := json.Marshal(map[string]any{
			"version":     1,
			"index_name":  indexName,
			"index_key":   suffix,
			"updated_at":  nowMs,
			"ttl_sec":     ttlSec,
			"delta_batch": effectiveIndexDelta,
		})
		if uerr != nil {
			return uerr
		}
		compressedUpdatePayload, err = gzipData(updatePayload)
		if err != nil {
			return err
		}
	}

	var compressedAllPayload []byte
	sectorPayloads := map[string][]byte{}
	if publishGlobalDelta {
		allPayload, aerr := json.Marshal(map[string]any{
			"version":       1,
			"index_name":    "GLOBAL",
			"index_key":     "GLOBAL",
			"updated_at":    nowMs,
			"ttl_sec":       ttlSec,
			"scope":         "global",
			"changed_index": suffix,
			"delta_batch":   effectiveGlobalDelta,
		})
		if aerr != nil {
			return aerr
		}
		compressedAllPayload, err = gzipData(allPayload)
		if err != nil {
			return err
		}

		sectorPayloads = make(map[string][]byte, 8)
		for _, sector := range extractSectorRows(sectorView) {
			sectorName := strings.TrimSpace(asStringAny(sector["sector"]))
			if sectorName == "" {
				continue
			}
			sectorDelta := effectiveGlobalDelta
			sectorSymbols := extractSectorSymbols(sector)
			if len(sectorSymbols) > 0 && len(sectorDelta.Data) > 0 {
				sectorDelta.Data = filterHeatmapDeltasBySymbols(sectorDelta.Data, sectorSymbols)
			}
			if len(sectorDelta.Data) == 0 {
				continue
			}
			payload, perr := json.Marshal(map[string]any{
				"version":       1,
				"index_name":    "GLOBAL",
				"index_key":     "SECTOR:" + redisHeatmapIndexKey(sectorName),
				"updated_at":    nowMs,
				"ttl_sec":       ttlSec,
				"scope":         "sector",
				"sector":        sectorName,
				"changed_index": suffix,
				"delta_batch":   sectorDelta,
			})
			if perr != nil {
				return perr
			}
			compressedPayload, cerr := gzipData(payload)
			if cerr != nil {
				return cerr
			}
			sectorPayloads[sectorName] = compressedPayload
		}
	}
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		redisCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
		if attempt > 0 {
			atomic.AddInt64(&r.redisRetryCount, 1)
		}
		pipe := r.client.TxPipeline()
		if shouldWriteSnapshot {
			pipe.Set(redisCtx, indexKey, compressedSnapshot, storeTTL)
		}
		pipe.Set(redisCtx, heatmapGlobalSectorKey, compressedSector, storeTTL)
		pipe.Set(redisCtx, summaryKey, compressedSummary, storeTTL)
		// Ensure any legacy TTLs are removed from older deployments.
		pipe.Persist(redisCtx, indexKey)
		pipe.Persist(redisCtx, heatmapGlobalSectorKey)
		pipe.Persist(redisCtx, summaryKey)
		pipe.SAdd(redisCtx, heatmapIndexesSetKey, suffix)
		_, execErr := pipe.Exec(redisCtx)
		if execErr != nil {
			lastErr = execErr
			if attempt < 2 {
				select {
				case <-redisCtx.Done():
					cancel()
					atomic.AddInt64(&r.heatmapPublishFail, 1)
					return redisCtx.Err()
				case <-time.After(50 * time.Millisecond):
				}
			}
			cancel()
			continue
		}

		pubPipe := r.client.Pipeline()
		pubCount := 0
		if publishIndexDelta {
			pubPipe.Publish(redisCtx, updateChannel, compressedUpdatePayload)
			r.queueHeatmapReplay(redisCtx, pubPipe, updateChannel, compressedUpdatePayload)
			pubCount++
		}
		if publishGlobalDelta {
			pubPipe.Publish(redisCtx, globalChannel, compressedAllPayload)
			r.queueHeatmapReplay(redisCtx, pubPipe, globalChannel, compressedAllPayload)
			pubCount++
			for sectorName, payload := range sectorPayloads {
				sectorChannel := r.heatmapUpdateChannel("SECTOR:" + sectorName)
				pubPipe.Publish(redisCtx, sectorChannel, payload)
				r.queueHeatmapReplay(redisCtx, pubPipe, sectorChannel, payload)
				pubCount++
			}
		}
		if pubCount > 0 {
			if _, pubErr := pubPipe.Exec(redisCtx); pubErr != nil {
				lastErr = pubErr
				if attempt < 2 {
					select {
					case <-redisCtx.Done():
						cancel()
						atomic.AddInt64(&r.heatmapPublishFail, 1)
						return redisCtx.Err()
					case <-time.After(50 * time.Millisecond):
					}
				}
				cancel()
				continue
			}
		}

		cancel()
		atomic.AddInt64(&r.heatmapPublishOK, 1)
		return nil
	}
	atomic.AddInt64(&r.heatmapPublishFail, 1)
	return lastErr
}

func redisHeatmapIndexKey(indexName string) string {
	raw := strings.ToUpper(strings.TrimSpace(indexName))
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	lastUnderscore := false
	for _, ch := range raw {
		isUpper := ch >= 'A' && ch <= 'Z'
		isDigit := ch >= '0' && ch <= '9'
		if isUpper || isDigit {
			b.WriteRune(ch)
			lastUnderscore = false
			continue
		}
		if !lastUnderscore {
			b.WriteByte('_')
			lastUnderscore = true
		}
	}
	out := strings.Trim(b.String(), "_")
	if out == "" {
		return "UNKNOWN"
	}
	return out
}

func (r *RedisStream) heatmapUpdateChannel(indexKey string) string {
	key := strings.TrimSpace(indexKey)
	if key == "" || strings.EqualFold(key, "GLOBAL") {
		return "heatmap:global"
	}
	up := strings.ToUpper(strings.TrimSpace(key))
	if strings.HasPrefix(up, "SECTOR:") {
		sector := strings.TrimSpace(key[len("SECTOR:"):])
		return "heatmap:sector:" + redisHeatmapIndexKey(sector)
	}
	return "heatmap:index:" + redisHeatmapIndexKey(key)
}

func (r *RedisStream) SubscribeHeatmap(ctx context.Context, indexName string, buffer int) (<-chan map[string]any, func(), error) {
	if r == nil || r.client == nil {
		return nil, nil, errors.New("redis client is not initialized")
	}
	if buffer <= 0 {
		buffer = 256
	}
	channel := r.heatmapUpdateChannel(indexName)
	pubsub := r.client.Subscribe(ctx, channel)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}
	out := make(chan map[string]any, buffer)
	msgs := pubsub.Channel()
	done := make(chan struct{})
	go func() {
		defer close(out)
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-msgs:
				if !ok {
					return
				}
				row := map[string]any{}
				decoded, err := ungzipIfNeeded([]byte(msg.Payload))
				if err != nil {
					continue
				}
				if err := json.Unmarshal(decoded, &row); err != nil {
					continue
				}
				select {
				case out <- row:
				default:
					// Prefer latest-wins under pressure: evict one queued item and retry.
					select {
					case <-out:
					default:
					}
					select {
					case out <- row:
					default:
					}
					log.Printf("redis heatmap subscribe dropped update channel=%s", channel)
				}
			}
		}
	}()
	cancel := func() {
		_ = pubsub.Close()
		<-done
	}
	return out, cancel, nil
}

func (r *RedisStream) RecentHeatmapReplay(ctx context.Context, indexName string, limit int) ([]map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	if limit <= 0 {
		limit = 64
	}
	if limit > int(heatmapReplayReadMax) {
		limit = int(heatmapReplayReadMax)
	}
	channel := r.heatmapUpdateChannel(indexName)
	streamKey := heatmapReplayStreamKey(channel)
	entries, err := r.client.XRevRangeN(ctx, streamKey, "+", "-", int64(limit)).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, nil
	}
	out := make([]map[string]any, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		raw := redisValueBytes(entry.Values["payload"])
		if len(raw) == 0 {
			continue
		}
		decoded, derr := ungzipIfNeeded(raw)
		if derr != nil {
			continue
		}
		row := map[string]any{}
		if jerr := json.Unmarshal(decoded, &row); jerr != nil {
			continue
		}
		out = append(out, row)
	}
	return out, nil
}

func (r *RedisStream) LatestHeatmapViews(ctx context.Context, indexName string) (map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	redisCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()

	suffix := redisHeatmapIndexKey(indexName)
	if suffix == "" {
		return nil, errors.New("heatmap index name is required")
	}
	indexKey := "heatmap:index:" + suffix
	sectorKey := heatmapGlobalSectorKey
	summaryKey := "heatmap:summary:" + suffix
	vals, err := r.client.MGet(redisCtx, indexKey, sectorKey, summaryKey).Result()
	if err != nil {
		return nil, err
	}

	out := map[string]any{
		"index_key": suffix,
		"version":   1,
	}
	maxVersion := 1

	if len(vals) > 0 {
		raw := redisValueBytes(vals[0])
		if len(raw) > 0 {
			var snap map[string]any
			ver, derr := decodeVersionedHeatmapPayload(raw, &snap)
			if derr == nil && len(snap) > 0 {
				out["snapshot"] = snap
				if ver > maxVersion {
					maxVersion = ver
				}
			}
		}
	}

	if len(vals) > 1 {
		raw := redisValueBytes(vals[1])
		if len(raw) > 0 {
			sectors := []map[string]any{}
			ver, derr := decodeVersionedHeatmapPayload(raw, &sectors)
			if derr == nil {
				out["sectors"] = sectors
				if ver > maxVersion {
					maxVersion = ver
				}
			}
		}
	}

	if len(vals) > 2 {
		raw := redisValueBytes(vals[2])
		if len(raw) > 0 {
			sum := map[string]any{}
			ver, derr := decodeVersionedHeatmapPayload(raw, &sum)
			if derr == nil && len(sum) > 0 {
				out["summary"] = sum
				if ver > maxVersion {
					maxVersion = ver
				}
			}
		}
	}

	out["version"] = maxVersion
	return out, nil
}

func (r *RedisStream) LatestAllHeatmapSectors(ctx context.Context) (map[string]any, error) {
	if r == nil || r.client == nil {
		return nil, errors.New("redis client is not initialized")
	}
	redisCtx, cancel := context.WithTimeout(ctx, redisOpTimeout)
	defer cancel()

	indexes, err := r.client.SMembers(redisCtx, heatmapIndexesSetKey).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	globalSectorRaw, err := r.client.Get(redisCtx, heatmapGlobalSectorKey).Bytes()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	sort.Strings(indexes)

	sectors := make([]map[string]any, 0)
	if len(globalSectorRaw) > 0 {
		if _, derr := decodeVersionedHeatmapPayload(globalSectorRaw, &sectors); derr != nil {
			sectors = make([]map[string]any, 0)
		}
	}
	sectorNames := extractSectorNames(sectors)
	sort.Strings(sectorNames)

	return map[string]any{
		"version":      1,
		"index_name":   "GLOBAL",
		"index_key":    "GLOBAL",
		"scope":        "global",
		"index_count":  len(indexes),
		"indexes":      indexes,
		"sector_names": sectorNames,
		"sectors":      sectors,
		"updated_at":   time.Now().UTC().UnixMilli(),
	}, nil
}

func (r *RedisStream) HeatmapPublishMetrics() map[string]int64 {
	return map[string]int64{
		"heatmap_publish_success_total": atomic.LoadInt64(&r.heatmapPublishOK),
		"heatmap_publish_fail_total":    atomic.LoadInt64(&r.heatmapPublishFail),
		"redis_retry_total":             atomic.LoadInt64(&r.redisRetryCount),
	}
}

func extractSectorNames(v any) []string {
	entries, ok := v.([]map[string]any)
	if ok {
		out := make([]string, 0, len(entries))
		for _, row := range entries {
			name := strings.TrimSpace(asStringAny(row["sector"]))
			if name != "" {
				out = append(out, name)
			}
		}
		return out
	}
	rows, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(rows))
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name := strings.TrimSpace(asStringAny(row["sector"]))
		if name != "" {
			out = append(out, name)
		}
	}
	return out
}

func extractSectorRows(v any) []map[string]any {
	if rows, ok := v.([]heatmapengine.SectorHeatmap); ok {
		out := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			mapped, ok := sectorHeatmapToRow(row)
			if !ok {
				continue
			}
			out = append(out, mapped)
		}
		return out
	}
	if rows, ok := v.([]*heatmapengine.SectorHeatmap); ok {
		out := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			if row == nil {
				continue
			}
			mapped, ok := sectorHeatmapToRow(*row)
			if !ok {
				continue
			}
			out = append(out, mapped)
		}
		return out
	}
	if rows, ok := v.([]map[string]any); ok {
		out := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			if row == nil || strings.TrimSpace(asStringAny(row["sector"])) == "" {
				continue
			}
			out = append(out, row)
		}
		return out
	}
	items, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]map[string]any, 0, len(items))
	for _, raw := range items {
		row, ok := raw.(map[string]any)
		if !ok || row == nil || strings.TrimSpace(asStringAny(row["sector"])) == "" {
			continue
		}
		out = append(out, row)
	}
	return out
}

func extractSectorSymbols(sectorRow map[string]any) map[string]struct{} {
	if len(sectorRow) == 0 {
		return nil
	}
	rawTiles, ok := sectorRow["tiles"]
	if !ok || rawTiles == nil {
		return nil
	}

	symbols := make(map[string]struct{}, 64)
	switch tiles := rawTiles.(type) {
	case []heatmapengine.HeatmapTile:
		for _, t := range tiles {
			s := strings.ToUpper(strings.TrimSpace(t.Symbol))
			if s != "" {
				symbols[s] = struct{}{}
			}
		}
	case []map[string]any:
		for _, row := range tiles {
			s := strings.ToUpper(strings.TrimSpace(asStringAny(row["symbol"])))
			if s != "" {
				symbols[s] = struct{}{}
			}
		}
	case []any:
		for _, raw := range tiles {
			switch t := raw.(type) {
			case heatmapengine.HeatmapTile:
				s := strings.ToUpper(strings.TrimSpace(t.Symbol))
				if s != "" {
					symbols[s] = struct{}{}
				}
			case map[string]any:
				s := strings.ToUpper(strings.TrimSpace(asStringAny(t["symbol"])))
				if s != "" {
					symbols[s] = struct{}{}
				}
			}
		}
	}
	if len(symbols) == 0 {
		return nil
	}
	return symbols
}

func filterHeatmapDeltasBySymbols(in []heatmapengine.HeatmapDelta, symbols map[string]struct{}) []heatmapengine.HeatmapDelta {
	if len(in) == 0 || len(symbols) == 0 {
		return nil
	}
	out := make([]heatmapengine.HeatmapDelta, 0, len(in))
	for _, d := range in {
		if d.Deleted {
			// Keep deletions across sector channels; removing a missing symbol is safe.
			out = append(out, d)
			continue
		}
		s := strings.ToUpper(strings.TrimSpace(d.Symbol))
		if s == "" {
			continue
		}
		if _, ok := symbols[s]; !ok {
			continue
		}
		out = append(out, d)
	}
	return out
}

func heatmapReplayStreamKey(channel string) string {
	return heatmapReplayStreamPrefix + ":" + strings.TrimSpace(channel)
}

func (r *RedisStream) queueHeatmapReplay(ctx context.Context, pipe redis.Pipeliner, channel string, payload []byte) {
	if pipe == nil || len(payload) == 0 {
		return
	}
	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: heatmapReplayStreamKey(channel),
		MaxLen: heatmapReplayMaxLen,
		Approx: true,
		Values: map[string]any{
			"payload": payload,
		},
	})
}

func sectorHeatmapToRow(row heatmapengine.SectorHeatmap) (map[string]any, bool) {
	sector := strings.TrimSpace(row.Sector)
	if sector == "" {
		return nil, false
	}
	return map[string]any{
		"sector":     sector,
		"tiles":      row.Tiles,
		"weight":     row.Weight,
		"avg_change": row.AvgChange,
		"color":      row.Color,
		"advances":   row.Advances,
		"declines":   row.Declines,
		"unchanged":  row.Unchanged,
		"top_gainer": row.TopGainer,
		"top_loser":  row.TopLoser,
	}, true
}

type versionedHeatmapPayload struct {
	Version   int             `json:"version"`
	IndexName string          `json:"index_name,omitempty"`
	Data      json.RawMessage `json:"data"`
}

func marshalVersionedHeatmapPayload(indexName string, data any) ([]byte, error) {
	dataRaw, err := json.Marshal(data)
	if err != nil {
		return nil, err
	}
	return json.Marshal(versionedHeatmapPayload{
		Version:   1,
		IndexName: strings.TrimSpace(indexName),
		Data:      dataRaw,
	})
}

func decodeVersionedHeatmapPayload(raw []byte, out any) (int, error) {
	if len(raw) == 0 {
		return 0, errors.New("empty heatmap payload")
	}
	decoded, err := ungzipIfNeeded(raw)
	if err != nil {
		return 0, err
	}
	var wrapper versionedHeatmapPayload
	if err := json.Unmarshal(decoded, &wrapper); err != nil {
		if out != nil {
			return 0, json.Unmarshal(decoded, out)
		}
		return 0, nil
	}
	version := wrapper.Version
	if version <= 0 {
		version = 1
	}
	if out == nil {
		return version, nil
	}
	if len(wrapper.Data) > 0 {
		return version, json.Unmarshal(wrapper.Data, out)
	}
	return version, json.Unmarshal(decoded, out)
}

func redisValueBytes(v any) []byte {
	switch x := v.(type) {
	case string:
		return []byte(x)
	case []byte:
		return x
	default:
		return nil
	}
}

func heatmapSnapshotSeq(snapshot any) int64 {
	switch s := snapshot.(type) {
	case heatmapengine.HeatmapSnapshot:
		return s.Seq
	case *heatmapengine.HeatmapSnapshot:
		if s != nil {
			return s.Seq
		}
	case map[string]any:
		return int64(toFloat(s["seq"]))
	}
	return 0
}

func gzipData(in []byte) ([]byte, error) {
	if len(in) == 0 {
		return in, nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(in); err != nil {
		_ = gz.Close()
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func ungzipIfNeeded(in []byte) ([]byte, error) {
	if len(in) < 2 {
		return in, nil
	}
	if in[0] != 0x1f || in[1] != 0x8b {
		return in, nil
	}
	gz, err := gzip.NewReader(bytes.NewReader(in))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	out, err := io.ReadAll(gz)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func heatmapTTL(now time.Time) time.Duration {
	loc, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		loc = time.FixedZone("IST", 5*3600+30*60)
	}
	t := now.In(loc)
	openMins := 9 * 60
	closeMins := 15*60 + 45
	openWarmupMins := 10
	minutes := t.Hour()*60 + t.Minute()

	isWeekend := t.Weekday() == time.Saturday || t.Weekday() == time.Sunday
	if !isWeekend && minutes >= openMins && minutes <= closeMins {
		// Force quick refresh immediately after market open to avoid stale carryover.
		if minutes < openMins+openWarmupMins {
			return time.Minute
		}
		return 10 * time.Minute
	}

	next := time.Date(t.Year(), t.Month(), t.Day(), 9, 0, 0, 0, loc)
	if !isWeekend && minutes < openMins {
		d := next.Sub(t)
		if d <= time.Minute {
			return time.Minute
		}
		// Expire shortly before open so clients fetch a fresh snapshot at open.
		return d - time.Minute
	}
	for {
		next = next.AddDate(0, 0, 1)
		if next.Weekday() != time.Saturday && next.Weekday() != time.Sunday {
			break
		}
	}
	d := next.Sub(t)
	if d <= time.Minute {
		return time.Minute
	}
	return d - time.Minute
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

func asStringAny(v any) string {
	switch x := v.(type) {
	case string:
		return x
	default:
		return strings.TrimSpace(toString(v))
	}
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	default:
		return strconv.FormatFloat(toFloat(v), 'f', -1, 64)
	}
}

func redisPayloadToMarketEvent(raw string) (connectors.MarketEvent, error) {
	if strings.TrimSpace(raw) == "" {
		return connectors.MarketEvent{}, errors.New("empty redis payload")
	}
	obj := map[string]any{}
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return connectors.MarketEvent{}, err
	}
	evt := connectors.MarketEvent{
		InstrumentID: strings.TrimSpace(redisAsString(obj["instrument_id"])),
		Symbol:       strings.ToUpper(strings.TrimSpace(redisAsString(obj["symbol"]))),
		Exchange:     strings.ToUpper(strings.TrimSpace(redisAsString(obj["exchange"]))),
		Source:       strings.ToLower(strings.TrimSpace(redisAsString(obj["source"]))),
		Currency:     strings.ToUpper(strings.TrimSpace(redisAsString(obj["currency"]))),
		EventType:    strings.ToLower(strings.TrimSpace(redisAsString(obj["event_type"]))),
		EventTime:    int64(toFloat(obj["event_time"])),
		IngestTime:   int64(toFloat(obj["ingest_time"])),
		Sequence:     int64(toFloat(obj["sequence"])),
		Price:        toFloat(obj["price"]),
		Size:         toFloat(obj["size"]),
		Bid:          toFloat(obj["bid"]),
		Ask:          toFloat(obj["ask"]),
		BidSize:      toFloat(obj["bid_size"]),
		AskSize:      toFloat(obj["ask_size"]),
		Quality:      strings.TrimSpace(redisAsString(obj["quality"])),
	}
	if strings.TrimSpace(evt.InstrumentID) == "" || strings.TrimSpace(evt.Symbol) == "" {
		return connectors.MarketEvent{}, errors.New("invalid redis payload: missing instrument_id or symbol")
	}
	if strings.TrimSpace(evt.Exchange) == "" {
		evt.Exchange = defaultExchangeForSource(evt)
	}
	return evt, nil
}

func redisAsString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return ""
	default:
		return strconv.FormatFloat(toFloat(v), 'f', -1, 64)
	}
}

func redisInstrumentFieldKey(instrumentID string) string {
	return strings.ToUpper(strings.TrimSpace(instrumentID))
}

func redisMarketFieldKey(source, instrumentID string) string {
	id := redisInstrumentFieldKey(instrumentID)
	if id == "" {
		return ""
	}
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "unknown"
	}
	return src + "|" + id
}

func (r *RedisStream) candleUpdateChannel(source, kind, interval string) string {
	src := strings.ToLower(strings.TrimSpace(source))
	if src == "" {
		src = "*"
	}
	k := strings.ToLower(strings.TrimSpace(kind))
	if k == "" {
		k = "last"
	}
	itv := strings.ToLower(strings.TrimSpace(interval))
	if itv == "" {
		itv = "1m"
	}
	return r.candleUpdatesPrefix + ":" + src + ":" + k + ":" + itv
}

func sanitizeLatestSnapshotRow(row map[string]any) map[string]any {
	if row == nil {
		return row
	}
	eventType := strings.ToLower(strings.TrimSpace(redisAsString(row["event_type"])))
	if isQuoteEventType(eventType) {
		delete(row, "price")
		delete(row, "size")
	}
	if isSnapshotEventType(eventType) {
		delete(row, "size")
	}
	if isTradeEventType(eventType) {
		delete(row, "bid")
		delete(row, "ask")
		delete(row, "bid_size")
		delete(row, "ask_size")
	}
	if toFloat(row["bid"]) <= 0 {
		delete(row, "bid")
	}
	if toFloat(row["ask"]) <= 0 {
		delete(row, "ask")
	}
	if toFloat(row["bid_size"]) <= 0 {
		delete(row, "bid_size")
	}
	if toFloat(row["ask_size"]) <= 0 {
		delete(row, "ask_size")
	}
	return row
}

func isQuoteEventType(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "q", "quote":
		return true
	default:
		return false
	}
}

func isSnapshotEventType(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "snapshot":
		return true
	default:
		return false
	}
}

func isTradeEventType(eventType string) bool {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "t", "trade":
		return true
	default:
		return false
	}
}

