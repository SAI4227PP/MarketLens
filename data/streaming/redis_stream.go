package streaming

import (
	"context"
	"encoding/json"
	"errors"
	"marketlens/data/connectors"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type RedisStream struct {
	Key              string
	ltpKey           string
	bboKey           string
	lastCandlePrefix string
	finalCandlePrefix string
	updatesChannel   string
	candleUpdatesPrefix string
	hashTTL          time.Duration
	client           *redis.Client
}

func NewRedisStream(addr, key string) *RedisStream {
	base := strings.TrimSpace(key)
	if base == "" {
		base = "market.price.latest"
	}
	return &RedisStream{
		Key:              base,
		ltpKey:           base + ":ltp",
		bboKey:           base + ":bbo",
		lastCandlePrefix: base + ":candle",
		finalCandlePrefix: base + ":candle_final",
		updatesChannel:   base + ":updates",
		candleUpdatesPrefix: base + ":candles:updates",
		hashTTL:          time.Hour,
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
	fieldKey := redisInstrumentFieldKey(instrumentID)
	if fieldKey == "" {
		return nil
	}
	raw, err := r.client.HGet(ctx, r.Key, fieldKey).Result()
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

	pipe := r.client.Pipeline()
	pipe.HSet(ctx, r.Key, fieldKey, packed)
	r.queueHashExpiry(ctx, pipe, r.Key)
	pipe.Publish(ctx, r.updatesChannel, packed)
	_, err = pipe.Exec(ctx)
	return err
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
	fieldKey := redisInstrumentFieldKey(instrumentID)
	if fieldKey == "" {
		return nil
	}
	shouldWrite, err := r.shouldUpsertByEvent(ctx, r.ltpKey, fieldKey, eventTime, sequence)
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
	fieldKey := redisInstrumentFieldKey(instrumentID)
	if fieldKey == "" {
		return nil
	}
	shouldWrite, err := r.shouldUpsertByEvent(ctx, r.bboKey, fieldKey, eventTime, sequence)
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

func redisPayloadToMarketEvent(raw string) (connectors.MarketEvent, error) {
	if strings.TrimSpace(raw) == "" {
		return connectors.MarketEvent{}, errors.New("empty redis payload")
	}
	obj := map[string]any{}
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return connectors.MarketEvent{}, err
	}
	return connectors.MarketEvent{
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
	}, nil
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
