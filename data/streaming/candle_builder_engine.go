package streaming

import (
	"context"
	"hash/fnv"
	"log"
	"math"
	"marketlens/data/connectors"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	candleShardCount          = 32
	candleCleanupEveryUpdates = 1024
	candleStateTTL            = 30 * time.Minute
	candleGapFillMaxIdle      = 10 * time.Minute
	candlePublishMinInterval  = 200 * time.Millisecond
	candleMaxStatesPerShard   = 10000
	candleMaxGapFillSteps     = 1000
	candleFloatEpsilon        = 0.000001
	candleRedisQueueSize      = 32768
	candleRedisWorkers        = 8
)

type Candle struct {
	InstrumentID string
	Symbol       string
	Exchange     string
	Source       string
	Currency     string
	Interval     string
	StartTime    int64
	EndTime      int64
	EventTime    int64
	UpdatedAt    int64
	Open         float64
	High         float64
	Low          float64
	Close        float64
	Volume       float64
	TradesCount  int64
	VWAP         float64
	Bid          float64
	Ask          float64
}

type candleIntervalSpec struct {
	name string
	dur  time.Duration
}

type candleQuoteState struct {
	bid       float64
	ask       float64
	eventTime int64
}

type candlePublishedState struct {
	startTime   int64
	close       float64
	high        float64
	low         float64
	publishedAt int64
}

type candleState struct {
	candle
	openTime  int64
	closeTime int64
}

type candle struct {
	instrumentID string
	symbol       string
	exchange     string
	source       string
	currency     string
	interval     string
	startTime    int64
	endTime      int64
	eventTime    int64
	updatedAt    int64
	open         float64
	high         float64
	low          float64
	close        float64
	volume       float64
	tradesCount  int64
	notional     float64
	bid          float64
	ask          float64
}

type candleShard struct {
	mu            sync.Mutex
	candles       map[string]*candleState
	quotes        map[string]candleQuoteState
	lastPublished map[string]candlePublishedState
	lastSeen      map[string]int64
	updateCount   int64
}

type candlePublishType string

const (
	candlePublishTypeLive  candlePublishType = "live"
	candlePublishTypeFinal candlePublishType = "final"
)

type candlePublishRequest struct {
	kind   candlePublishType
	candle Candle
}

type CandleBuilderEngine struct {
	redis          *RedisStream
	intervals      []candleIntervalSpec
	intervalDurMs  map[string]int64
	shards         []candleShard
	redisPublishCh chan candlePublishRequest
	redisWorkers   int
	stopCh         chan struct{}
	startOnce      sync.Once
	stopOnce       sync.Once
}

func NewCandleBuilderEngine(redis *RedisStream) *CandleBuilderEngine {
	redisQueueSize := envIntOrDefault("CANDLE_REDIS_QUEUE_SIZE", candleRedisQueueSize)
	if redisQueueSize < 1024 {
		redisQueueSize = 1024
	}
	redisWorkers := envIntOrDefault("CANDLE_REDIS_WORKERS", candleRedisWorkers)
	if redisWorkers < 1 {
		redisWorkers = 1
	}
	shards := make([]candleShard, candleShardCount)
	for i := range shards {
		shards[i] = candleShard{
			candles:       map[string]*candleState{},
			quotes:        map[string]candleQuoteState{},
			lastPublished: map[string]candlePublishedState{},
			lastSeen:      map[string]int64{},
		}
	}
	return &CandleBuilderEngine{
		redis: redis,
		intervals: []candleIntervalSpec{
			{name: "1s", dur: time.Second},
			{name: "1m", dur: time.Minute},
		},
		intervalDurMs: map[string]int64{
			"1s": int64(time.Second / time.Millisecond),
			"1m": int64(time.Minute / time.Millisecond),
		},
		shards:         shards,
		redisPublishCh: make(chan candlePublishRequest, redisQueueSize),
		redisWorkers:   redisWorkers,
		stopCh:         make(chan struct{}),
	}
}

func (c *CandleBuilderEngine) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if c == nil {
		return nil
	}
	if c.redis != nil {
		c.Start()
	}
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	if symbol == "" {
		return nil
	}
	primaryKey := normalizedInstrumentKey(evt.InstrumentID, symbol)
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	if evt.EventTime <= 0 {
		return nil
	}
	// Snapshot events are synthetic by design; keep them for quote-cache updates.
	if evt.IsSynthetic && eventType != "snapshot" {
		return nil
	}

	switch eventType {
	case "q", "quote", "snapshot":
		// Keep quote cache when quote data is present.
		if evt.Bid > 0 && evt.Ask > 0 && evt.Ask >= evt.Bid {
			processingTimeMs := time.Now().UTC().UnixMilli()
			for _, spec := range c.intervals {
				shard := c.shardForKey(shardRoutingKey(primaryKey, spec.name))
				if shard == nil {
					continue
				}
				shard.mu.Lock()
				setQuoteLocked(shard, primaryKey, evt.Bid, evt.Ask, evt.EventTime)
				shard.lastSeen["Q|"+primaryKey] = processingTimeMs
				shard.mu.Unlock()
			}
		}
		// NSE and Alpaca may publish snapshot price updates without a corresponding trade tick
		// in the current processing window; treat those as trade-like for candle continuity.
		if (source == "nse" || source == "alpaca") && eventType == "snapshot" && evt.Price > 0 {
			return c.updateCandlesFromTrade(ctx, primaryKey, symbol, evt)
		}
		return nil
	case "t", "trade":
		// NSE can emit trade-price without reliable size; other sources require positive size.
		if evt.Price <= 0 {
			return nil
		}
		if source != "nse" && evt.Size <= 0 {
			return nil
		}
		return c.updateCandlesFromTrade(ctx, primaryKey, symbol, evt)
	default:
		return nil
	}
}

func (c *CandleBuilderEngine) Start() {
	if c == nil || c.redis == nil {
		return
	}
	c.startOnce.Do(func() {
		for i := 0; i < c.redisWorkers; i++ {
			go c.runRedisPublishLoop()
		}
		go c.runGapFlushLoop()
	})
}

func (c *CandleBuilderEngine) Close() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
}

func (c *CandleBuilderEngine) runGapFlushLoop() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
		}
		c.flushIdleCandles(context.Background(), time.Now().UTC().UnixMilli())
	}
}

func (c *CandleBuilderEngine) updateCandlesFromTrade(ctx context.Context, primaryKey, symbol string, evt connectors.MarketEvent) error {
	size := evt.Size
	if size < 0 {
		size = 0
	}
	processingTimeMs := time.Now().UTC().UnixMilli()
	liveUpdates := make([]Candle, 0, len(c.intervals))
	finalUpdates := make([]Candle, 0, len(c.intervals))

	for _, spec := range c.intervals {
		shard := c.shardForKey(shardRoutingKey(primaryKey, spec.name))
		if shard == nil {
			continue
		}
		start := bucketStartMs(evt.EventTime, spec.dur)
		if start <= 0 {
			continue
		}
		end := start + spec.dur.Milliseconds()
		stateKey := candleStateKey(primaryKey, spec.name)
		shard.mu.Lock()
		state := shard.candles[stateKey]
		if state != nil {
			// Ignore late trades for an older bucket once a newer bucket has started.
			if start < state.candle.startTime {
				shard.mu.Unlock()
				continue
			}
			// Finalize previous bucket explicitly when a newer bucket starts.
			if start > state.candle.startTime {
				finalUpdates = append(finalUpdates, state.toCandle())
				delete(shard.candles, stateKey)
				delete(shard.lastPublished, stateKey)
				delete(shard.lastSeen, stateKey)
				state = nil
			}
		}

		newBucket := false
		if state == nil {
			state = &candleState{
				candle: candle{
					instrumentID: primaryKey,
					symbol:       symbol,
					exchange:     strings.ToUpper(strings.TrimSpace(evt.Exchange)),
					source:       strings.ToLower(strings.TrimSpace(evt.Source)),
					currency:     strings.ToUpper(strings.TrimSpace(evt.Currency)),
					interval:     spec.name,
					startTime:    start,
					endTime:      end,
					eventTime:    evt.EventTime,
					updatedAt:    processingTimeMs,
					open:         evt.Price,
					high:         evt.Price,
					low:          evt.Price,
					close:        evt.Price,
					volume:       size,
					tradesCount:  1,
					notional:     evt.Price * size,
				},
				openTime:  evt.EventTime,
				closeTime: evt.EventTime,
			}
			applyQuoteLocked(shard, state, primaryKey, evt.Bid, evt.Ask, evt.EventTime)
			shard.candles[stateKey] = state
			newBucket = true
		} else {
			if evt.EventTime < state.openTime {
				state.candle.open = evt.Price
				state.openTime = evt.EventTime
			}
			if evt.EventTime >= state.closeTime {
				state.candle.close = evt.Price
				state.closeTime = evt.EventTime
			}
			if evt.Price > state.candle.high {
				state.candle.high = evt.Price
			}
			if evt.Price < state.candle.low {
				state.candle.low = evt.Price
			}
			state.candle.volume += size
			state.candle.notional += evt.Price * size
			state.candle.tradesCount++
			state.candle.eventTime = evt.EventTime
			state.candle.updatedAt = processingTimeMs
			applyQuoteLocked(shard, state, primaryKey, evt.Bid, evt.Ask, evt.EventTime)
		}

		out := state.toCandle()
		if shouldPublishLiveLocked(shard, stateKey, out, newBucket, processingTimeMs) {
			liveUpdates = append(liveUpdates, out)
		}
		shard.lastSeen[stateKey] = processingTimeMs
		shard.updateCount++
		if shard.updateCount%candleCleanupEveryUpdates == 0 {
			cleanupShardLocked(shard, processingTimeMs)
		}
		shard.mu.Unlock()
	}

	if c.redis == nil {
		return nil
	}
	for _, final := range finalUpdates {
		c.enqueueRedisPublish(candlePublishTypeFinal, final)
	}
	for _, live := range liveUpdates {
		c.enqueueRedisPublish(candlePublishTypeLive, live)
	}
	return nil
}

func (c *CandleBuilderEngine) flushIdleCandles(ctx context.Context, processingTimeMs int64) {
	_ = ctx
	if c == nil || c.redis == nil || processingTimeMs <= 0 {
		return
	}
	for idx := range c.shards {
		shard := &c.shards[idx]
		finalUpdates := make([]Candle, 0)
		liveUpdates := make([]Candle, 0)

		shard.mu.Lock()
		for stateKey, state := range shard.candles {
			if state == nil {
				continue
			}
			durMs := c.intervalDurMs[strings.ToLower(strings.TrimSpace(state.candle.interval))]
			if durMs <= 0 || processingTimeMs < state.candle.endTime {
				continue
			}
			// Stop generating synthetic gap candles indefinitely after prolonged inactivity.
			// This prevents unbounded zero-volume candle churn when markets are closed.
			if processingTimeMs-state.candle.eventTime > candleGapFillMaxIdle.Milliseconds() {
				finalUpdates = append(finalUpdates, state.toCandle())
				delete(shard.candles, stateKey)
				delete(shard.lastPublished, stateKey)
				delete(shard.lastSeen, stateKey)
				continue
			}

			prev := state.toCandle()
			finalUpdates = append(finalUpdates, prev)

			nextStart := state.candle.endTime
			lastClose := state.candle.close
			lastBid := state.candle.bid
			lastAsk := state.candle.ask
			gapCount := 0

			for nextStart+durMs <= processingTimeMs {
				gapCount++
				if gapCount > candleMaxGapFillSteps {
					break
				}
				gapFinal := Candle{
					InstrumentID: state.candle.instrumentID,
					Symbol:       state.candle.symbol,
					Exchange:     state.candle.exchange,
					Source:       state.candle.source,
					Currency:     state.candle.currency,
					Interval:     state.candle.interval,
					StartTime:    nextStart,
					EndTime:      nextStart + durMs,
					EventTime:    nextStart + durMs,
					UpdatedAt:    processingTimeMs,
					Open:         lastClose,
					High:         lastClose,
					Low:          lastClose,
					Close:        lastClose,
					Volume:       0,
					TradesCount:  0,
					VWAP:         lastClose,
					Bid:          lastBid,
					Ask:          lastAsk,
				}
				finalUpdates = append(finalUpdates, gapFinal)
				nextStart += durMs
			}

			currentStart := bucketStartMs(processingTimeMs, time.Duration(durMs)*time.Millisecond)
			if currentStart < nextStart {
				currentStart = nextStart
			}
			nextState := &candleState{
				candle: candle{
					instrumentID: state.candle.instrumentID,
					symbol:       state.candle.symbol,
					exchange:     state.candle.exchange,
					source:       state.candle.source,
					currency:     state.candle.currency,
					interval:     state.candle.interval,
					startTime:    currentStart,
					endTime:      currentStart + durMs,
					eventTime:    processingTimeMs,
					updatedAt:    processingTimeMs,
					open:         lastClose,
					high:         lastClose,
					low:          lastClose,
					close:        lastClose,
					volume:       0,
					tradesCount:  0,
					notional:     0,
					bid:          lastBid,
					ask:          lastAsk,
				},
				openTime:  processingTimeMs,
				closeTime: processingTimeMs,
			}
			shard.candles[stateKey] = nextState
			shard.lastSeen[stateKey] = processingTimeMs
			live := nextState.toCandle()
			if shouldPublishLiveLocked(shard, stateKey, live, true, processingTimeMs) {
				liveUpdates = append(liveUpdates, live)
			}
		}
		shard.mu.Unlock()

		for _, final := range finalUpdates {
			c.enqueueRedisPublish(candlePublishTypeFinal, final)
		}
		for _, live := range liveUpdates {
			c.enqueueRedisPublish(candlePublishTypeLive, live)
		}
	}
}

func (c *CandleBuilderEngine) runRedisPublishLoop() {
	for {
		select {
		case <-c.stopCh:
			return
		case req := <-c.redisPublishCh:
			switch req.kind {
			case candlePublishTypeFinal:
				if err := c.redis.PublishFinalCandle(context.Background(), req.candle); err != nil {
					log.Printf("candle engine final-candle publish failed interval=%s symbol=%s: %v", req.candle.Interval, req.candle.Symbol, err)
				}
			default:
				if err := c.redis.PublishLastCandle(context.Background(), req.candle); err != nil {
					log.Printf("candle engine live-candle publish failed interval=%s symbol=%s: %v", req.candle.Interval, req.candle.Symbol, err)
				}
			}
		}
	}
}

func (c *CandleBuilderEngine) enqueueRedisPublish(kind candlePublishType, candle Candle) {
	if c == nil || c.redis == nil {
		return
	}
	req := candlePublishRequest{kind: kind, candle: candle}
	select {
	case c.redisPublishCh <- req:
		return
	default:
	}
	// Apply bounded backpressure before dropping updates under bursts.
	wait := 10 * time.Millisecond
	if kind == candlePublishTypeFinal {
		wait = 50 * time.Millisecond
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case c.redisPublishCh <- req:
		return
	case <-timer.C:
		log.Printf(
			"candle engine internal queue full, dropping candle kind=%s interval=%s symbol=%s queue_len=%d queue_cap=%d",
			kind,
			candle.Interval,
			candle.Symbol,
			len(c.redisPublishCh),
			cap(c.redisPublishCh),
		)
	}
}

func envIntOrDefault(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	return v
}

func setQuoteLocked(shard *candleShard, key string, bid, ask float64, eventTime int64) {
	if shard == nil {
		return
	}
	k := strings.ToUpper(strings.TrimSpace(key))
	if k == "" {
		return
	}
	prev, ok := shard.quotes[k]
	if ok && prev.eventTime > eventTime {
		return
	}
	shard.quotes[k] = candleQuoteState{
		bid:       bid,
		ask:       ask,
		eventTime: eventTime,
	}
}

func applyQuoteLocked(shard *candleShard, state *candleState, key string, bid, ask float64, eventTime int64) {
	if shard == nil || state == nil {
		return
	}
	if bid > 0 && ask > 0 && ask >= bid {
		state.candle.bid = bid
		state.candle.ask = ask
		setQuoteLocked(shard, key, bid, ask, eventTime)
		return
	}
	quote, ok := shard.quotes[strings.ToUpper(strings.TrimSpace(key))]
	if ok && quote.bid > 0 && quote.ask > 0 && quote.ask >= quote.bid {
		state.candle.bid = quote.bid
		state.candle.ask = quote.ask
	}
}

func shouldPublishLiveLocked(shard *candleShard, stateKey string, candle Candle, newBucket bool, nowMs int64) bool {
	if shard == nil {
		return false
	}
	prev, ok := shard.lastPublished[stateKey]
	if !ok || newBucket || prev.startTime != candle.StartTime {
		shard.lastPublished[stateKey] = candlePublishedState{
			startTime:   candle.StartTime,
			close:       candle.Close,
			high:        candle.High,
			low:         candle.Low,
			publishedAt: nowMs,
		}
		return true
	}
	changed := !almostEqual(candle.Close, prev.close) || !almostEqual(candle.High, prev.high) || !almostEqual(candle.Low, prev.low)
	if changed {
		shard.lastPublished[stateKey] = candlePublishedState{
			startTime:   candle.StartTime,
			close:       candle.Close,
			high:        candle.High,
			low:         candle.Low,
			publishedAt: nowMs,
		}
		return true
	}
	if nowMs-prev.publishedAt >= candlePublishMinInterval.Milliseconds() {
		prev.publishedAt = nowMs
		shard.lastPublished[stateKey] = prev
		return true
	}
	return false
}

func cleanupShardLocked(shard *candleShard, nowMs int64) {
	if shard == nil {
		return
	}
	ttlMs := candleStateTTL.Milliseconds()
	if ttlMs <= 0 {
		ttlMs = int64((30 * time.Minute).Milliseconds())
	}
	for stateKey, lastSeen := range shard.lastSeen {
		if nowMs-lastSeen <= ttlMs {
			continue
		}
		if strings.HasPrefix(stateKey, "Q|") {
			delete(shard.quotes, strings.TrimPrefix(stateKey, "Q|"))
			delete(shard.lastSeen, stateKey)
			continue
		}
		delete(shard.candles, stateKey)
		delete(shard.lastPublished, stateKey)
		delete(shard.lastSeen, stateKey)
	}
	if len(shard.candles) <= candleMaxStatesPerShard {
		return
	}
	type kv struct {
		key      string
		startTime int64
	}
	oldest := make([]kv, 0, len(shard.candles))
	for k, state := range shard.candles {
		st := int64(0)
		if state != nil {
			st = state.candle.startTime
		}
		oldest = append(oldest, kv{key: k, startTime: st})
	}
	// Simple partial selection by repeated scan to avoid bringing in sort for hot path cleanup.
	removeCount := len(shard.candles) - candleMaxStatesPerShard
	for i := 0; i < removeCount; i++ {
		minIdx := -1
		minStart := int64(0)
		for idx, item := range oldest {
			if item.key == "" {
				continue
			}
			if minIdx == -1 || item.startTime < minStart {
				minIdx = idx
				minStart = item.startTime
			}
		}
		if minIdx == -1 {
			break
		}
		key := oldest[minIdx].key
		oldest[minIdx].key = ""
		delete(shard.candles, key)
		delete(shard.lastPublished, key)
		delete(shard.lastSeen, key)
	}
}

func (s *candleState) toCandle() Candle {
	if s == nil {
		return Candle{}
	}
	vwap := 0.0
	if s.candle.volume > 0 {
		vwap = s.candle.notional / s.candle.volume
	}
	return Candle{
		InstrumentID: s.candle.instrumentID,
		Symbol:       s.candle.symbol,
		Exchange:     s.candle.exchange,
		Source:       s.candle.source,
		Currency:     s.candle.currency,
		Interval:     s.candle.interval,
		StartTime:    s.candle.startTime,
		EndTime:      s.candle.endTime,
		EventTime:    s.candle.eventTime,
		UpdatedAt:    s.candle.updatedAt,
		Open:         s.candle.open,
		High:         s.candle.high,
		Low:          s.candle.low,
		Close:        s.candle.close,
		Volume:       s.candle.volume,
		TradesCount:  s.candle.tradesCount,
		VWAP:         vwap,
		Bid:          s.candle.bid,
		Ask:          s.candle.ask,
	}
}

func (c *CandleBuilderEngine) shardForKey(key string) *candleShard {
	if c == nil || len(c.shards) == 0 {
		return nil
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(strings.ToUpper(strings.TrimSpace(key))))
	idx := int(h.Sum32() % uint32(len(c.shards)))
	return &c.shards[idx]
}

func shardRoutingKey(primaryKey, interval string) string {
	return strings.ToUpper(strings.TrimSpace(primaryKey)) + "|" + strings.ToLower(strings.TrimSpace(interval))
}

func normalizedInstrumentKey(instrumentID, symbol string) string {
	key := strings.ToUpper(strings.TrimSpace(instrumentID))
	if key != "" {
		return key
	}
	return strings.ToUpper(strings.TrimSpace(symbol))
}

func candleStateKey(primaryKey, interval string) string {
	return strings.ToUpper(strings.TrimSpace(primaryKey)) + "|" + strings.ToLower(strings.TrimSpace(interval))
}

func bucketStartMs(tsMs int64, interval time.Duration) int64 {
	if tsMs <= 0 || interval <= 0 {
		return 0
	}
	d := interval.Milliseconds()
	if d <= 0 {
		return 0
	}
	return (tsMs / d) * d
}

func almostEqual(a, b float64) bool {
	return math.Abs(a-b) < candleFloatEpsilon
}
