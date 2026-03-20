package streaming

import (
	"context"
	"fmt"
	"marketlens/data/connectors"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStream struct {
	pool *pgxpool.Pool

	mu       sync.Mutex
	intraday map[string]*barState
	daily    map[string]*barState
	quotes   map[string]quoteState

	stopCh      chan struct{}
	flushWG     sync.WaitGroup
	flushEvery  time.Duration
	flushTimeout time.Duration
	closeOnce   sync.Once
}

type intervalSpec struct {
	name string
	dur  time.Duration
}

type quoteState struct {
	bid       float64
	ask       float64
	eventTime int64
}

type barState struct {
	instrumentID string
	symbol       string
	exchange     string
	currency     string
	barTime      time.Time
	interval     string
	open         float64
	high         float64
	low          float64
	close        float64
	volume       int64
	tradesCount  int64
	notional     float64
	bid          float64
	ask          float64
	dirty        bool
}

var intradayIntervals = []intervalSpec{
	{name: "1s", dur: time.Second},
	{name: "5s", dur: 5 * time.Second},
	{name: "1m", dur: time.Minute},
	{name: "5m", dur: 5 * time.Minute},
	{name: "15m", dur: 15 * time.Minute},
	{name: "1h", dur: time.Hour},
}

const (
	defaultPostgresFlushEvery   = 5 * time.Second
	defaultPostgresFlushTimeout = 5 * time.Second
)

func NewPostgresStream(ctx context.Context, dsn string) (*PostgresStream, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	p := &PostgresStream{
		pool:     pool,
		intraday: map[string]*barState{},
		daily:    map[string]*barState{},
		quotes:   map[string]quoteState{},
		stopCh:   make(chan struct{}),
		flushEvery: defaultPostgresFlushEvery,
		flushTimeout: defaultPostgresFlushTimeout,
	}
	p.startFlushLoop()
	return p, nil
}

func (p *PostgresStream) Setup(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return nil
	}
	const ddl = `
CREATE TABLE IF NOT EXISTS prices_intraday (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    bar_time TIMESTAMP NOT NULL,
    interval VARCHAR(10) NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    volume BIGINT NOT NULL DEFAULT 0,
    trades_count INTEGER NOT NULL DEFAULT 0,
    vwap NUMERIC(18,6),
    bid NUMERIC(18,6),
    ask NUMERIC(18,6),
    exchange VARCHAR(20),
    currency VARCHAR(10),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (instrument_id, interval)
);

CREATE TABLE IF NOT EXISTS prices_daily (
    id BIGSERIAL PRIMARY KEY,
    instrument_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    trade_date DATE NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    adjusted_close NUMERIC(18,6),
    volume BIGINT NOT NULL DEFAULT 0,
    trades_count INTEGER NOT NULL DEFAULT 0,
    vwap NUMERIC(18,6),
    exchange VARCHAR(20),
    currency VARCHAR(10),
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (instrument_id, trade_date)
);

CREATE INDEX IF NOT EXISTS idx_prices_intraday_instrument_time ON prices_intraday(instrument_id, bar_time DESC);
CREATE INDEX IF NOT EXISTS idx_prices_intraday_interval ON prices_intraday(interval);
CREATE INDEX IF NOT EXISTS idx_prices_daily_instrument_date ON prices_daily(instrument_id, trade_date DESC);

-- Keep only the latest intraday row per instrument+interval (current snapshot semantics).
DELETE FROM prices_intraday p
USING (
    SELECT id
    FROM (
        SELECT id,
               ROW_NUMBER() OVER (
                   PARTITION BY instrument_id, interval
                   ORDER BY bar_time DESC, created_at DESC, id DESC
               ) AS rn
        FROM prices_intraday
    ) ranked
    WHERE ranked.rn > 1
) stale
WHERE p.id = stale.id;

-- Migrate legacy uniqueness (instrument_id, bar_time, interval) -> (instrument_id, interval).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'prices_intraday_instrument_id_bar_time_interval_key'
    ) THEN
        ALTER TABLE prices_intraday
            DROP CONSTRAINT prices_intraday_instrument_id_bar_time_interval_key;
    END IF;
END $$;

-- Keep only the table-level unique constraint (prices_intraday_instrument_id_interval_key)
-- to avoid duplicate unique indexes on the same key.
DROP INDEX IF EXISTS idx_prices_intraday_instrument_interval;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_prices_intraday_instrument'
    ) THEN
        ALTER TABLE prices_intraday
            ADD CONSTRAINT fk_prices_intraday_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_prices_daily_instrument'
    ) THEN
        ALTER TABLE prices_daily
            ADD CONSTRAINT fk_prices_daily_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;
`
	_, err := p.pool.Exec(ctx, ddl)
	return err
}

func (p *PostgresStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if p == nil || p.pool == nil {
		return nil
	}
	_ = ctx
	symbol := strings.ToUpper(strings.TrimSpace(evt.Symbol))
	instrumentID := strings.TrimSpace(evt.InstrumentID)
	if instrumentID == "" {
		instrumentID = symbol
	}
	source := strings.ToLower(strings.TrimSpace(evt.Source))
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	if exchange == "" {
		exchange = defaultExchangeForPostgresSource(source)
	}
	currency := strings.ToUpper(strings.TrimSpace(evt.Currency))
	if currency == "" {
		currency = defaultCurrencyForPostgresSource(source)
	}
	eventType := strings.ToLower(strings.TrimSpace(evt.EventType))
	if symbol == "" || source == "" || eventType == "" {
		return nil
	}
	if evt.IsSynthetic {
		return nil
	}

	// Quant-grade path: persist only computed price bars.
	if eventType == "q" {
		p.updateQuoteCache(instrumentID, symbol, evt.Bid, evt.Ask, evt.EventTime)
		return nil
	}

	// NSE path: build OHLC from price updates (derived trade-like stream; size can be zero).
	// Other sources (e.g. Alpaca) keep strict trade-only OHLC progression.
	if source == "nse" {
		if evt.Price <= 0 {
			return nil
		}
	} else if eventType != "t" || evt.Price <= 0 {
		return nil
	}

	_, _ = p.aggregateBars(instrumentID, symbol, exchange, currency, evt)
	return nil
}

func (p *PostgresStream) updateQuoteCache(instrumentID, symbol string, bid, ask float64, eventTime int64) {
	keyPrimary := instrumentID
	if keyPrimary == "" {
		keyPrimary = symbol
	}
	keySymbol := symbol

	p.mu.Lock()
	defer p.mu.Unlock()
	for _, k := range []string{keyPrimary, keySymbol} {
		if strings.TrimSpace(k) == "" {
			continue
		}
		prev, ok := p.quotes[k]
		if ok && prev.eventTime > eventTime {
			continue
		}
		p.quotes[k] = quoteState{
			bid:       bid,
			ask:       ask,
			eventTime: eventTime,
		}
	}
}

func (p *PostgresStream) aggregateBars(instrumentID, symbol, exchange, currency string, evt connectors.MarketEvent) ([]*barState, *barState) {
	ts := time.UnixMilli(evt.EventTime).UTC()
	size := evt.Size
	if size < 0 {
		size = 0
	}
	vol := int64(size)

	p.mu.Lock()
	defer p.mu.Unlock()

	quote := p.pickQuote(instrumentID, symbol)
	out := make([]*barState, 0, len(intradayIntervals))
	for _, spec := range intradayIntervals {
		start := ts.Truncate(spec.dur)
		key := barKey(instrumentID, symbol, spec.name, start)
		state := p.intraday[key]
		if state == nil {
			state = &barState{
				instrumentID: instrumentID,
				symbol:       symbol,
				exchange:     exchange,
				currency:     currency,
				barTime:      start,
				interval:     spec.name,
				open:         evt.Price,
				high:         evt.Price,
				low:          evt.Price,
				close:        evt.Price,
			}
			p.intraday[key] = state
		}
		applyTradeToBar(state, evt.Price, vol)
		if quote.bid > 0 {
			state.bid = quote.bid
		} else if evt.Bid > 0 {
			state.bid = evt.Bid
		}
		if quote.ask > 0 {
			state.ask = quote.ask
		} else if evt.Ask > 0 {
			state.ask = evt.Ask
		}
		out = append(out, cloneBar(state))
	}

	dayStart := time.Date(ts.Year(), ts.Month(), ts.Day(), 0, 0, 0, 0, time.UTC)
	dKey := barKey(instrumentID, symbol, "1d", dayStart)
	dState := p.daily[dKey]
	if dState == nil {
		dState = &barState{
			instrumentID: instrumentID,
			symbol:       symbol,
			exchange:     exchange,
			currency:     currency,
			barTime:      dayStart,
			interval:     "1d",
			open:         evt.Price,
			high:         evt.Price,
			low:          evt.Price,
			close:        evt.Price,
		}
		p.daily[dKey] = dState
	}
	applyTradeToBar(dState, evt.Price, vol)
	return out, cloneBar(dState)
}

func (p *PostgresStream) pickQuote(instrumentID, symbol string) quoteState {
	if instrumentID != "" {
		if q, ok := p.quotes[instrumentID]; ok {
			return q
		}
	}
	if q, ok := p.quotes[symbol]; ok {
		return q
	}
	return quoteState{}
}

func applyTradeToBar(b *barState, price float64, volume int64) {
	if b == nil {
		return
	}
	if price > b.high {
		b.high = price
	}
	if price < b.low {
		b.low = price
	}
	b.close = price
	if volume > 0 {
		b.volume += volume
		b.tradesCount++
		b.notional += price * float64(volume)
	}
	b.dirty = true
}

func cloneBar(b *barState) *barState {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

func (p *PostgresStream) upsertIntradayBar(ctx context.Context, b *barState) error {
	if p == nil || p.pool == nil || b == nil {
		return nil
	}
	vwap := 0.0
	if b.volume > 0 {
		vwap = b.notional / float64(b.volume)
	}
	_, err := p.pool.Exec(ctx, `
INSERT INTO prices_intraday (
    instrument_id, symbol, bar_time, interval,
    open, high, low, close, volume, trades_count, vwap, bid, ask, exchange, currency, created_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, NOW()
)
ON CONFLICT (instrument_id, interval)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    bar_time = EXCLUDED.bar_time,
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trades_count = EXCLUDED.trades_count,
    vwap = EXCLUDED.vwap,
    bid = EXCLUDED.bid,
    ask = EXCLUDED.ask,
    exchange = EXCLUDED.exchange,
    currency = EXCLUDED.currency
`, b.instrumentID, b.symbol, b.barTime, b.interval, b.open, b.high, b.low, b.close, b.volume, b.tradesCount, vwap, nullIfZero(b.bid), nullIfZero(b.ask), b.exchange, b.currency)
	if err != nil {
		return fmt.Errorf("postgres intraday bar upsert failed: %w", err)
	}
	return nil
}

func (p *PostgresStream) upsertDailyBar(ctx context.Context, b *barState) error {
	if p == nil || p.pool == nil || b == nil {
		return nil
	}
	vwap := 0.0
	if b.volume > 0 {
		vwap = b.notional / float64(b.volume)
	}
	_, err := p.pool.Exec(ctx, `
INSERT INTO prices_daily (
    instrument_id, symbol, trade_date, open, high, low, close, adjusted_close,
    volume, trades_count, vwap, exchange, currency, created_at, updated_at
) VALUES (
    $1, $2, $3::date, $4, $5, $6, $7, NULL,
    $8, $9, $10, $11, $12, NOW(), NOW()
)
ON CONFLICT (instrument_id, trade_date)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    trades_count = EXCLUDED.trades_count,
    vwap = EXCLUDED.vwap,
    exchange = EXCLUDED.exchange,
    currency = EXCLUDED.currency,
    updated_at = NOW()
`, b.instrumentID, b.symbol, b.barTime.Format("2006-01-02"), b.open, b.high, b.low, b.close, b.volume, b.tradesCount, vwap, b.exchange, b.currency)
	if err != nil {
		return fmt.Errorf("postgres daily bar upsert failed: %w", err)
	}
	return nil
}

func barKey(instrumentID, symbol, interval string, barTime time.Time) string {
	id := strings.TrimSpace(instrumentID)
	if id == "" {
		id = strings.ToUpper(strings.TrimSpace(symbol))
	}
	return id + "|" + interval + "|" + barTime.Format(time.RFC3339)
}

func nullIfZero(v float64) any {
	if v == 0 {
		return nil
	}
	return v
}

func defaultCurrencyForPostgresSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "INR"
	case "alpaca", "nasdaq", "sec", "economic":
		return "USD"
	default:
		return ""
	}
}

func defaultExchangeForPostgresSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func (p *PostgresStream) Close() error {
	if p == nil || p.pool == nil {
		return nil
	}
	p.closeOnce.Do(func() {
		close(p.stopCh)
		p.flushWG.Wait()
		flushCtx, cancel := context.WithTimeout(context.Background(), p.flushTimeout)
		_ = p.flushNow(flushCtx)
		cancel()
		p.pool.Close()
	})
	return nil
}

func (p *PostgresStream) startFlushLoop() {
	if p == nil || p.pool == nil {
		return
	}
	flushEvery := p.flushEvery
	if flushEvery <= 0 {
		flushEvery = defaultPostgresFlushEvery
	}
	p.flushWG.Add(1)
	go func() {
		defer p.flushWG.Done()
		ticker := time.NewTicker(flushEvery)
		defer ticker.Stop()
		for {
			select {
			case <-p.stopCh:
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(context.Background(), p.flushTimeout)
				if err := p.flushNow(ctx); err != nil {
					// Keep retrying on next cycle; avoid breaking realtime ingestion.
					_ = err
				}
				cancel()
			}
		}
	}()
}

func (p *PostgresStream) flushNow(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return nil
	}
	now := time.Now().UTC()
	intradayBars, dailyBars := p.collectDirtyBarsForFlush(now)
	for _, b := range intradayBars {
		if err := p.upsertIntradayBar(ctx, b); err != nil {
			return err
		}
		p.markBarCleanIfUnchanged(b)
	}
	for _, b := range dailyBars {
		if err := p.upsertDailyBar(ctx, b); err != nil {
			return err
		}
		p.markBarCleanIfUnchanged(b)
	}
	return nil
}

func (p *PostgresStream) collectDirtyBarsForFlush(now time.Time) ([]*barState, []*barState) {
	p.mu.Lock()
	defer p.mu.Unlock()

	intradayBars := make([]*barState, 0, len(p.intraday))
	for _, b := range p.intraday {
		if b == nil || !b.dirty {
			continue
		}
		intradayBars = append(intradayBars, cloneBar(b))
	}

	dailyBars := make([]*barState, 0, len(p.daily))
	cutoff := now.AddDate(0, 0, -2)
	for key, b := range p.daily {
		if b == nil {
			continue
		}
		if b.barTime.Before(cutoff) {
			delete(p.daily, key)
			continue
		}
		if !b.dirty {
			continue
		}
		if !shouldFlushDailyBarAtEOD(now, b) {
			continue
		}
		dailyBars = append(dailyBars, cloneBar(b))
	}

	return intradayBars, dailyBars
}

func (p *PostgresStream) markBarCleanIfUnchanged(snapshot *barState) {
	if p == nil || snapshot == nil {
		return
	}
	key := barKey(snapshot.instrumentID, snapshot.symbol, snapshot.interval, snapshot.barTime)
	p.mu.Lock()
	defer p.mu.Unlock()

	var current *barState
	if snapshot.interval == "1d" {
		current = p.daily[key]
	} else {
		current = p.intraday[key]
	}
	if current == nil {
		return
	}
	// Clear dirty only if the in-memory state has not changed since we captured this snapshot.
	if current.open == snapshot.open &&
		current.high == snapshot.high &&
		current.low == snapshot.low &&
		current.close == snapshot.close &&
		current.volume == snapshot.volume &&
		current.tradesCount == snapshot.tradesCount &&
		current.notional == snapshot.notional &&
		current.bid == snapshot.bid &&
		current.ask == snapshot.ask {
		current.dirty = false
	}
}

func shouldFlushDailyBarAtEOD(now time.Time, b *barState) bool {
	if b == nil {
		return false
	}
	loc := time.UTC
	closeHour := 16
	closeMinute := 0
	if strings.EqualFold(strings.TrimSpace(b.exchange), "NSE") {
		if nseLoc, err := time.LoadLocation("Asia/Kolkata"); err == nil {
			loc = nseLoc
		}
		closeHour = 15
		closeMinute = 30
	} else {
		if nyLoc, err := time.LoadLocation("America/New_York"); err == nil {
			loc = nyLoc
		}
	}
	nowLocal := now.In(loc)
	barLocal := b.barTime.In(loc)
	today := time.Date(nowLocal.Year(), nowLocal.Month(), nowLocal.Day(), 0, 0, 0, 0, loc)
	barDay := time.Date(barLocal.Year(), barLocal.Month(), barLocal.Day(), 0, 0, 0, 0, loc)
	if barDay.Before(today) {
		return true
	}
	if !barDay.Equal(today) {
		return false
	}
	closeTime := time.Date(today.Year(), today.Month(), today.Day(), closeHour, closeMinute, 0, 0, loc)
	return !nowLocal.Before(closeTime)
}
