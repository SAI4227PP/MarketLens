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
CREATE TABLE IF NOT EXISTS live_snapshot (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    segment VARCHAR(32) NOT NULL DEFAULT 'EQUITY',
    trading_status VARCHAR(32) NOT NULL DEFAULT 'Active',
    prices JSONB NOT NULL DEFAULT '{}'::jsonb,
    change_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    range_52_week JSONB NOT NULL DEFAULT '{}'::jsonb,
    day_range JSONB NOT NULL DEFAULT '{}'::jsonb,
    circuit_limits JSONB NOT NULL DEFAULT '{}'::jsonb,
    market_depth JSONB NOT NULL DEFAULT '{}'::jsonb,
    pre_open JSONB NOT NULL DEFAULT '{}'::jsonb,
    feed_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id)
);

CREATE TABLE IF NOT EXISTS daily_candles (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    trade_date DATE NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    previous_close NUMERIC(18,6),
    volume BIGINT,
    turnover NUMERIC(20,4),
    vwap NUMERIC(18,6),
    change_abs NUMERIC(18,6),
    change_pct NUMERIC(18,6),
    range_52_week_high NUMERIC(18,6),
    range_52_week_low NUMERIC(18,6),
    source JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, trade_date)
);

CREATE TABLE IF NOT EXISTS intraday_candles (
    id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL,
    symbol VARCHAR(32),
    interval VARCHAR(10) NOT NULL,
    candle_start TIMESTAMPTZ NOT NULL,
    candle_end TIMESTAMPTZ NOT NULL,
    open NUMERIC(18,6) NOT NULL,
    high NUMERIC(18,6) NOT NULL,
    low NUMERIC(18,6) NOT NULL,
    close NUMERIC(18,6) NOT NULL,
    volume BIGINT,
    turnover NUMERIC(20,4),
    vwap NUMERIC(18,6),
    is_closed BOOLEAN NOT NULL DEFAULT TRUE,
    source JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (instrument_id, interval, candle_start)
);

CREATE INDEX IF NOT EXISTS idx_live_snapshot_symbol ON live_snapshot(symbol);
CREATE INDEX IF NOT EXISTS idx_daily_candles_instrument_date ON daily_candles(instrument_id, trade_date DESC);
CREATE INDEX IF NOT EXISTS idx_intraday_candles_instr_interval_time ON intraday_candles(instrument_id, interval, candle_start DESC);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_live_snapshot_instrument'
    ) THEN
        ALTER TABLE live_snapshot
            ADD CONSTRAINT fk_live_snapshot_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_daily_candles_instrument'
    ) THEN
        ALTER TABLE daily_candles
            ADD CONSTRAINT fk_daily_candles_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'fk_intraday_candles_instrument'
    ) THEN
        ALTER TABLE intraday_candles
            ADD CONSTRAINT fk_intraday_candles_instrument
            FOREIGN KEY (instrument_id)
            REFERENCES instruments(instrument_id)
            ON UPDATE CASCADE
            ON DELETE CASCADE;
    END IF;
END $$;

ALTER TABLE IF EXISTS corporate_announcements
	ADD COLUMN IF NOT EXISTS attachment_text TEXT;

ALTER TABLE IF EXISTS corporate_announcements
    ADD COLUMN IF NOT EXISTS attachment_url TEXT;

ALTER TABLE IF EXISTS corporate_announcements
	ADD COLUMN IF NOT EXISTS instrument_id VARCHAR(64);

ALTER TABLE IF EXISTS corporate_actions
	ADD COLUMN IF NOT EXISTS instrument_id VARCHAR(64);

CREATE INDEX IF NOT EXISTS idx_corporate_announcements_instrument_id
	ON corporate_announcements(instrument_id);

CREATE INDEX IF NOT EXISTS idx_corporate_actions_instrument_id
	ON corporate_actions(instrument_id);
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
	if instrumentID == "" || symbol == "" || source == "" || eventType == "" || evt.EventTime <= 0 {
		return nil
	}
	// Keep synthetic snapshot events (used by NSE price-only stream); drop other synthetic events.
	if evt.IsSynthetic && eventType != "snapshot" {
		return nil
	}

	// Quote updates are used only to maintain bid/ask cache.
	if eventType == "q" || eventType == "quote" {
		p.updateQuoteCache(instrumentID, symbol, evt.Bid, evt.Ask, evt.EventTime)
		return nil
	}

	// NSE can emit price-only updates (size unavailable) on snapshot/trade paths.
	// Treat those as trade-like price updates for OHLC progression.
	if source == "nse" {
		if eventType == "snapshot" {
			p.updateQuoteCache(instrumentID, symbol, evt.Bid, evt.Ask, evt.EventTime)
		}
		if (eventType != "t" && eventType != "trade" && eventType != "snapshot") || evt.Price <= 0 {
			return nil
		}
	} else {
		// Non-NSE sources stay strict trade+size for quant-grade OHLC.
		if (eventType != "t" && eventType != "trade") || evt.Price <= 0 || evt.Size <= 0 {
			return nil
		}
	}

	_, _ = p.aggregateBars(instrumentID, symbol, exchange, currency, evt)
	return nil
}

func (p *PostgresStream) PublishCalendarEvent(ctx context.Context, channel string, record map[string]any) error {
	if p == nil || p.pool == nil || record == nil {
		return nil
	}

	op := strings.ToLower(strings.TrimSpace(asString(record["op"])))
	eventID := strings.TrimSpace(asString(record["event_id"]))
	if eventID == "" {
		return nil
	}

	if op == "delete" {
		table := calendarTableForRecord(channel, record)
		if table == "" {
			return nil
		}
		_, err := p.pool.Exec(ctx, "DELETE FROM "+table+" WHERE event_id=$1", eventID)
		return err
	}

	if op != "insert" && op != "update" {
		return nil
	}

	table := calendarTableForRecord(channel, record)
	switch table {
	case "corporate_announcements":
		return p.upsertCorporateAnnouncement(ctx, record)
	case "corporate_actions":
		return p.upsertCorporateAction(ctx, record)
	default:
		return nil
	}
}

func calendarTableForRecord(channel string, record map[string]any) string {
	ch := strings.ToLower(strings.TrimSpace(channel))
	if ch == "calendar_announcements" {
		return "corporate_announcements"
	}
	if ch == "calendar_actions" {
		return "corporate_actions"
	}

	stream := strings.ToLower(strings.TrimSpace(asString(record["stream"])))
	if strings.Contains(stream, "announcement") {
		return "corporate_announcements"
	}
	if strings.Contains(stream, "action") {
		return "corporate_actions"
	}

	rawType := strings.ToLower(strings.TrimSpace(asString(record["raw_type"])))
	if strings.Contains(rawType, "announcement") {
		return "corporate_announcements"
	}
	if strings.Contains(rawType, "action") {
		return "corporate_actions"
	}

	return ""
}

func (p *PostgresStream) upsertCorporateAnnouncement(ctx context.Context, record map[string]any) error {
	eventID := strings.TrimSpace(asString(record["event_id"]))
	if eventID == "" {
		return nil
	}
	date := normalizeCalendarDate(asString(record["date"]), asInt64(record["event_timestamp"]))
	eventTime := strings.TrimSpace(asString(record["event_time"]))
	if eventTime == "" {
		eventTime = "UNKNOWN"
	}
	exchange := normalizeCalendarText(asString(record["exchange"]), "NSE")
	symbol := strings.ToUpper(strings.TrimSpace(asString(record["symbol"])))
	instrumentID := p.resolveCalendarInstrumentID(ctx, symbol, exchange)

	_, err := p.pool.Exec(ctx, `
INSERT INTO corporate_announcements (
	event_id, instrument_id, exchange, symbol, name, sector, event_type, event_category,
	date, event_timestamp, event_time, headline, short_title, display_date,
	event_group, description, attachment_text, attachment_url, is_important, importance_score,
	is_upcoming, days_to_event, source, raw_type, ingested_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9::date, $10, $11, $12, $13, $14,
	$15, $16, $17, $18, $19, $20,
	$21, $22, $23, $24, NOW()
)
ON CONFLICT (event_id)
DO UPDATE SET
	instrument_id = EXCLUDED.instrument_id,
	exchange = EXCLUDED.exchange,
	symbol = EXCLUDED.symbol,
	name = EXCLUDED.name,
	sector = EXCLUDED.sector,
	event_type = EXCLUDED.event_type,
	event_category = EXCLUDED.event_category,
	date = EXCLUDED.date,
	event_timestamp = EXCLUDED.event_timestamp,
	event_time = EXCLUDED.event_time,
	headline = EXCLUDED.headline,
	short_title = EXCLUDED.short_title,
	display_date = EXCLUDED.display_date,
	event_group = EXCLUDED.event_group,
	description = EXCLUDED.description,
	attachment_text = EXCLUDED.attachment_text,
	attachment_url = EXCLUDED.attachment_url,
	is_important = EXCLUDED.is_important,
	importance_score = EXCLUDED.importance_score,
	is_upcoming = EXCLUDED.is_upcoming,
	days_to_event = EXCLUDED.days_to_event,
	source = EXCLUDED.source,
	raw_type = EXCLUDED.raw_type,
	ingested_at = NOW()
`,
		eventID,
		normalizeNullableText(instrumentID),
		exchange,
		symbol,
		normalizeCalendarText(asString(record["name"]), "UNKNOWN"),
		normalizeNullableText(asString(record["sector"])),
		normalizeCalendarText(asString(record["event_type"]), "other"),
		normalizeCalendarText(asString(record["event_category"]), "announcement"),
		date,
		asInt64(record["event_timestamp"]),
		eventTime,
		normalizeNullableText(asString(record["headline"])),
		normalizeNullableText(asString(record["short_title"])),
		normalizeNullableText(asString(record["display_date"])),
		normalizeNullableText(asString(record["event_group"])),
		normalizeNullableText(asString(record["description"])),
		normalizeNullableText(firstNonEmptyCalendarText(record,
			"attachment_text",
			"announcementText",
			"attchmntText",
		)),
		normalizeNullableText(firstNonEmptyCalendarText(record,
			"attachment_url",
			"attachmentUrl",
			"attachment_uri",
			"attachmentUri",
			"attchmntFile",
		)),
		asBool(record["is_important"]),
		int(asInt64(record["importance_score"])),
		asBool(record["is_upcoming"]),
		int(asInt64(record["days_to_event"])),
		normalizeCalendarText(asString(record["source"]), "nse"),
		normalizeCalendarText(asString(record["raw_type"]), "corporate_announcements"),
	)
	return err
}

func (p *PostgresStream) upsertCorporateAction(ctx context.Context, record map[string]any) error {
	eventID := strings.TrimSpace(asString(record["event_id"]))
	if eventID == "" {
		return nil
	}
	date := normalizeCalendarDate(asString(record["date"]), asInt64(record["event_timestamp"]))
	eventTime := strings.TrimSpace(asString(record["event_time"]))
	if eventTime == "" {
		eventTime = "UNKNOWN"
	}
	exchange := normalizeCalendarText(asString(record["exchange"]), "NSE")
	symbol := strings.ToUpper(strings.TrimSpace(asString(record["symbol"])))
	instrumentID := p.resolveCalendarInstrumentID(ctx, symbol, exchange)

	_, err := p.pool.Exec(ctx, `
INSERT INTO corporate_actions (
	event_id, instrument_id, exchange, symbol, name, sector, event_type, event_category,
	date, event_timestamp, event_time, headline, short_title, display_date,
	event_group, description, ex_date, record_date, value, currency,
	is_important, importance_score, is_upcoming, days_to_event, source, raw_type, ingested_at
) VALUES (
	$1, $2, $3, $4, $5, $6, $7, $8,
	$9::date, $10, $11, $12, $13, $14,
	$15, $16, $17::date, $18::date, $19, $20,
	$21, $22, $23, $24, $25, $26, NOW()
)
ON CONFLICT (event_id)
DO UPDATE SET
	instrument_id = EXCLUDED.instrument_id,
	exchange = EXCLUDED.exchange,
	symbol = EXCLUDED.symbol,
	name = EXCLUDED.name,
	sector = EXCLUDED.sector,
	event_type = EXCLUDED.event_type,
	event_category = EXCLUDED.event_category,
	date = EXCLUDED.date,
	event_timestamp = EXCLUDED.event_timestamp,
	event_time = EXCLUDED.event_time,
	headline = EXCLUDED.headline,
	short_title = EXCLUDED.short_title,
	display_date = EXCLUDED.display_date,
	event_group = EXCLUDED.event_group,
	description = EXCLUDED.description,
	ex_date = EXCLUDED.ex_date,
	record_date = EXCLUDED.record_date,
	value = EXCLUDED.value,
	currency = EXCLUDED.currency,
	is_important = EXCLUDED.is_important,
	importance_score = EXCLUDED.importance_score,
	is_upcoming = EXCLUDED.is_upcoming,
	days_to_event = EXCLUDED.days_to_event,
	source = EXCLUDED.source,
	raw_type = EXCLUDED.raw_type,
	ingested_at = NOW()
`,
		eventID,
		normalizeNullableText(instrumentID),
		exchange,
		symbol,
		normalizeCalendarText(asString(record["name"]), "UNKNOWN"),
		normalizeNullableText(asString(record["sector"])),
		normalizeCalendarText(asString(record["event_type"]), "other"),
		normalizeCalendarText(asString(record["event_category"]), "action"),
		date,
		asInt64(record["event_timestamp"]),
		eventTime,
		normalizeNullableText(asString(record["headline"])),
		normalizeNullableText(asString(record["short_title"])),
		normalizeNullableText(asString(record["display_date"])),
		normalizeNullableText(asString(record["event_group"])),
		normalizeNullableText(asString(record["description"])),
		normalizeNullableDate(asString(record["ex_date"])),
		normalizeNullableDate(asString(record["record_date"])),
		asFloat64(record["value"]),
		normalizeNullableText(asString(record["currency"])),
		asBool(record["is_important"]),
		int(asInt64(record["importance_score"])),
		asBool(record["is_upcoming"]),
		int(asInt64(record["days_to_event"])),
		normalizeCalendarText(asString(record["source"]), "nse"),
		normalizeCalendarText(asString(record["raw_type"]), "corporate_actions"),
	)
	return err
}

func (p *PostgresStream) resolveCalendarInstrumentID(ctx context.Context, symbol, exchange string) string {
	if p == nil || p.pool == nil {
		return ""
	}
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	if sym == "" {
		return ""
	}
	ex := strings.ToUpper(strings.TrimSpace(exchange))
	const q = `
WITH exchange_aliases AS (
	SELECT $2::text AS ex
	UNION ALL SELECT CASE WHEN $2 = 'NSE' THEN 'XNSE' WHEN $2 = 'XNSE' THEN 'NSE' WHEN $2 = 'BSE' THEN 'XBOM' WHEN $2 = 'XBOM' THEN 'BSE' ELSE $2 END
),
symbol_match AS (
	SELECT i.instrument_id, i.updated_at, 0 AS rank_order
	FROM instruments i
	WHERE upper(trim(coalesce(i.symbol, ''))) = $1
	  AND (
		$2 = ''
		OR upper(trim(coalesce(i.market, ''))) IN (SELECT ex FROM exchange_aliases)
	  )
),
listing_match AS (
	SELECT i.instrument_id, i.updated_at, 1 AS rank_order
	FROM instrument_identifiers ii
	JOIN instruments i ON i.instrument_id = ii.instrument_id
	JOIN LATERAL jsonb_array_elements(coalesce(ii.listings, '[]'::jsonb)) li ON TRUE
	WHERE upper(trim(coalesce(li->>'symbol', li->>'trading_symbol', ''))) = $1
	  AND (
		$2 = ''
		OR upper(trim(coalesce(li->>'exchange', ''))) IN (SELECT ex FROM exchange_aliases)
		OR upper(trim(coalesce(i.market, ''))) IN (SELECT ex FROM exchange_aliases)
	  )
)
SELECT instrument_id
FROM (
	SELECT instrument_id, updated_at, rank_order FROM symbol_match
	UNION ALL
	SELECT instrument_id, updated_at, rank_order FROM listing_match
) m
ORDER BY rank_order ASC, updated_at DESC
LIMIT 1`
	var instrumentID string
	if err := p.pool.QueryRow(ctx, q, sym, ex).Scan(&instrumentID); err != nil {
		return ""
	}
	return strings.TrimSpace(instrumentID)
}

func normalizeCalendarText(v, fallback string) string {
	t := strings.TrimSpace(v)
	if t == "" {
		return fallback
	}
	return t
}

func normalizeNullableText(v string) any {
	t := strings.TrimSpace(v)
	if t == "" {
		return nil
	}
	return t
}

func firstNonEmptyCalendarText(record map[string]any, keys ...string) string {
	for _, key := range keys {
		t := strings.TrimSpace(asString(record[key]))
		if t == "" || t == "-" || strings.EqualFold(t, "null") || strings.EqualFold(t, "n/a") {
			continue
		}
		return t
	}
	return ""
}

func normalizeCalendarDate(v string, eventTimestamp int64) string {
	if d := strings.TrimSpace(v); d != "" {
		if _, err := time.Parse("2006-01-02", d); err == nil {
			return d
		}
	}
	if eventTimestamp > 0 {
		return time.UnixMilli(eventTimestamp).UTC().Format("2006-01-02")
	}
	return time.Now().UTC().Format("2006-01-02")
}

func normalizeNullableDate(v string) any {
	d := strings.TrimSpace(v)
	if d == "" {
		return nil
	}
	if _, err := time.Parse("2006-01-02", d); err != nil {
		return nil
	}
	return d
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
		if state.exchange == "" {
			state.exchange = exchange
		}
		if state.currency == "" {
			state.currency = currency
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
	if dState.exchange == "" {
		dState.exchange = exchange
	}
	if dState.currency == "" {
		dState.currency = currency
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
	b.tradesCount++
	if volume > 0 {
		b.volume += volume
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
	candleEnd := b.barTime.Add(intervalDuration(b.interval))
	_, err := p.pool.Exec(ctx, `
INSERT INTO intraday_candles (
    instrument_id, symbol, interval, candle_start, candle_end,
    open, high, low, close, volume, turnover, vwap, is_closed, source, created_at, updated_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8, $9, $10, $11, $12, TRUE,
    jsonb_build_object('provider', $13, 'exchange', $14, 'currency', $15),
    NOW(), NOW()
)
ON CONFLICT (instrument_id, interval, candle_start)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    candle_end = EXCLUDED.candle_end,
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    volume = EXCLUDED.volume,
    turnover = EXCLUDED.turnover,
    vwap = EXCLUDED.vwap,
    is_closed = EXCLUDED.is_closed,
    source = EXCLUDED.source,
    updated_at = NOW()
`, b.instrumentID, b.symbol, b.interval, b.barTime, candleEnd, b.open, b.high, b.low, b.close, b.volume, b.notional, vwap, b.sourceProvider(), b.exchange, b.currency)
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
INSERT INTO daily_candles (
    instrument_id, symbol, trade_date, open, high, low, close,
    previous_close, volume, turnover, vwap, change_abs, change_pct,
    range_52_week_high, range_52_week_low, source, created_at, updated_at
) VALUES (
    $1, $2, $3::date, $4, $5, $6, $7,
    NULL, $8, $9, $10, NULL, NULL,
    NULL, NULL, jsonb_build_object('provider', $11, 'exchange', $12, 'currency', $13), NOW(), NOW()
)
ON CONFLICT (instrument_id, trade_date)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    previous_close = EXCLUDED.previous_close,
    volume = EXCLUDED.volume,
    turnover = EXCLUDED.turnover,
    vwap = EXCLUDED.vwap,
    change_abs = EXCLUDED.change_abs,
    change_pct = EXCLUDED.change_pct,
    range_52_week_high = EXCLUDED.range_52_week_high,
    range_52_week_low = EXCLUDED.range_52_week_low,
    source = EXCLUDED.source,
    updated_at = NOW()
`, b.instrumentID, b.symbol, b.barTime.Format("2006-01-02"), b.open, b.high, b.low, b.close, b.volume, b.notional, vwap, b.sourceProvider(), b.exchange, b.currency)
	if err != nil {
		return fmt.Errorf("postgres daily bar upsert failed: %w", err)
	}
	return nil
}

func (p *PostgresStream) upsertLiveSnapshot(ctx context.Context, b *barState) error {
	if p == nil || p.pool == nil || b == nil {
		return nil
	}
	vwap := 0.0
	if b.volume > 0 {
		vwap = b.notional / float64(b.volume)
	}
	_, err := p.pool.Exec(ctx, `
INSERT INTO live_snapshot (
    instrument_id, symbol, segment, trading_status,
    prices, change_metrics, range_52_week, day_range, circuit_limits,
    market_depth, pre_open, feed_meta, created_at, updated_at
) VALUES (
    $1, $2, 'EQUITY', 'Active',
    jsonb_build_object(
        'open', $3,
        'high', $4,
        'low', $5,
        'lastPrice', $6,
        'previousClose', NULL,
        'close', $6,
        'vwap', $7
    ),
    '{}'::jsonb,
    '{}'::jsonb,
    jsonb_build_object('high', $4, 'low', $5),
    '{}'::jsonb,
    jsonb_build_object('bid', $8, 'ask', $9),
    '{}'::jsonb,
    jsonb_build_object('provider', $10, 'lastUpdateTime', NOW()),
    NOW(), NOW()
)
ON CONFLICT (instrument_id)
DO UPDATE SET
    symbol = EXCLUDED.symbol,
    segment = EXCLUDED.segment,
    trading_status = EXCLUDED.trading_status,
    prices = EXCLUDED.prices,
    change_metrics = EXCLUDED.change_metrics,
    range_52_week = EXCLUDED.range_52_week,
    day_range = EXCLUDED.day_range,
    circuit_limits = EXCLUDED.circuit_limits,
    market_depth = EXCLUDED.market_depth,
    pre_open = EXCLUDED.pre_open,
    feed_meta = EXCLUDED.feed_meta,
    updated_at = NOW()
`, b.instrumentID, b.symbol, b.open, b.high, b.low, b.close, vwap, nullIfZero(b.bid), nullIfZero(b.ask), b.sourceProvider())
	if err != nil {
		return fmt.Errorf("postgres live snapshot upsert failed: %w", err)
	}
	return nil
}

func (b *barState) sourceProvider() string {
	if strings.TrimSpace(b.exchange) != "" {
		return b.exchange
	}
	return "market"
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

func intervalDuration(interval string) time.Duration {
	switch strings.ToLower(strings.TrimSpace(interval)) {
	case "1s":
		return time.Second
	case "5s":
		return 5 * time.Second
	case "1m":
		return time.Minute
	case "5m":
		return 5 * time.Minute
	case "15m":
		return 15 * time.Minute
	case "1h":
		return time.Hour
	default:
		return time.Minute
	}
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
		if err := p.upsertLiveSnapshot(ctx, b); err != nil {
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
	switch strings.ToUpper(strings.TrimSpace(b.exchange)) {
	case "NSE", "XNSE", "BSE", "XBOM":
		if nseLoc, err := time.LoadLocation("Asia/Kolkata"); err == nil {
			loc = nseLoc
		}
		closeHour = 15
		closeMinute = 30
	default:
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
