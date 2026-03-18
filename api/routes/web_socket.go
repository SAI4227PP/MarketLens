package routes

import (
	"context"
	"log"
	"marketlens/data/connectors"
	"marketlens/data/streaming"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"nhooyr.io/websocket"
	"nhooyr.io/websocket/wsjson"
)

const (
	defaultMarketStreamProvider = "alpaca"
	defaultMarketStreamMode     = "ticks"
	defaultMarketInterval       = "1m"
	defaultMarketSnapshotLimit  = 200
)

var (
	marketWSRedisMu     sync.Mutex
	marketWSRedisByConn = map[string]*streaming.RedisStream{}
)

func MarketStreamWSHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	if !isWebSocketUpgradeRequest(r) {
		writeError(w, http.StatusBadRequest, "websocket upgrade required")
		return
	}

	provider := parseMarketProvider(r.URL.Query().Get("provider"))
	streamMode := parseMarketStreamMode(r.URL.Query().Get("stream"))
	interval := parseMarketInterval(r.URL.Query().Get("interval"))
	includeFinal := parseBool(r.URL.Query().Get("include_final"))
	includeSnapshot := true
	if raw := strings.TrimSpace(r.URL.Query().Get("snapshot")); raw != "" {
		includeSnapshot = parseBool(raw)
	}
	snapshotLimit := parseSnapshotLimit(r.URL.Query().Get("snapshot_limit"))

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{})
	if err != nil {
		return
	}
	defer func() {
		_ = conn.Close(websocket.StatusNormalClosure, "closed")
	}()

	ctx := r.Context()
	redisStream := getMarketWSRedisStream(provider)
	source := providerToSource(provider)

	switch streamMode {
	case "candles":
		streamCandles(ctx, conn, redisStream, provider, source, interval, includeFinal, includeSnapshot, snapshotLimit)
	default:
		streamTicks(ctx, conn, redisStream, provider, source, includeSnapshot, snapshotLimit)
	}
}

func isWebSocketUpgradeRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key")) == "" {
		return false
	}
	if strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version")) == "" {
		return false
	}
	return true
}

func headerContainsToken(h http.Header, key string, want string) bool {
	for _, v := range h.Values(key) {
		for _, token := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(token), want) {
				return true
			}
		}
	}
	return false
}

func streamTicks(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	source string,
	includeSnapshot bool,
	snapshotLimit int,
) {
	updates, cancel, err := redisStream.SubscribeMarket(ctx, 8192)
	if err != nil {
		log.Printf("market stream ws subscribe failed provider=%s stream=ticks: %v", provider, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialSnapshot(ctx, conn, redisStream, provider, source, "ticks", "", false, snapshotLimit); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=ticks: %v", provider, err)
			return
		}
	}

	for {
		select {
		case evt, ok := <-updates:
			if !ok {
				return
			}
			if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
				continue
			}
			if err := writeTickUpdate(ctx, conn, provider, evt); err != nil {
				return
			}
		default:
			goto live
		}
	}

live:

	for {
		select {
		case <-ctx.Done():
			return
		case evt, ok := <-updates:
			if !ok {
				return
			}
			if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
				continue
			}
			if err := writeTickUpdate(ctx, conn, provider, evt); err != nil {
				return
			}
		}
	}
}

func streamCandles(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	source string,
	interval string,
	includeFinal bool,
	includeSnapshot bool,
	snapshotLimit int,
) {
	updates, cancel, err := redisStream.SubscribeCandles(ctx, 8192, interval, includeFinal, source)
	if err != nil {
		log.Printf("market stream ws subscribe failed provider=%s stream=candles interval=%s: %v", provider, interval, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialSnapshot(ctx, conn, redisStream, provider, source, "candles", interval, includeFinal, snapshotLimit); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=candles interval=%s: %v", provider, interval, err)
			return
		}
	}

	for {
		select {
		case row, ok := <-updates:
			if !ok {
				return
			}
			if err := writeCandleUpdate(ctx, conn, provider, row); err != nil {
				return
			}
		default:
			goto live
		}
	}

live:

	for {
		select {
		case <-ctx.Done():
			return
		case row, ok := <-updates:
			if !ok {
				return
			}
			if err := writeCandleUpdate(ctx, conn, provider, row); err != nil {
				return
			}
		}
	}
}

func writeTickUpdate(ctx context.Context, conn *websocket.Conn, provider string, evt connectors.MarketEvent) error {
	eventType := marketEventMessageType(evt.EventType)
	payload := map[string]any{
		"type":     eventType,
		"stream":   "ticks",
		"provider": provider,
		"data":     marketEventToPayload(evt),
	}
	return wsjson.Write(ctx, conn, payload)
}

func writeCandleUpdate(ctx context.Context, conn *websocket.Conn, provider string, row map[string]any) error {
	payload := map[string]any{
		"type":     "candle_update",
		"stream":   "candles",
		"provider": provider,
		"data":     row,
	}
	return wsjson.Write(ctx, conn, payload)
}

func writeInitialSnapshot(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	source string,
	streamMode string,
	interval string,
	includeFinal bool,
	snapshotLimit int,
) error {
	switch streamMode {
	case "candles":
		rows, err := redisStream.LatestCandleSnapshot(ctx, interval, false, snapshotLimit, source)
		if err != nil {
			return err
		}
		if includeFinal {
			finalRows, finalErr := redisStream.LatestCandleSnapshot(ctx, interval, true, snapshotLimit, source)
			if finalErr != nil {
				return finalErr
			}
			rows = append(rows, finalRows...)
			sort.Slice(rows, func(i, j int) bool {
				iu := int64(asFloat64(rows[i]["updated_at"]))
				ju := int64(asFloat64(rows[j]["updated_at"]))
				if iu == ju {
					is := strings.ToUpper(strings.TrimSpace(asString(rows[i]["symbol"])))
					js := strings.ToUpper(strings.TrimSpace(asString(rows[j]["symbol"])))
					return is < js
				}
				return iu > ju
			})
			if len(rows) > snapshotLimit {
				rows = rows[:snapshotLimit]
			}
		}
		return wsjson.Write(ctx, conn, map[string]any{
			"type":     "snapshot",
			"stream":   "candles",
			"provider": provider,
			"data":     rows,
		})
	default:
		rows, err := redisStream.LatestSnapshot(ctx, snapshotLimit, source)
		if err != nil {
			return err
		}
		trades := make([]map[string]any, 0, len(rows))
		quotes := make([]map[string]any, 0, len(rows))
		snapshots := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			row = sanitizeTickRow(row)
			evtType := strings.ToLower(strings.TrimSpace(asString(row["event_type"])))
			switch evtType {
			case "t", "trade":
				trades = append(trades, row)
			case "q", "quote":
				quotes = append(quotes, row)
			default:
				snapshots = append(snapshots, row)
			}
		}
		return wsjson.Write(ctx, conn, map[string]any{
			"type":     "snapshot",
			"stream":   "ticks",
			"provider": provider,
			"data": map[string]any{
				"trades":    trades,
				"quotes":    quotes,
				"snapshots": snapshots,
			},
		})
	}
}

func getMarketWSRedisStream(provider string) *streaming.RedisStream {
	redisAddr := resolveMarketRedisAddr(provider)
	redisKey := resolveMarketRedisKey(provider)
	cacheKey := redisAddr + "|" + redisKey

	marketWSRedisMu.Lock()
	defer marketWSRedisMu.Unlock()

	if stream := marketWSRedisByConn[cacheKey]; stream != nil {
		return stream
	}
	stream := streaming.NewRedisStream(redisAddr, redisKey)
	marketWSRedisByConn[cacheKey] = stream
	return stream
}

func parseMarketProvider(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "nse":
		return "nse"
	case "alpaca":
		return "alpaca"
	default:
		return defaultMarketStreamProvider
	}
}

func providerToSource(provider string) string {
	return strings.ToLower(strings.TrimSpace(provider))
}

func parseMarketStreamMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "candles":
		return "candles"
	case "ticks":
		return "ticks"
	default:
		return defaultMarketStreamMode
	}
}

func parseMarketInterval(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return defaultMarketInterval
	}
	return v
}

func parseSnapshotLimit(raw string) int {
	limit := intEnvOrDefault("MARKET_STREAM_SNAPSHOT_LIMIT_DEFAULT", defaultMarketSnapshotLimit)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return limit
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return limit
	}
	if parsed > 2000 {
		return 2000
	}
	return parsed
}

func resolveMarketRedisAddr(provider string) string {
	switch provider {
	case "nse":
		return envOrDefault("NSE_REDIS_ADDR", envOrDefault("REDIS_ADDR", "localhost:6379"))
	default:
		return envOrDefault("ALPACA_REDIS_ADDR", envOrDefault("REDIS_ADDR", "localhost:6379"))
	}
}

func resolveMarketRedisKey(provider string) string {
	switch provider {
	case "nse":
		return envOrDefault("NSE_TRADE_STREAM_KEY", envOrDefault("MARKET_STREAM_KEY", "market.price.latest"))
	default:
		return envOrDefault("ALPACA_TRADE_STREAM_KEY", envOrDefault("MARKET_STREAM_KEY", "market.price.latest"))
	}
}

func marketEventToPayload(evt connectors.MarketEvent) map[string]any {
	payload := map[string]any{
		"instrument_id": strings.TrimSpace(evt.InstrumentID),
		"symbol":        strings.ToUpper(strings.TrimSpace(evt.Symbol)),
		"exchange":      strings.ToUpper(strings.TrimSpace(evt.Exchange)),
		"source":        strings.ToLower(strings.TrimSpace(evt.Source)),
		"currency":      strings.ToUpper(strings.TrimSpace(evt.Currency)),
		"event_type":    strings.ToLower(strings.TrimSpace(evt.EventType)),
		"event_time":    evt.EventTime,
		"ingest_time":   evt.IngestTime,
		"sequence":      evt.Sequence,
		"quality":       strings.TrimSpace(evt.Quality),
	}
	if !isQuoteEventType(evt.EventType) {
		payload["price"] = evt.Price
		if !isSnapshotEventType(evt.EventType) {
			payload["size"] = evt.Size
		}
	}
	if evt.Bid > 0 && !isTradeEventType(evt.EventType) {
		payload["bid"] = evt.Bid
	}
	if evt.Ask > 0 && !isTradeEventType(evt.EventType) {
		payload["ask"] = evt.Ask
	}
	if evt.BidSize > 0 && !isTradeEventType(evt.EventType) {
		payload["bid_size"] = evt.BidSize
	}
	if evt.AskSize > 0 && !isTradeEventType(evt.EventType) {
		payload["ask_size"] = evt.AskSize
	}
	return payload
}

func marketEventMessageType(eventType string) string {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "t", "trade":
		return "trade_update"
	case "q", "quote":
		return "quote_update"
	case "snapshot":
		return "snapshot_update"
	default:
		return "update"
	}
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	default:
		return ""
	}
}

func asFloat64(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	default:
		return 0
	}
}

func sanitizeTickRow(row map[string]any) map[string]any {
	if row == nil {
		return row
	}
	if isQuoteEventType(asString(row["event_type"])) {
		delete(row, "price")
		delete(row, "size")
	}
	if isSnapshotEventType(asString(row["event_type"])) {
		delete(row, "size")
	}
	if isTradeEventType(asString(row["event_type"])) {
		delete(row, "bid")
		delete(row, "ask")
		delete(row, "bid_size")
		delete(row, "ask_size")
	}
	if asFloat64(row["bid"]) <= 0 {
		delete(row, "bid")
	}
	if asFloat64(row["ask"]) <= 0 {
		delete(row, "ask")
	}
	if asFloat64(row["bid_size"]) <= 0 {
		delete(row, "bid_size")
	}
	if asFloat64(row["ask_size"]) <= 0 {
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
