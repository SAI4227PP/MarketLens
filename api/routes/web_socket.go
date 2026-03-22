package routes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"math"
	"marketlens/data/connectors"
	"marketlens/data/streaming"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"nhooyr.io/websocket"
)

const (
	defaultMarketStreamProvider = "alpaca"
	defaultMarketStreamMode     = "ticks"
	defaultMarketInterval       = "1m"
	defaultMarketSnapshotLimit  = 200
	maxWSActiveConnections      = 20000
	wsWriteTimeout              = 2 * time.Second
	wsPingInterval              = 30 * time.Second
	wsPingTimeout               = 5 * time.Second
	wsBatchInterval             = 100 * time.Millisecond
	wsBatchMax                  = 64
	wsPendingHardLimit          = 1000
	wsHeatmapSubBuffer          = 4096
	heatmapDeltaCoalesceWindow  = 50 * time.Millisecond
	wsWriteTimeoutDropThreshold = 3
)

var (
	marketWSRedisMu     sync.Mutex
	marketWSRedisByConn = map[string]*streaming.RedisStream{}
	wsActiveConnections int64
	wsConnections       int64
	wsDisconnects       int64
	wsErrors            int64
	ticksUpdatesSent    int64
	candlesUpdatesSent  int64
	calendarUpdatesSent int64
	heatmapUpdatesSent  int64
	wsSlowClientDrops   int64
	wsWriteStateMu      sync.Mutex
	wsWriteTimeouts     = map[*websocket.Conn]int{}
	wsJSONBufferPool    = sync.Pool{
		New: func() any {
			return &bytes.Buffer{}
		},
	}
)

var errWSSlowClient = errors.New("slow websocket client")
var errWSWriteTimeoutDropped = errors.New("websocket write timeout: message dropped")

type WSMessage struct {
	Type     string `json:"type"`
	Stream   string `json:"stream"`
	Provider string `json:"provider"`
	Data     any    `json:"data"`
}

type WSBatchMessage struct {
	Type     string      `json:"type"`
	Stream   string      `json:"stream"`
	Provider string      `json:"provider"`
	Count    int         `json:"count"`
	Data     []WSMessage `json:"data"`
}

type heatmapSubscription struct {
	Scope  string
	Index  string
	Sector string
	Topic  string
}

func MarketStreamWebSocketHandler(w http.ResponseWriter, r *http.Request) {
	if !tryAcquireWSConnectionSlot() {
		http.Error(w, "Too many connections", http.StatusServiceUnavailable)
		return
	}
	releasedSlot := false
	defer func() {
		if !releasedSlot {
			releaseWSConnectionSlot()
		}
	}()

	provider := parseMarketProvider(r.URL.Query().Get("provider"))
	streamMode := parseMarketStreamMode(r.URL.Query().Get("stream"))
	interval := parseMarketInterval(r.URL.Query().Get("interval"))
	includeFinal := parseBool(r.URL.Query().Get("include_final"))
	includeSnapshot := true
	if raw := strings.TrimSpace(r.URL.Query().Get("snapshot")); raw != "" {
		includeSnapshot = parseBool(raw)
	}
	calendarChannel, calendarChannelLabel := parseCalendarStreamChannelValues(r.URL.Query()["calendar_channel"])
	snapshotLimit := parseSnapshotLimit(r.URL.Query().Get("snapshot_limit"))
	heatmapIndex := strings.TrimSpace(r.URL.Query().Get("index"))
	heatmapTopic := strings.TrimSpace(r.URL.Query().Get("topic"))
	heatmapSub := parseHeatmapSubscription(heatmapTopic, heatmapIndex)

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// Allow cross-origin websocket clients (web apps, mobile webviews, API tools).
		// This avoids browser-origin handshake failures for externally hosted frontends.
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	releasedSlot = true
	atomic.AddInt64(&wsConnections, 1)
	defer func() {
		releaseWSConnectionSlot()
		atomic.AddInt64(&wsDisconnects, 1)
		clearWSWriteState(conn)
		_ = conn.Close(websocket.StatusNormalClosure, "closed")
	}()

	ctx := r.Context()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	startMarketWSReadPump(ctx, cancel, conn)
	startMarketWSHeartbeat(ctx, conn)
	redisStream := getMarketWSRedisStream(provider)
	source := providerToSource(provider)

	switch streamMode {
	case "candles":
		streamCandles(ctx, conn, redisStream, provider, source, interval, includeFinal, includeSnapshot, snapshotLimit)
	case "calendar":
		streamCalendar(ctx, conn, redisStream, provider, source, calendarChannel, calendarChannelLabel, includeSnapshot, snapshotLimit)
	case "heatmap":
		streamHeatmap(ctx, conn, redisStream, provider, heatmapSub, includeSnapshot)
	default:
		streamTicks(ctx, conn, redisStream, provider, source, includeSnapshot, snapshotLimit)
	}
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
		atomic.AddInt64(&wsErrors, 1)
		log.Printf("market stream ws subscribe failed provider=%s stream=ticks: %v", provider, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialSnapshot(ctx, conn, redisStream, provider, source, "ticks", "", false, snapshotLimit, "", "all"); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=ticks: %v", provider, err)
			return
		}
	}
	batchTicker := time.NewTicker(wsBatchInterval)
	defer batchTicker.Stop()
	pending := make([]WSMessage, 0, wsBatchMax)

	for {
		select {
		case <-ctx.Done():
			_ = flushWSBatch(ctx, conn, provider, "ticks", &pending)
			return
		case <-batchTicker.C:
			if err := flushWSBatch(ctx, conn, provider, "ticks", &pending); err != nil {
				return
			}
		case evt, ok := <-updates:
			if !ok {
				_ = flushWSBatch(ctx, conn, provider, "ticks", &pending)
				return
			}
			// Latest-wins under bursty upstream rates.
			for {
				select {
				case newer, ok := <-updates:
					if !ok {
						_ = flushWSBatch(ctx, conn, provider, "ticks", &pending)
						return
					}
					evt = newer
				default:
					goto appendTick
				}
			}
		appendTick:
			if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
				continue
			}
			if err := appendWSMessageWithLimit(&pending, tickUpdatePayload(provider, evt), "ticks"); err != nil {
				return
			}
			if len(pending) < wsBatchMax {
				continue
			}
			if err := flushWSBatch(ctx, conn, provider, "ticks", &pending); err != nil {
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
		atomic.AddInt64(&wsErrors, 1)
		log.Printf("market stream ws subscribe failed provider=%s stream=candles interval=%s: %v", provider, interval, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialSnapshot(ctx, conn, redisStream, provider, source, "candles", interval, includeFinal, snapshotLimit, "", "all"); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=candles interval=%s: %v", provider, interval, err)
			return
		}
	}
	batchTicker := time.NewTicker(wsBatchInterval)
	defer batchTicker.Stop()
	pending := make([]WSMessage, 0, wsBatchMax)

	for {
		select {
		case <-ctx.Done():
			_ = flushWSBatch(ctx, conn, provider, "candles", &pending)
			return
		case <-batchTicker.C:
			if err := flushWSBatch(ctx, conn, provider, "candles", &pending); err != nil {
				return
			}
		case row, ok := <-updates:
			if !ok {
				_ = flushWSBatch(ctx, conn, provider, "candles", &pending)
				return
			}
			// Latest-wins under bursty upstream rates.
			for {
				select {
				case newer, ok := <-updates:
					if !ok {
						_ = flushWSBatch(ctx, conn, provider, "candles", &pending)
						return
					}
					row = newer
				default:
					goto appendCandle
				}
			}
		appendCandle:
			if err := appendWSMessageWithLimit(&pending, candleUpdatePayload(provider, row), "candles"); err != nil {
				return
			}
			if len(pending) < wsBatchMax {
				continue
			}
			if err := flushWSBatch(ctx, conn, provider, "candles", &pending); err != nil {
				return
			}
		}
	}
}

func streamCalendar(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	source string,
	calendarChannel string,
	calendarChannelLabel string,
	includeSnapshot bool,
	snapshotLimit int,
) {
	updates, cancel, err := redisStream.SubscribeCalendarEvents(ctx, 8192, source, calendarChannel)
	if err != nil {
		atomic.AddInt64(&wsErrors, 1)
		log.Printf("market stream ws subscribe failed provider=%s stream=calendar channel=%s: %v", provider, calendarChannel, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialSnapshot(ctx, conn, redisStream, provider, source, "calendar", "", false, snapshotLimit, "", calendarChannelLabel); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=calendar channel=%s: %v", provider, calendarChannel, err)
			return
		}
	}
	batchTicker := time.NewTicker(wsBatchInterval)
	defer batchTicker.Stop()
	pending := make([]WSMessage, 0, wsBatchMax)

	for {
		select {
		case <-ctx.Done():
			_ = flushWSBatch(ctx, conn, provider, "calendar", &pending)
			return
		case <-batchTicker.C:
			if err := flushWSBatch(ctx, conn, provider, "calendar", &pending); err != nil {
				return
			}
		case row, ok := <-updates:
			if !ok {
				_ = flushWSBatch(ctx, conn, provider, "calendar", &pending)
				return
			}
			for {
				select {
				case newer, ok := <-updates:
					if !ok {
						_ = flushWSBatch(ctx, conn, provider, "calendar", &pending)
						return
					}
					row = newer
				default:
					goto appendCalendar
				}
			}
		appendCalendar:
			if err := appendWSMessageWithLimit(&pending, calendarUpdatePayload(provider, row), "calendar"); err != nil {
				return
			}
			if len(pending) < wsBatchMax {
				continue
			}
			if err := flushWSBatch(ctx, conn, provider, "calendar", &pending); err != nil {
				return
			}
		}
	}
}

func streamHeatmap(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	sub heatmapSubscription,
	includeSnapshot bool,
) {
	scope := strings.ToLower(strings.TrimSpace(sub.Scope))
	isIndexScope := scope == "index"
	subscribeKey := "GLOBAL"
	switch scope {
	case "index":
		subscribeKey = sub.Index
	case "sector":
		subscribeKey = "SECTOR:" + sub.Sector
	}
	updates, cancel, err := redisStream.SubscribeHeatmap(ctx, subscribeKey, wsHeatmapSubBuffer)
	if err != nil {
		atomic.AddInt64(&wsErrors, 1)
		log.Printf("market stream ws subscribe failed provider=%s stream=heatmap scope=%s topic=%s: %v", provider, sub.Scope, sub.Topic, err)
		return
	}
	defer cancel()

	if includeSnapshot {
		if err := writeInitialHeatmapSnapshot(ctx, conn, redisStream, provider, sub); err != nil {
			log.Printf("market stream ws snapshot write failed provider=%s stream=heatmap scope=%s topic=%s: %v", provider, sub.Scope, sub.Topic, err)
			return
		}
	}
	batchTicker := time.NewTicker(heatmapDeltaCoalesceWindow)
	defer batchTicker.Stop()
	pending := make([]WSMessage, 0, wsBatchMax)
	lastSeqByKey := make(map[string]int64, 8)
	flushPending := func() error {
		return flushWSBatch(ctx, conn, provider, "heatmap", &pending)
	}
	appendHeatmapMessage := func(msg map[string]any) error {
		if isIndexScope {
			if deltaMsg, ok := heatmapDeltaPayloadFromRedis(provider, msg); ok {
				if isStaleHeatmapDelta(deltaMsg, lastSeqByKey) {
					return nil
				}
				if err := appendWSMessageWithLimit(&pending, deltaMsg, "heatmap"); err != nil {
					return err
				}
				if len(pending) >= wsBatchMax {
					if err := flushPending(); err != nil {
						return err
					}
				}
				return nil
			}
			// Backward compatibility: forward non-delta payloads directly.
			// Avoid extra Redis roundtrip on every non-delta message.
			if err := appendWSMessageWithLimit(&pending, heatmapUpdatePayload(provider, msg), "heatmap"); err != nil {
				return err
			}
			if len(pending) >= wsBatchMax {
				if err := flushPending(); err != nil {
					return err
				}
			}
			return nil
		}
		if deltaMsg, ok := heatmapDeltaPayloadFromRedis(provider, msg); ok {
			if isStaleHeatmapDelta(deltaMsg, lastSeqByKey) {
				return nil
			}
			if err := appendWSMessageWithLimit(&pending, deltaMsg, "heatmap"); err != nil {
				return err
			}
		} else {
			if err := appendWSMessageWithLimit(&pending, heatmapUpdatePayload(provider, msg), "heatmap"); err != nil {
				return err
			}
		}
		if len(pending) >= wsBatchMax {
			if err := flushPending(); err != nil {
				return err
			}
		}
		return nil
	}

	if replayRows, replayErr := redisStream.RecentHeatmapReplay(ctx, subscribeKey, 64); replayErr == nil {
		for _, row := range replayRows {
			if err := appendHeatmapMessage(row); err != nil {
				return
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			_ = flushPending()
			return
		case <-batchTicker.C:
			if err := flushPending(); err != nil {
				return
			}
		case msg, ok := <-updates:
			if !ok {
				_ = flushPending()
				return
			}
			if err := appendHeatmapMessage(msg); err != nil {
				return
			}
		}
	}
}

func MarketStreamMetricsHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stream":  "market_ws",
		"metrics": MarketWSMetrics(),
	})
}

func tickUpdatePayload(provider string, evt connectors.MarketEvent) WSMessage {
	eventType := marketEventMessageType(evt.EventType)
	return WSMessage{
		Type:     eventType,
		Stream:   "ticks",
		Provider: provider,
		Data:     marketEventToPayload(evt),
	}
}

func candleUpdatePayload(provider string, row map[string]any) WSMessage {
	return WSMessage{
		Type:     "candle_update",
		Stream:   "candles",
		Provider: provider,
		Data:     row,
	}
}

func heatmapUpdatePayload(provider string, row map[string]any) WSMessage {
	return WSMessage{
		Type:     "heatmap_update",
		Stream:   "heatmap",
		Provider: provider,
		Data:     row,
	}
}

func calendarUpdatePayload(provider string, row map[string]any) WSMessage {
	op := strings.ToLower(strings.TrimSpace(asString(row["op"])))
	typeName := "calendar_update"
	if op == "insert" || op == "update" || op == "delete" {
		typeName = "calendar_" + op
	}
	return WSMessage{
		Type:     typeName,
		Stream:   "calendar",
		Provider: provider,
		Data:     normalizeCalendarWSRow(row),
	}
}

func normalizeCalendarWSRow(row map[string]any) map[string]any {
	if row == nil {
		return nil
	}
	out := make(map[string]any, len(row)+4)
	for k, v := range row {
		out[k] = v
	}

	announcement := strings.TrimSpace(asString(firstNonEmptyAnyMap(out,
		"attachment_text",
		"attchmntText",
		"announcementText",
		"announcement_text",
	)))
	if announcement != "" {
		out["attchmntText"] = announcement
	}
	delete(out, "announcementText")
	delete(out, "attachment_text")
	delete(out, "announcement_text")

	attachment := strings.TrimSpace(asString(firstNonEmptyAnyMap(out,
		"attchmntFile",
		"attachmentUrl",
		"attachmentUri",
		"attachment_uri",
		"attachment_url",
	)))
	if attachment != "" {
		out["attchmntFile"] = attachment
	}
	delete(out, "attachmentUrl")
	delete(out, "attachmentUri")
	delete(out, "attachment_uri")
	delete(out, "attachment_url")

	return out
}

func firstNonEmptyAnyMap(m map[string]any, keys ...string) any {
	for _, k := range keys {
		v, ok := m[k]
		if !ok {
			continue
		}
		s := strings.TrimSpace(asString(v))
		if s == "" || s == "-" || strings.EqualFold(s, "null") || strings.EqualFold(s, "n/a") {
			continue
		}
		return v
	}
	return nil
}

func parseHeatmapSubscription(topicRaw, indexRaw string) heatmapSubscription {
	index := strings.TrimSpace(indexRaw)
	topic := strings.TrimSpace(topicRaw)
	if topic == "" {
		if index != "" {
			return heatmapSubscription{Scope: "index", Index: index, Topic: "/index/" + index}
		}
		return heatmapSubscription{Scope: "global", Topic: "/global"}
	}

	normalized := strings.Trim(topic, "/")
	parts := strings.Split(normalized, "/")
	if len(parts) >= 2 {
		kind := strings.ToLower(strings.TrimSpace(parts[0]))
		value := strings.TrimSpace(parts[1])
		switch kind {
		case "index":
			if value != "" {
				return heatmapSubscription{Scope: "index", Index: value, Topic: "/index/" + value}
			}
		case "sector":
			if value != "" {
				return heatmapSubscription{Scope: "sector", Sector: value, Topic: "/sector/" + value}
			}
		}
	}
	if strings.EqualFold(normalized, "global") {
		return heatmapSubscription{Scope: "global", Topic: "/global"}
	}
	if index != "" {
		return heatmapSubscription{Scope: "index", Index: index, Topic: "/index/" + index}
	}
	return heatmapSubscription{Scope: "global", Topic: "/global"}
}

func writeInitialHeatmapSnapshot(
	ctx context.Context,
	conn *websocket.Conn,
	redisStream *streaming.RedisStream,
	provider string,
	sub heatmapSubscription,
) error {
	var (
		bundle map[string]any
		err    error
	)
	if strings.EqualFold(sub.Scope, "index") {
		bundle, err = redisStream.LatestHeatmapViews(ctx, sub.Index)
	} else {
		bundle, err = redisStream.LatestAllHeatmapSectors(ctx)
		if err == nil && strings.EqualFold(sub.Scope, "sector") {
			bundle = filterHeatmapBundleBySector(bundle, sub.Sector)
		}
	}
	if err != nil {
		return err
	}
	return writeJSONWithTimeout(ctx, conn, map[string]any{
		"type":     "snapshot",
		"stream":   "heatmap",
		"provider": provider,
		"data":     bundle,
	})
}

func filterHeatmapBundleBySector(bundle map[string]any, sector string) map[string]any {
	if len(bundle) == 0 {
		return bundle
	}
	target := strings.TrimSpace(sector)
	if target == "" {
		return bundle
	}

	out := make(map[string]any, len(bundle)+2)
	for k, v := range bundle {
		out[k] = v
	}
	rows, ok := asSectorSlice(bundle["sectors"])
	if !ok {
		return out
	}
	filtered := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		name := strings.TrimSpace(asString(row["sector"]))
		if strings.EqualFold(name, target) {
			filtered = append(filtered, row)
		}
	}
	out["sectors"] = filtered
	out["sector_names"] = []string{target}
	out["topic"] = "/sector/" + target
	return out
}

func asSectorSlice(v any) ([]map[string]any, bool) {
	switch t := v.(type) {
	case []map[string]any:
		return t, true
	case []any:
		out := make([]map[string]any, 0, len(t))
		for _, raw := range t {
			row, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			out = append(out, row)
		}
		return out, true
	default:
		return nil, false
	}
}

func heatmapDeltaPayloadFromRedis(provider string, msg map[string]any) (WSMessage, bool) {
	raw, ok := msg["delta_batch"]
	if !ok {
		return WSMessage{}, false
	}

	deltaType := "delta_batch"
	deltaIndex := strings.TrimSpace(asString(msg["index_name"]))
	deltaSeq := int64(0)
	deltaTimestamp := int64(0)
	deltaRows := []map[string]any{}

	// Preferred shape: {"type":"delta_batch","index":"NIFTY 50","seq":123,"data":[...]}
	if wrapper, ok := raw.(map[string]any); ok {
		if t := strings.TrimSpace(asString(wrapper["type"])); t != "" {
			deltaType = t
		}
		if idx := strings.TrimSpace(asString(wrapper["index"])); idx != "" {
			deltaIndex = idx
		}
		deltaSeq = int64(asFloat64(wrapper["seq"]))
		deltaTimestamp = int64(asFloat64(wrapper["timestamp"]))
		rows, rowsOK := asMapSlice(wrapper["data"])
		if !rowsOK || len(rows) == 0 {
			return WSMessage{}, false
		}
		deltaRows = rows
	} else {
		// Backward compatibility: delta_batch as bare []map payload.
		rows, rowsOK := asMapSlice(raw)
		if !rowsOK || len(rows) == 0 {
			return WSMessage{}, false
		}
		deltaRows = rows
	}

	out := map[string]any{
		"index_key":  strings.TrimSpace(asString(msg["index_key"])),
		"index_name": deltaIndex,
		"version":    int64(asFloat64(msg["version"])),
		"updated_at": int64(asFloat64(msg["updated_at"])),
		"type":       deltaType,
		"index":      deltaIndex,
		"seq":        deltaSeq,
		"timestamp":  deltaTimestamp,
		"data":       deltaRows,
	}
	out["impact_max"] = annotateHeatmapDeltaImpact(deltaRows)
	if scope := strings.TrimSpace(asString(msg["scope"])); scope != "" {
		out["scope"] = scope
	}
	if sector := strings.TrimSpace(asString(msg["sector"])); sector != "" {
		out["sector"] = sector
	}
	if changed := strings.TrimSpace(asString(msg["changed_index"])); changed != "" {
		out["changed_index"] = changed
	}
	if ttl := int64(asFloat64(msg["ttl_sec"])); ttl > 0 {
		out["ttl_sec"] = ttl
	}
	return WSMessage{
		Type:     "heatmap_delta_batch",
		Stream:   "heatmap",
		Provider: provider,
		Data:     out,
	}, true
}

func isStaleHeatmapDelta(msg WSMessage, lastSeqByKey map[string]int64) bool {
	data, ok := msg.Data.(map[string]any)
	if !ok {
		return false
	}
	seq := int64(asFloat64(data["seq"]))
	if seq <= 0 {
		return false
	}
	key := heatmapDeltaSeqKey(data)
	if key == "" {
		return false
	}
	if prev := lastSeqByKey[key]; prev > 0 && seq <= prev {
		return true
	}
	lastSeqByKey[key] = seq
	return false
}

func heatmapDeltaSeqKey(data map[string]any) string {
	deltaType := strings.ToLower(strings.TrimSpace(asString(data["type"])))
	if deltaType == "" {
		deltaType = "delta_batch"
	}
	scope := strings.ToLower(strings.TrimSpace(asString(data["scope"])))
	if scope == "sector" {
		sector := strings.ToUpper(strings.TrimSpace(asString(data["sector"])))
		return deltaType + "|SECTOR|" + sector
	}
	index := strings.ToUpper(strings.TrimSpace(asString(data["index"])))
	if index == "" {
		index = strings.ToUpper(strings.TrimSpace(asString(data["index_name"])))
	}
	if index == "" {
		index = strings.ToUpper(strings.TrimSpace(asString(data["index_key"])))
	}
	return deltaType + "|" + index
}

func asMapSlice(v any) ([]map[string]any, bool) {
	switch rows := v.(type) {
	case []map[string]any:
		return rows, true
	case []any:
		out := make([]map[string]any, 0, len(rows))
		for _, raw := range rows {
			row, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			out = append(out, row)
		}
		return out, true
	default:
		return nil, false
	}
}

func appendWSMessageWithLimit(pending *[]WSMessage, msg WSMessage, stream string) error {
	if pending == nil {
		return nil
	}
	if len(*pending) >= wsPendingHardLimit {
		// Keep higher-impact heatmap deltas under pressure; for other streams treat as slow client.
		if strings.EqualFold(stream, "heatmap") {
			minIdx := -1
			minImpact := math.MaxFloat64
			for i := range *pending {
				impact := wsMessageImpact((*pending)[i])
				if impact < minImpact {
					minImpact = impact
					minIdx = i
				}
			}
			incoming := wsMessageImpact(msg)
			if minIdx >= 0 && incoming > minImpact {
				(*pending)[minIdx] = msg
			}
			return nil
		}
		atomic.AddInt64(&wsSlowClientDrops, 1)
		return errWSSlowClient
	}
	*pending = append(*pending, msg)
	return nil
}

func wsMessageImpact(msg WSMessage) float64 {
	if !strings.EqualFold(msg.Stream, "heatmap") {
		return 0
	}
	data, ok := msg.Data.(map[string]any)
	if !ok || len(data) == 0 {
		return 0
	}
	if v, ok := data["impact_max"]; ok {
		return asFloat64(v)
	}
	rows, ok := asMapSlice(data["data"])
	if !ok || len(rows) == 0 {
		return 0
	}
	maxImpact := 0.0
	for _, row := range rows {
		impact := heatmapDeltaRowImpact(row)
		if impact > maxImpact {
			maxImpact = impact
		}
	}
	return maxImpact
}

func heatmapDeltaRowImpact(row map[string]any) float64 {
	if v, ok := row["impact"]; ok {
		return asFloat64(v)
	}
	if asBoolAny(row["deleted"]) {
		return 999
	}
	return math.Abs(asFloat64(row["p_change"]))
}

func annotateHeatmapDeltaImpact(rows []map[string]any) float64 {
	maxImpact := 0.0
	for _, row := range rows {
		if row == nil {
			continue
		}
		impact := 0.0
		if asBoolAny(row["deleted"]) {
			impact = 999
		} else {
			impact = math.Abs(asFloat64(row["p_change"]))
		}
		row["impact"] = impact
		if impact > maxImpact {
			maxImpact = impact
		}
	}
	return maxImpact
}

func flushWSBatch(ctx context.Context, conn *websocket.Conn, provider, stream string, pending *[]WSMessage) error {
	if pending == nil || len(*pending) == 0 {
		return nil
	}
	batch := append([]WSMessage(nil), (*pending)...)
	*pending = (*pending)[:0]
	if len(batch) == 1 {
		if err := writeJSONWithTimeout(ctx, conn, batch[0]); err != nil {
			if errors.Is(err, errWSWriteTimeoutDropped) {
				if strings.EqualFold(stream, "heatmap") {
					atomic.AddInt64(&wsSlowClientDrops, 1)
					return errWSSlowClient
				}
				// For non-heatmap streams we allow best-effort drops.
				return nil
			}
			return err
		}
		trackWSUpdatesSent(stream, batch)
		return nil
	}
	payload := WSBatchMessage{
		Type:     "batch",
		Stream:   stream,
		Provider: provider,
		Count:    len(batch),
		Data:     batch,
	}
	if err := writeJSONWithTimeout(ctx, conn, payload); err != nil {
		if errors.Is(err, errWSWriteTimeoutDropped) {
			if strings.EqualFold(stream, "heatmap") {
				atomic.AddInt64(&wsSlowClientDrops, 1)
				return errWSSlowClient
			}
			// For non-heatmap streams we allow best-effort drops.
			return nil
		}
		return err
	}
	trackWSUpdatesSent(stream, batch)
	return nil
}

func trackWSUpdatesSent(stream string, batch []WSMessage) {
	if len(batch) == 0 {
		return
	}
	switch strings.ToLower(strings.TrimSpace(stream)) {
	case "ticks":
		atomic.AddInt64(&ticksUpdatesSent, int64(len(batch)))
	case "candles":
		atomic.AddInt64(&candlesUpdatesSent, int64(len(batch)))
	case "calendar":
		atomic.AddInt64(&calendarUpdatesSent, int64(len(batch)))
	case "heatmap":
		var sent int64
		for i := range batch {
			if isHeatmapWSMessageType(batch[i].Type) {
				sent++
			}
		}
		if sent > 0 {
			atomic.AddInt64(&heatmapUpdatesSent, sent)
		}
	}
}

func isHeatmapWSMessageType(t string) bool {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "heatmap_update", "heatmap_delta", "heatmap_delta_batch":
		return true
	default:
		return false
	}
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
	heatmapIndex string,
	calendarChannel string,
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
		return writeJSONWithTimeout(ctx, conn, map[string]any{
			"type":     "snapshot",
			"stream":   "candles",
			"provider": provider,
			"data":     rows,
		})
	case "heatmap":
		var (
			bundle map[string]any
			err    error
		)
		if strings.TrimSpace(heatmapIndex) == "" {
			bundle, err = redisStream.LatestAllHeatmapSectors(ctx)
		} else {
			bundle, err = redisStream.LatestHeatmapViews(ctx, heatmapIndex)
		}
		if err != nil {
			return err
		}
		return writeJSONWithTimeout(ctx, conn, map[string]any{
			"type":     "snapshot",
			"stream":   "heatmap",
			"provider": provider,
			"data":     bundle,
		})
	case "calendar":
		rows, err := redisStream.LatestCalendarSnapshot(ctx, source, calendarChannel, snapshotLimit)
		if err != nil {
			return err
		}
		normalizedRows := make([]map[string]any, 0, len(rows))
		for _, row := range rows {
			normalizedRows = append(normalizedRows, normalizeCalendarWSRow(row))
		}
		return writeJSONWithTimeout(ctx, conn, map[string]any{
			"type":             "snapshot",
			"stream":           "calendar",
			"provider":         provider,
			"calendar_channel": calendarChannel,
			"data":             normalizedRows,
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
		return writeJSONWithTimeout(ctx, conn, map[string]any{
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

func writeJSONWithTimeout(parent context.Context, conn *websocket.Conn, payload any) error {
	writeCtx, cancel := context.WithTimeout(parent, wsWriteTimeout)
	defer cancel()
	body, err := encodeJSONPayload(payload)
	if err != nil {
		atomic.AddInt64(&wsErrors, 1)
		return err
	}
	if err := conn.Write(writeCtx, websocket.MessageText, body); err != nil {
		atomic.AddInt64(&wsErrors, 1)
		if errors.Is(err, context.DeadlineExceeded) {
			if markWSWriteTimeout(conn) >= wsWriteTimeoutDropThreshold {
				atomic.AddInt64(&wsSlowClientDrops, 1)
				return errWSSlowClient
			}
			// Signal caller that this specific message was dropped due to write timeout.
			return errWSWriteTimeoutDropped
		}
		return err
	}
	resetWSWriteTimeout(conn)
	return nil
}

func encodeJSONPayload(payload any) ([]byte, error) {
	buf := wsJSONBufferPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer wsJSONBufferPool.Put(buf)
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out, nil
}

func startMarketWSHeartbeat(ctx context.Context, conn *websocket.Conn) {
	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				pingCtx, cancel := context.WithTimeout(ctx, wsPingTimeout)
				_ = conn.Ping(pingCtx)
				cancel()
			}
		}
	}()
}

func startMarketWSReadPump(ctx context.Context, cancel context.CancelFunc, conn *websocket.Conn) {
	go func() {
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			if _, _, err := conn.Read(ctx); err != nil {
				return
			}
		}
	}()
}

func getMarketWSRedisStream(provider string) *streaming.RedisStream {
	marketWSRedisMu.Lock()
	defer marketWSRedisMu.Unlock()

	cacheKey := strings.ToLower(strings.TrimSpace(provider))
	if cacheKey == "" {
		cacheKey = defaultMarketStreamProvider
	}
	if stream := marketWSRedisByConn[cacheKey]; stream != nil {
		return stream
	}
	redisAddr := resolveMarketRedisAddr(provider)
	redisKey := resolveMarketRedisKey(provider)
	stream := streaming.NewRedisStream(redisAddr, redisKey)
	marketWSRedisByConn[cacheKey] = stream
	return stream
}

func MarketWSMetrics() map[string]int64 {
	return map[string]int64{
		"ws_active_connections":      atomic.LoadInt64(&wsActiveConnections),
		"ws_connections_total":       atomic.LoadInt64(&wsConnections),
		"ws_disconnects_total":       atomic.LoadInt64(&wsDisconnects),
		"ws_errors_total":            atomic.LoadInt64(&wsErrors),
		"ticks_updates_sent_total":   atomic.LoadInt64(&ticksUpdatesSent),
		"candles_updates_sent_total": atomic.LoadInt64(&candlesUpdatesSent),
		"calendar_updates_sent_total": atomic.LoadInt64(&calendarUpdatesSent),
		"heatmap_updates_sent_total": atomic.LoadInt64(&heatmapUpdatesSent),
		"ws_slow_client_drops_total": atomic.LoadInt64(&wsSlowClientDrops),
	}
}

func tryAcquireWSConnectionSlot() bool {
	for {
		current := atomic.LoadInt64(&wsActiveConnections)
		if current >= maxWSActiveConnections {
			return false
		}
		if atomic.CompareAndSwapInt64(&wsActiveConnections, current, current+1) {
			return true
		}
	}
}

func releaseWSConnectionSlot() {
	atomic.AddInt64(&wsActiveConnections, -1)
}

func markWSWriteTimeout(conn *websocket.Conn) int {
	wsWriteStateMu.Lock()
	defer wsWriteStateMu.Unlock()
	wsWriteTimeouts[conn] = wsWriteTimeouts[conn] + 1
	return wsWriteTimeouts[conn]
}

func resetWSWriteTimeout(conn *websocket.Conn) {
	wsWriteStateMu.Lock()
	defer wsWriteStateMu.Unlock()
	if _, ok := wsWriteTimeouts[conn]; ok {
		wsWriteTimeouts[conn] = 0
	}
}

func clearWSWriteState(conn *websocket.Conn) {
	wsWriteStateMu.Lock()
	defer wsWriteStateMu.Unlock()
	delete(wsWriteTimeouts, conn)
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
	case "candles", "candle", "condle":
		return "candles"
	case "calendar", "events":
		return "calendar"
	case "heatmap":
		return "heatmap"
	case "ticks", "tick", "ticker":
		return "ticks"
	default:
		return defaultMarketStreamMode
	}
}

func parseCalendarStreamChannelValues(rawValues []string) (string, string) {
	if len(rawValues) == 0 {
		return "calendar_announcements,calendar_actions", "calendar_announcements,calendar_actions"
	}
	selected := map[string]struct{}{}
	for _, raw := range rawValues {
		for _, token := range strings.Split(raw, ",") {
			normalized := normalizeCalendarStreamChannelToken(token)
			if normalized == "" {
				continue
			}
			if normalized == "all" {
				return "calendar_announcements,calendar_actions", "calendar_announcements,calendar_actions"
			}
			selected[normalized] = struct{}{}
		}
	}
	if len(selected) == 0 {
		return "calendar_announcements,calendar_actions", "calendar_announcements,calendar_actions"
	}
	ordered := make([]string, 0, 2)
	if _, ok := selected["calendar_announcements"]; ok {
		ordered = append(ordered, "calendar_announcements")
	}
	if _, ok := selected["calendar_actions"]; ok {
		ordered = append(ordered, "calendar_actions")
	}
	if _, ok := selected["calendar_events"]; ok {
		ordered = append(ordered, "calendar_events")
	}
	if len(ordered) == 0 {
		return "calendar_announcements,calendar_actions", "calendar_announcements,calendar_actions"
	}
	joined := strings.Join(ordered, ",")
	return joined, joined
}

func normalizeCalendarStreamChannelToken(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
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

func asBoolAny(v any) bool {
	switch b := v.(type) {
	case bool:
		return b
	case string:
		switch strings.ToLower(strings.TrimSpace(b)) {
		case "1", "true", "yes":
			return true
		default:
			return false
		}
	case float64:
		return b != 0
	case float32:
		return b != 0
	case int:
		return b != 0
	case int64:
		return b != 0
	default:
		return false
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

