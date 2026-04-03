package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	searchengine "marketlens/data/engines/search"

	"nhooyr.io/websocket"
)

const (
	stockFundamentalsDefaultPageLimit = 100
	stockFundamentalsMaxPages         = 100
	stockFundamentalsDefaultTab       = "overview"
	stockFundamentalsRelatedLimit     = 12
	stockFundamentalsDefaultWSLevel   = "L1"
	stockFundamentalsDefaultSession   = "rs_worker_1"
	quoteSymbolsPerWS                 = 50
	chartStreamsPerWS                 = 25
	depthSymbolsPerWS                 = 10
	tradeSymbolsPerWS                 = 50
	referenceSymbolsPerWS             = 30
	referenceSnapshotMaxConcurrency   = 16
	referenceSnapshotQueueSize        = 512
	referenceSnapshotTimeout          = 5 * time.Second
	referenceSnapshotCacheTTL         = 60 * time.Second
)

// Universal market-data session map:
// qs = live quote stream
//      last price, change, bid/ask, volume, market status, logo/meta pointers
//
// cs = candles / chart stream
//      1m, 5m, 1h, 1D, backfill, replay
//
// ds = market depth stream
//      L2/L3 order book, bids, asks, incremental book updates
//
// ts = trades stream
//      tick trades, tape, prints, aggressor side
//
// ns = news/event stream
//      earnings, announcements, splits, dividends, macro alerts
//
// rs = reference stream
//      profile, fundamentals, identifiers, sector, industry, exchange products

var stockFundamentalsAllowedTabs = map[string]struct{}{
	"overview":   {},
	"financials": {},
	"news":       {},
	"documents":  {},
	"community":  {},
	"technicals": {},
	"forecasts":  {},
	"seasonals":  {},
	"options":    {},
	"bonds":      {},
	"etfs":       {},
}

var stockFundamentalsClientSockets sync.Map
var stockFundamentalsSessionSeq int64
var referenceSnapshotSem = make(chan struct{}, referenceSnapshotMaxConcurrency)
var referenceSnapshotCache = struct {
	mu   sync.RWMutex
	data map[string]sfSnapshotCacheEntry
}{
	data: map[string]sfSnapshotCacheEntry{},
}

type sfSnapshotCacheEntry struct {
	snapshot  map[string]any
	expiresAt time.Time
}

type stockFundamentalsClientMessage struct {
	Action         string `json:"action"`
	SubscriptionID string `json:"subscription_id"`
	Session        string `json:"session"`
	Type           string `json:"type"`
	Symbol         string `json:"symbol"`
	Symbols        []string `json:"symbols"`
	Streams        []string `json:"streams"`
	Fields         []string `json:"fields"`
	InstrumentID   string `json:"instrument_id"`
	Tab            string `json:"tab"`
	Page           string `json:"page"`
	Sessions       map[string]string `json:"sessions"`
	Level          string `json:"level"`
}

type stockFundamentalsSubscription struct {
	SubscriptionID string
	Session        string
	StreamType     string
	Symbol         string
	InstrumentID   string
	Tab            string
	Fields         []string
}

func StockFundamentalsWebSocketHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	rawSymbol := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("symbol")))
	rawInstrumentID := strings.TrimSpace(r.URL.Query().Get("instrument_id"))
	rawTab := sfNormalizeTab(r.URL.Query().Get("tab"))
	rawLevel := sfNormalizeWSLevel(r.URL.Query().Get("level"))
	rawSession := sfNormalizeSessionID(r.URL.Query().Get("session"), stockFundamentalsDefaultSession)
	rawStreamType := sfNormalizeSessionType(r.URL.Query().Get("type"), rawSession)
	clientID := strings.TrimSpace(r.URL.Query().Get("client_id"))
	if rawSymbol == "" && rawInstrumentID == "" && clientID == "" {
		writeError(w, http.StatusBadRequest, "symbol or instrument_id is required")
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	log.Printf("fundamentals ws open client_id=%q symbol=%q instrument_id=%q tab=%q", clientID, rawSymbol, rawInstrumentID, rawTab)
	releaseClientSocket := sfRegisterFundamentalsClientSocket(clientID, conn)
	defer releaseClientSocket()
	defer func() {
		log.Printf("fundamentals ws close client_id=%q", clientID)
		_ = conn.Close(websocket.StatusNormalClosure, "closed")
	}()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	startMarketWSHeartbeat(ctx, conn)

	writeMu := &sync.Mutex{}
	subsMu := &sync.RWMutex{}
	activeStateMu := &sync.RWMutex{}
	subscriptionsBySession := map[string]map[string]stockFundamentalsSubscription{}
	connectionID := sfBuildConnectionID(clientID)
	activeLevel := rawLevel
	activeSession := rawSession
	activeStreamType := rawStreamType
	seq := int64(0)

	sendPayload := func(payload map[string]any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		activeStateMu.RLock()
		level := activeLevel
		session := activeSession
		streamType := activeStreamType
		activeStateMu.RUnlock()
		envelope := sfAttachSessionEnvelope(payload, level, session, streamType, connectionID, &seq)
		return writeJSONWithTimeout(ctx, conn, envelope)
	}
	sendPayloadFor := func(payload map[string]any, session, streamType string) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		activeStateMu.RLock()
		level := activeLevel
		activeStateMu.RUnlock()
		envelope := sfAttachSessionEnvelope(payload, level, session, streamType, connectionID, &seq)
		return writeJSONWithTimeout(ctx, conn, envelope)
	}

	if err := sendPayload(sfBuildWSLevelMessage("connected", rawLevel, activeLevel, rawSession, rawStreamType)); err != nil {
		log.Printf("fundamentals ws session write failed client_id=%q err=%v", clientID, err)
		return
	}

	sendForSubscription := func(sub stockFundamentalsSubscription) error {
		if !sfSubscriptionStillActive(subscriptionsBySession, subsMu, sub) {
			return nil
		}
		effectiveFields := sfMergeFields(sfFieldsForTab(sub.Tab), sfNormalizeFieldSet(sub.Fields))
		loadingData := map[string]any{
			"session": sub.Session,
			"type":    sub.StreamType,
			"symbol":  sub.Symbol,
			"tab":     sfNormalizeTab(sub.Tab),
			"fields":  effectiveFields,
		}
		if sub.SubscriptionID != "" {
			loadingData["subscription_id"] = sub.SubscriptionID
		}
		if err := sendPayloadFor(map[string]any{
			"type": "reference_loading",
			"data": loadingData,
		}, sub.Session, sub.StreamType); err != nil {
			return err
		}

		snapshotCtx, snapshotCancel := context.WithTimeout(ctx, referenceSnapshotTimeout)
		snapshot, snapErr := loadStockFundamentalsSnapshot(snapshotCtx, sub.Symbol, sub.InstrumentID, sub.Tab)
		snapshotCancel()
		if snapErr != nil {
			errData := map[string]any{
				"message": snapErr.Error(),
				"symbol":  sub.Symbol,
				"tab":     sfNormalizeTab(sub.Tab),
				"session": sub.Session,
				"type":    sub.StreamType,
			}
			if sub.SubscriptionID != "" {
				errData["subscription_id"] = sub.SubscriptionID
			}
			return sendPayloadFor(map[string]any{
				"type": "reference_error",
				"data": errData,
			}, sub.Session, sub.StreamType)
		}
		if !sfSubscriptionStillActive(subscriptionsBySession, subsMu, sub) {
			return nil
		}

		projected := sfProjectReferenceSnapshot(snapshot, effectiveFields)
		if sub.SubscriptionID != "" {
			projected["subscription_id"] = sub.SubscriptionID
		}
		projected["session"] = sub.Session
		projected["type"] = sub.StreamType
		projected["fields"] = effectiveFields

		if err := sendPayloadFor(map[string]any{
			"type": "reference_snapshot",
			"data": projected,
		}, sub.Session, sub.StreamType); err != nil {
			return err
		}
		return nil
	}
	snapshotQueue := make(chan stockFundamentalsSubscription, referenceSnapshotQueueSize)
	for workerID := 0; workerID < referenceSnapshotMaxConcurrency; workerID++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case subCopy, ok := <-snapshotQueue:
					if !ok {
						return
					}
					referenceSnapshotSem <- struct{}{}
					if err := sendForSubscription(subCopy); err != nil {
						log.Printf(
							"fundamentals ws snapshot send failed client_id=%q subscription_id=%q session=%q type=%q err=%v",
							clientID,
							subCopy.SubscriptionID,
							subCopy.Session,
							subCopy.StreamType,
							err,
						)
					}
					<-referenceSnapshotSem
				}
			}
		}()
	}
	dispatchSnapshot := func(sub stockFundamentalsSubscription) {
		select {
		case snapshotQueue <- sub:
		default:
			_ = sendPayloadFor(map[string]any{
				"type": "reference_error",
				"data": map[string]any{
					"subscription_id": sub.SubscriptionID,
					"session":         sub.Session,
					"type":            sub.StreamType,
					"symbol":          sub.Symbol,
					"message":         "snapshot queue is full; retry",
				},
			}, sub.Session, sub.StreamType)
		}
	}

	if rawSymbol != "" || rawInstrumentID != "" {
		initial := stockFundamentalsSubscription{
			SubscriptionID: "initial",
			Session:        rawSession,
			StreamType:     rawStreamType,
			Symbol:         rawSymbol,
			InstrumentID:   rawInstrumentID,
			Tab:            rawTab,
		}
		sfPutSubscription(subscriptionsBySession, subsMu, initial)
		log.Printf("fundamentals ws subscribe client_id=%q subscription_id=%q symbol=%q instrument_id=%q tab=%q", clientID, initial.SubscriptionID, initial.Symbol, initial.InstrumentID, initial.Tab)
		dispatchSnapshot(initial)
	}

	for {
		_, msgBytes, readErr := conn.Read(ctx)
		if readErr != nil {
			log.Printf("fundamentals ws read closed client_id=%q err=%v", clientID, readErr)
			return
		}
		raw := strings.TrimSpace(string(msgBytes))
		if raw == "" {
			continue
		}

		var msg stockFundamentalsClientMessage
		if err := json.Unmarshal(msgBytes, &msg); err != nil {
			_ = sendPayload(map[string]any{
				"type": "reference_error",
				"data": map[string]any{"message": "invalid websocket message payload"},
			})
			continue
		}

		action := strings.ToLower(strings.TrimSpace(msg.Action))
		subID := strings.TrimSpace(msg.SubscriptionID)
		if subID == "" {
			subID = "default"
		}

		switch action {
		case "subscribe":
			subSession := sfNormalizeSessionID(msg.Session, rawSession)
			subStreamType := sfNormalizeSessionType(msg.Type, subSession)
			if !sfIsReferenceStreamType(subStreamType) {
				_ = sendPayload(map[string]any{
					"type": "reference_error",
					"data": map[string]any{
						"subscription_id": subID,
						"session":         subSession,
						"type":            subStreamType,
						"message":         "this websocket endpoint supports only reference stream type (rs/reference)",
					},
				})
				continue
			}
			activeStateMu.Lock()
			activeSession = subSession
			activeStreamType = subStreamType
			activeStateMu.Unlock()
			symbols := sfNormalizeSymbolSet(msg.Symbols)
			if len(symbols) == 0 {
				symbols = sfNormalizeStreamSymbolSet(msg.Streams)
			}
			if len(symbols) == 0 {
				single := sfNormalizeSymbol(msg.Symbol)
				if single != "" {
					symbols = append(symbols, single)
				}
			}
			if len(symbols) > referenceSymbolsPerWS {
				_ = sendPayload(map[string]any{
					"type": "reference_error",
					"data": map[string]any{
						"subscription_id": subID,
						"session":         subSession,
						"type":            subStreamType,
						"message":         fmt.Sprintf("too many symbols in subscribe; max=%d", referenceSymbolsPerWS),
					},
				})
				continue
			}
			fields := sfNormalizeFieldSet(msg.Fields)
			if len(symbols) == 0 && strings.TrimSpace(msg.InstrumentID) == "" {
				_ = sendPayload(map[string]any{
					"type": "reference_error",
					"data": map[string]any{
						"subscription_id": subID,
						"session":         subSession,
						"type":            subStreamType,
						"message":         "symbols or instrument_id is required for subscribe",
					},
				})
				continue
			}
			if len(symbols) == 0 {
				sub := stockFundamentalsSubscription{
					SubscriptionID: subID,
					Session:        subSession,
					StreamType:     subStreamType,
					Symbol:         "",
					InstrumentID:   strings.TrimSpace(msg.InstrumentID),
					Tab:            sfNormalizeTab(msg.Tab),
					Fields:         fields,
				}
				sfPutSubscription(subscriptionsBySession, subsMu, sub)
				log.Printf("fundamentals ws subscribe client_id=%q subscription_id=%q session=%q type=%q symbol=%q instrument_id=%q tab=%q", clientID, subID, sub.Session, sub.StreamType, sub.Symbol, sub.InstrumentID, sub.Tab)
				dispatchSnapshot(sub)
				continue
			}
			for idx, symbol := range symbols {
				derivedSubID := subID
				if len(symbols) > 1 {
					derivedSubID = fmt.Sprintf("%s#%d", subID, idx+1)
				}
				sub := stockFundamentalsSubscription{
					SubscriptionID: derivedSubID,
					Session:        subSession,
					StreamType:     subStreamType,
					Symbol:         symbol,
					InstrumentID:   strings.TrimSpace(msg.InstrumentID),
					Tab:            sfNormalizeTab(msg.Tab),
					Fields:         fields,
				}
				sfPutSubscription(subscriptionsBySession, subsMu, sub)
				log.Printf("fundamentals ws subscribe client_id=%q subscription_id=%q session=%q type=%q symbol=%q instrument_id=%q tab=%q", clientID, derivedSubID, sub.Session, sub.StreamType, sub.Symbol, sub.InstrumentID, sub.Tab)
				dispatchSnapshot(sub)
			}
		case "unsubscribe":
			subSession := sfNormalizeSessionID(msg.Session, rawSession)
			subStreamType := sfNormalizeSessionType(msg.Type, subSession)
			activeStateMu.Lock()
			activeSession = subSession
			activeStreamType = subStreamType
			activeStateMu.Unlock()
			symbols := sfNormalizeSymbolSet(msg.Symbols)
			if single := sfNormalizeSymbol(msg.Symbol); single != "" && len(symbols) == 0 {
				symbols = append(symbols, single)
			}
			removed := sfDeleteSubscriptionGroup(subscriptionsBySession, subsMu, subSession, subID, subStreamType, symbols)
			log.Printf("fundamentals ws unsubscribe client_id=%q subscription_id=%q session=%q type=%q removed=%d", clientID, subID, subSession, subStreamType, removed)
			_ = sendPayload(map[string]any{
				"type": "reference_unsubscribed",
				"data": map[string]any{
					"subscription_id": subID,
					"session":         subSession,
					"type":            subStreamType,
					"removed":         removed,
				},
			})
		case "ping":
			_ = sendPayload(map[string]any{
				"type": "reference_pong",
				"data": map[string]any{"subscription_id": subID},
			})
		case "replay":
			replaySession := sfNormalizeSessionID(msg.Session, activeSession)
			subsMu.RLock()
			sessionSubs := sfCloneSessionSubscriptions(subscriptionsBySession[replaySession])
			subsMu.RUnlock()
			replaySubs := sfCollectReplaySubscriptions(sessionSubs, subID)
			if len(replaySubs) == 0 {
				_ = sendPayload(map[string]any{
					"type": "reference_error",
					"data": map[string]any{
						"subscription_id": subID,
						"message":         "subscription_id not found for replay",
					},
				})
				continue
			}
			for _, sub := range replaySubs {
				dispatchSnapshot(sub)
			}
		case "set_level":
			nextLevel := sfNormalizeWSLevel(msg.Level)
			nextSession := sfNormalizeSessionID(msg.Session, activeSession)
			nextStreamType := sfNormalizeSessionType(msg.Type, nextSession)
			activeStateMu.Lock()
			activeLevel = nextLevel
			activeSession = nextSession
			activeStreamType = nextStreamType
			activeStateMu.Unlock()
			_ = sendPayload(sfBuildWSLevelMessage("updated", rawLevel, activeLevel, activeSession, activeStreamType))
		case "sync_clock":
			_ = sendPayload(map[string]any{
				"type": "session_clock",
				"data": map[string]any{
					"subscription_id": subID,
					"server_time_unix_ms": time.Now().UTC().UnixMilli(),
				},
			})
		case "page_bootstrap":
			bootstrapSymbol := sfNormalizeSymbol(msg.Symbol)
			if bootstrapSymbol == "" && len(msg.Symbols) > 0 {
				bootstrapSymbol = sfNormalizeSymbol(msg.Symbols[0])
			}
			if bootstrapSymbol == "" {
				_ = sendPayload(map[string]any{
					"type": "reference_error",
					"data": map[string]any{
						"subscription_id": subID,
						"message":         "symbol is required for page_bootstrap",
					},
				})
				continue
			}
			pageSession := sfNormalizeSessionID(sfSessionFromBootstrap(msg.Sessions, "reference"), sfPageSession("rs", bootstrapSymbol))
			pageType := sfNormalizeSessionType("reference", pageSession)
			activeStateMu.Lock()
			activeSession = pageSession
			activeStreamType = pageType
			activeStateMu.Unlock()
			fields := sfFieldsForPage(msg.Page)
			if len(fields) == 0 {
				fields = sfFieldsForTab(msg.Tab)
			}
			if len(fields) == 0 {
				fields = sfNormalizeFieldSet(msg.Fields)
			}
			sub := stockFundamentalsSubscription{
				SubscriptionID: subID,
				Session:        pageSession,
				StreamType:     pageType,
				Symbol:         bootstrapSymbol,
				InstrumentID:   strings.TrimSpace(msg.InstrumentID),
				Tab:            sfNormalizeTab(msg.Tab),
				Fields:         fields,
			}
			sfPutSubscription(subscriptionsBySession, subsMu, sub)
			_ = sendPayload(map[string]any{
				"type": "session_state",
				"data": map[string]any{
					"subscription_id": subID,
					"session":         pageSession,
					"type":            pageType,
					"page":            strings.ToLower(strings.TrimSpace(msg.Page)),
					"symbol":          bootstrapSymbol,
					"fields":          fields,
					"handoff":         sfBootstrapHandoff(msg.Sessions),
				},
			})
			dispatchSnapshot(sub)
		default:
			_ = sendPayload(map[string]any{
				"type": "reference_error",
				"data": map[string]any{
					"subscription_id": subID,
					"message":         "unsupported action",
				},
			})
		}
	}
}

func sfNormalizeWSLevel(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "1", "L1", "LEVEL1", "LEVEL_1":
		return "L1"
	case "2", "L2", "LEVEL2", "LEVEL_2":
		return "L2"
	case "3", "L3", "LEVEL3", "LEVEL_3":
		return "L3"
	case "4", "L4", "LEVEL4", "LEVEL_4":
		return "L4"
	case "5", "L5", "LEVEL5", "LEVEL_5":
		return "L5"
	default:
		return stockFundamentalsDefaultWSLevel
	}
}

func sfBuildConnectionID(clientID string) string {
	base := strings.TrimSpace(clientID)
	if base == "" {
		base = "anonymous"
	}
	seq := atomic.AddInt64(&stockFundamentalsSessionSeq, 1)
	return fmt.Sprintf("conn_%s_%d_%d", base, time.Now().UTC().UnixMilli(), seq)
}

func sfAttachSessionEnvelope(payload map[string]any, level, session, streamType, connectionID string, seq *int64) map[string]any {
	out := map[string]any{}
	for k, v := range payload {
		out[k] = v
	}
	if seq != nil {
		out["sequence"] = atomic.AddInt64(seq, 1)
	}
	out["level"] = level
	out["session"] = session
	// Keep payload "type" as the event name (e.g. reference_snapshot).
	// Expose stream classification separately to avoid breaking frontend event dispatch.
	out["stream_type"] = streamType
	out["connection_id"] = connectionID
	out["server_time_unix_ms"] = time.Now().UTC().UnixMilli()
	return out
}

func sfBuildWSLevelMessage(status, requested, active, session, streamType string) map[string]any {
	return map[string]any{
		"type": "session_state",
		"data": map[string]any{
			"status":          strings.ToLower(strings.TrimSpace(status)),
			"requested_level": requested,
			"active_level":    active,
			"session":         session,
			"type":            streamType,
			"limits": map[string]int{
				"quote_symbols_per_ws":     quoteSymbolsPerWS,
				"chart_streams_per_ws":     chartStreamsPerWS,
				"depth_symbols_per_ws":     depthSymbolsPerWS,
				"trade_symbols_per_ws":     tradeSymbolsPerWS,
				"reference_symbols_per_ws": referenceSymbolsPerWS,
			},
			"capabilities":    sfCapabilitiesForLevel(active),
		},
	}
}

func sfNormalizeSessionID(raw, fallback string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return strings.ToLower(strings.TrimSpace(fallback))
	}
	if strings.HasPrefix(v, "md.") {
		parts := strings.Split(v, ".")
		if len(parts) >= 4 {
			// md.rs.worker.1 -> rs_worker_1
			return parts[1] + "_" + parts[2] + "_" + parts[3]
		}
	}
	return v
}

func sfNormalizeSessionType(rawType, session string) string {
	explicit := strings.ToLower(strings.TrimSpace(rawType))
	switch explicit {
	case "quote", "quotes", "qs":
		return "quote"
	case "chart", "candles", "cs":
		return "chart"
	case "depth", "book", "ds":
		return "depth"
	case "trades", "trade", "ts":
		return "trades"
	case "news", "events", "ns":
		return "news"
	case "reference", "fundamentals", "rs":
		return "reference"
	}
	parts := strings.Split(strings.ToLower(strings.TrimSpace(session)), "_")
	if len(parts) > 0 {
		switch parts[0] {
		case "qs":
			return "quote"
		case "cs":
			return "chart"
		case "ds":
			return "depth"
		case "ts":
			return "trades"
		case "ns":
			return "news"
		case "rs":
			return "reference"
		}
	}
	return "reference"
}

func sfIsReferenceStreamType(streamType string) bool {
	switch strings.ToLower(strings.TrimSpace(streamType)) {
	case "reference":
		return true
	default:
		return false
	}
}

func sfNormalizeSymbol(raw string) string {
	v := strings.TrimSpace(raw)
	if v == "" {
		return ""
	}
	if cut := strings.Index(v, "|"); cut >= 0 {
		v = v[:cut]
	}
	if cut := strings.LastIndex(v, ":"); cut >= 0 {
		v = v[cut+1:]
	}
	return strings.ToUpper(strings.TrimSpace(v))
}

func sfNormalizeSymbolSet(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		s := sfNormalizeSymbol(raw)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func sfNormalizeFieldSet(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		field := strings.ToLower(strings.TrimSpace(raw))
		if field == "" {
			continue
		}
		if _, ok := seen[field]; ok {
			continue
		}
		seen[field] = struct{}{}
		out = append(out, field)
	}
	return out
}

func sfNormalizeStreamSymbolSet(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, raw := range values {
		symbol := sfNormalizeSymbol(raw)
		if symbol == "" {
			continue
		}
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		out = append(out, symbol)
	}
	return out
}

func sfCollectReplaySubscriptions(subscriptions map[string]stockFundamentalsSubscription, subID string) []stockFundamentalsSubscription {
	if len(subscriptions) == 0 {
		return nil
	}
	collected := make([]stockFundamentalsSubscription, 0, 4)
	if direct, ok := subscriptions[subID]; ok {
		collected = append(collected, direct)
	}
	prefix := subID + "#"
	for key, sub := range subscriptions {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		collected = append(collected, sub)
	}
	if len(collected) <= 1 {
		return collected
	}
	sort.Slice(collected, func(i, j int) bool {
		return strings.Compare(collected[i].SubscriptionID, collected[j].SubscriptionID) < 0
	})
	return collected
}

func sfPutSubscription(
	subscriptionsBySession map[string]map[string]stockFundamentalsSubscription,
	subsMu *sync.RWMutex,
	sub stockFundamentalsSubscription,
) {
	if subsMu != nil {
		subsMu.Lock()
		defer subsMu.Unlock()
	}
	sessionKey := strings.TrimSpace(sub.Session)
	if sessionKey == "" || sub.SubscriptionID == "" {
		return
	}
	bucket := subscriptionsBySession[sessionKey]
	if bucket == nil {
		bucket = map[string]stockFundamentalsSubscription{}
		subscriptionsBySession[sessionKey] = bucket
	}
	bucket[sub.SubscriptionID] = sub
}

func sfDeleteSubscriptionGroup(
	subscriptionsBySession map[string]map[string]stockFundamentalsSubscription,
	subsMu *sync.RWMutex,
	session string,
	subID string,
	streamType string,
	symbols []string,
) int {
	if subsMu != nil {
		subsMu.Lock()
		defer subsMu.Unlock()
	}
	bucket := subscriptionsBySession[strings.TrimSpace(session)]
	if len(bucket) == 0 {
		return 0
	}
	removed := 0
	for key, sub := range bucket {
		if key == subID || strings.HasPrefix(key, subID+"#") {
			if streamType != "" && !strings.EqualFold(strings.TrimSpace(sub.StreamType), strings.TrimSpace(streamType)) {
				continue
			}
			if len(symbols) > 0 && !sfContainsSymbol(symbols, sub.Symbol) {
				continue
			}
			delete(bucket, key)
			removed++
		}
	}
	if len(bucket) == 0 {
		delete(subscriptionsBySession, strings.TrimSpace(session))
	}
	return removed
}

func sfSubscriptionStillActive(
	subscriptionsBySession map[string]map[string]stockFundamentalsSubscription,
	subsMu *sync.RWMutex,
	sub stockFundamentalsSubscription,
) bool {
	if subsMu != nil {
		subsMu.RLock()
		defer subsMu.RUnlock()
	}
	bucket := subscriptionsBySession[strings.TrimSpace(sub.Session)]
	if len(bucket) == 0 {
		return false
	}
	current, ok := bucket[sub.SubscriptionID]
	if !ok {
		return false
	}
	currentFields := sfNormalizeFieldSet(current.Fields)
	subFields := sfNormalizeFieldSet(sub.Fields)
	sort.Strings(currentFields)
	sort.Strings(subFields)
	return strings.EqualFold(strings.TrimSpace(current.Symbol), strings.TrimSpace(sub.Symbol)) &&
		strings.EqualFold(strings.TrimSpace(current.Session), strings.TrimSpace(sub.Session)) &&
		strings.EqualFold(strings.TrimSpace(current.StreamType), strings.TrimSpace(sub.StreamType)) &&
		strings.EqualFold(strings.TrimSpace(current.InstrumentID), strings.TrimSpace(sub.InstrumentID)) &&
		strings.EqualFold(strings.TrimSpace(current.Tab), strings.TrimSpace(sub.Tab)) &&
		reflect.DeepEqual(currentFields, subFields)
}

func sfCloneSessionSubscriptions(src map[string]stockFundamentalsSubscription) map[string]stockFundamentalsSubscription {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string]stockFundamentalsSubscription, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func sfMergeFields(base, overrides []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(base)+len(overrides))
	add := func(values []string) {
		for _, raw := range values {
			field := strings.ToLower(strings.TrimSpace(raw))
			if field == "" {
				continue
			}
			if _, ok := seen[field]; ok {
				continue
			}
			seen[field] = struct{}{}
			out = append(out, field)
		}
	}
	add(base)
	add(overrides)
	return out
}

func sfFieldsForTab(tab string) []string {
	switch sfNormalizeTab(tab) {
	case "financials":
		return []string{"financials", "ratios", "earnings"}
	case "news":
		return []string{"news_items"}
	case "documents":
		return []string{"profile", "news_items"}
	case "community":
		return []string{"related_stocks", "news_items"}
	case "technicals", "forecasts", "seasonals", "options", "bonds", "etfs":
		return []string{"overview", "instrument_price", "exchange_products"}
	default:
		return []string{"profile", "overview", "instrument_price", "related_stocks", "earnings", "news_items"}
	}
}

func sfFieldsForPage(page string) []string {
	switch strings.ToLower(strings.TrimSpace(page)) {
	case "symbol_overview", "overview", "page_overview":
		return []string{
			"profile",
			"overview",
			"instrument_price",
			"related_stocks",
			"related_by",
			"related_value",
			"news_items",
			"exchange_products",
			"ratios",
			"earnings",
		}
	case "symbol_financials", "financials":
		return []string{"financials", "ratios", "earnings"}
	case "symbol_news", "news":
		return []string{"news_items"}
	default:
		return nil
	}
}

func sfProjectReferenceSnapshot(snapshot map[string]any, fields []string) map[string]any {
	if snapshot == nil {
		return nil
	}
	out := map[string]any{}
	for _, key := range []string{"symbol", "instrument_id", "updated_at", "tab"} {
		if value, ok := snapshot[key]; ok {
			out[key] = value
		}
	}
	if len(fields) == 0 {
		for k, v := range snapshot {
			out[k] = v
		}
		return out
	}
	for _, raw := range fields {
		field := strings.ToLower(strings.TrimSpace(raw))
		switch field {
		case "profile":
			if v, ok := snapshot["profile"]; ok {
				out["profile"] = v
			}
		case "overview":
			if v, ok := snapshot["overview"]; ok {
				out["overview"] = v
			}
		case "financials":
			if v, ok := snapshot["financials"]; ok {
				out["financials"] = v
			}
		case "ratios":
			if v, ok := snapshot["ratios"]; ok {
				out["ratios"] = v
			}
		case "earnings":
			if v, ok := snapshot["earnings"]; ok {
				out["earnings"] = v
			}
		case "news_items", "news":
			if v, ok := snapshot["news_items"]; ok {
				out["news_items"] = v
			}
		case "instrument_price", "quote":
			if v, ok := snapshot["instrument_price"]; ok {
				out["instrument_price"] = v
			}
		case "related_stocks":
			if v, ok := snapshot["related_stocks"]; ok {
				out["related_stocks"] = v
			}
		case "related_by":
			if v, ok := snapshot["related_by"]; ok {
				out["related_by"] = v
			}
		case "related_value":
			if v, ok := snapshot["related_value"]; ok {
				out["related_value"] = v
			}
		case "exchange_products":
			if v, ok := snapshot["exchange_products"]; ok {
				out["exchange_products"] = v
			}
		case "identifiers":
			if ids := sfExtractIdentifiers(snapshot); len(ids) > 0 {
				out["identifiers"] = ids
			}
		}
	}
	return out
}

func sfCloneMapAny(value map[string]any) map[string]any {
	if value == nil {
		return nil
	}
	out := make(map[string]any, len(value))
	for k, v := range value {
		out[k] = v
	}
	return out
}

func sfSnapshotCacheKey(symbol, instrumentID, tab string) string {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	instrument := strings.TrimSpace(instrumentID)
	if sym == "" {
		sym = strings.ToUpper(instrument)
	}
	return sym + "::" + instrument + "::" + sfNormalizeTab(tab)
}

func sfSnapshotCacheGet(key string) (map[string]any, bool) {
	if strings.TrimSpace(key) == "" {
		return nil, false
	}
	referenceSnapshotCache.mu.RLock()
	entry, ok := referenceSnapshotCache.data[key]
	referenceSnapshotCache.mu.RUnlock()
	if !ok || entry.snapshot == nil {
		return nil, false
	}
	if time.Now().UTC().After(entry.expiresAt) {
		referenceSnapshotCache.mu.Lock()
		delete(referenceSnapshotCache.data, key)
		referenceSnapshotCache.mu.Unlock()
		return nil, false
	}
	return sfCloneMapAny(entry.snapshot), true
}

func sfSnapshotCacheSet(key string, snapshot map[string]any) {
	if strings.TrimSpace(key) == "" || snapshot == nil {
		return
	}
	referenceSnapshotCache.mu.Lock()
	referenceSnapshotCache.data[key] = sfSnapshotCacheEntry{
		snapshot:  sfCloneMapAny(snapshot),
		expiresAt: time.Now().UTC().Add(referenceSnapshotCacheTTL),
	}
	referenceSnapshotCache.mu.Unlock()
}

func sfExtractIdentifiers(snapshot map[string]any) map[string]any {
	if snapshot == nil {
		return nil
	}
	out := map[string]any{}
	if v, ok := snapshot["instrument_id"]; ok {
		out["instrument_id"] = v
	}
	if v, ok := snapshot["symbol"]; ok {
		out["symbol"] = v
	}
	profile := sfAsMap(snapshot["profile"])
	record := sfAsMap(sfMapGet(profile, "record"))
	profileInfo := sfAsMap(sfMapGet(profile, "profile"))
	companyProfile := sfAsMap(sfMapGet(profile, "company_profile"))
	if isin := firstNonEmptyString(
		sfStringAny(sfMapGet(record, "isin")),
		sfStringAny(sfMapGet(profileInfo, "isin")),
		sfStringAny(sfMapGet(companyProfile, "isin")),
	); isin != "" {
		out["isin"] = isin
	}
	if exchange := firstNonEmptyString(
		sfStringAny(sfMapGet(record, "exchange")),
		sfStringAny(sfMapGet(profileInfo, "exchange")),
		sfStringAny(sfMapGet(companyProfile, "exchange")),
	); exchange != "" {
		out["exchange"] = exchange
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sfPageSession(prefix, symbol string) string {
	normalized := strings.ToLower(strings.TrimSpace(symbol))
	normalized = strings.ReplaceAll(normalized, ":", "_")
	normalized = strings.ReplaceAll(normalized, "|", "_")
	if normalized == "" {
		normalized = "unknown"
	}
	return fmt.Sprintf("%s_page_%s", strings.ToLower(strings.TrimSpace(prefix)), normalized)
}

func sfSessionFromBootstrap(sessions map[string]string, key string) string {
	if len(sessions) == 0 {
		return ""
	}
	return strings.TrimSpace(sessions[strings.ToLower(strings.TrimSpace(key))])
}

func sfBootstrapHandoff(sessions map[string]string) map[string]string {
	if len(sessions) == 0 {
		return nil
	}
	out := map[string]string{}
	for _, k := range []string{"quote", "chart", "depth", "trades", "news", "reference"} {
		v := strings.TrimSpace(sessions[k])
		if v == "" {
			continue
		}
		out[k] = sfNormalizeSessionID(v, v)
	}
	return out
}

func sfContainsSymbol(values []string, target string) bool {
	for _, value := range values {
		if strings.EqualFold(strings.TrimSpace(value), strings.TrimSpace(target)) {
			return true
		}
	}
	return false
}

func sfCapabilitiesForLevel(level string) []map[string]any {
	switch strings.ToUpper(strings.TrimSpace(level)) {
	case "L5":
		return []map[string]any{
			{"id": "derived_microstructure_signals", "status": "planned"},
			{"id": "cross_asset_event_bus", "status": "planned"},
			{"id": "real_time_feature_pipeline", "status": "planned"},
			{"id": "strategy_safe_throttling", "status": "active"},
			{"id": "full_audit_trail", "status": "partial"},
		}
	case "L4":
		return []map[string]any{
			{"id": "redundant_feed_handlers", "status": "planned"},
			{"id": "failover_sessions", "status": "active"},
			{"id": "exactly_once_in_order_guarantees", "status": "partial"},
			{"id": "persistent_event_log", "status": "partial"},
			{"id": "disaster_recovery", "status": "planned"},
		}
	case "L3":
		return []map[string]any{
			{"id": "latency_timestamps", "status": "active"},
			{"id": "clock_sync", "status": "active"},
			{"id": "multi_venue_normalized_feed", "status": "partial"},
			{"id": "binary_protocol", "status": "planned"},
			{"id": "backpressure_control", "status": "active"},
		}
	case "L2":
		return []map[string]any{
			{"id": "order_book_l2_depth", "status": "planned"},
			{"id": "incremental_book_updates", "status": "planned"},
			{"id": "trade_prints", "status": "planned"},
			{"id": "sequence_numbers", "status": "active"},
			{"id": "gap_detection_replay", "status": "active"},
		}
	default:
		return []map[string]any{
			{"id": "live_ticks", "status": "planned"},
			{"id": "ohlc_candle_stream", "status": "planned"},
			{"id": "symbol_subscribe_unsubscribe", "status": "active"},
			{"id": "heartbeat_ping_pong", "status": "active"},
			{"id": "auto_reconnect", "status": "client"},
		}
	}
}

func sfRegisterFundamentalsClientSocket(clientID string, conn *websocket.Conn) func() {
	if strings.TrimSpace(clientID) == "" || conn == nil {
		return func() {}
	}

	if existing, ok := stockFundamentalsClientSockets.Load(clientID); ok {
		if prev, ok := existing.(*websocket.Conn); ok && prev != nil && prev != conn {
			_ = prev.Close(websocket.StatusPolicyViolation, "superseded by newer fundamentals connection")
		}
	}
	stockFundamentalsClientSockets.Store(clientID, conn)

	return func() {
		current, ok := stockFundamentalsClientSockets.Load(clientID)
		if !ok {
			return
		}
		if active, ok := current.(*websocket.Conn); ok && active == conn {
			stockFundamentalsClientSockets.Delete(clientID)
		}
	}
}

func loadStockFundamentalsSnapshot(ctx context.Context, symbol, instrumentID, tab string) (map[string]any, error) {
	requestCacheKey := sfSnapshotCacheKey(symbol, instrumentID, tab)
	if cached, ok := sfSnapshotCacheGet(requestCacheKey); ok {
		return cached, nil
	}

	companyEngine, err := getCompanyFundamentalsEngine()
	if err != nil {
		return nil, err
	}
	searchEngine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}

	normalizedSymbol := strings.ToUpper(strings.TrimSpace(symbol))
	normalizedTab := sfNormalizeTab(tab)
	resolvedInstrumentID := strings.TrimSpace(instrumentID)
	var profile map[string]any
	searchRows := make([]map[string]any, 0, 16)

	if resolvedInstrumentID != "" {
		profile, err = companyEngine.CompanyProfile(ctx, resolvedInstrumentID)
		if err != nil {
			if !isCompanyFundamentalsNotFound(err) {
				return nil, err
			}
			resolvedInstrumentID = ""
			profile = nil
		}
	}

	if resolvedInstrumentID == "" {
		if normalizedSymbol == "" {
			return nil, errors.New("symbol is required when instrument_id is not valid")
		}

		searchPayload, searchErr := searchEngine.Search(ctx, normalizedSymbol, 20, 0)
		if searchErr != nil {
			return nil, searchErr
		}
		searchRows = sfMapSlice(sfMapGet(searchPayload, "results"))
		candidates := sfResolveInstrumentCandidates(searchRows, normalizedSymbol)
		if len(candidates) == 0 {
			return nil, fmt.Errorf("no instrument_id found for %s", normalizedSymbol)
		}

		for _, candidate := range candidates {
			p, profileErr := companyEngine.CompanyProfile(ctx, candidate)
			if profileErr != nil {
				if isCompanyFundamentalsNotFound(profileErr) {
					continue
				}
				return nil, profileErr
			}
			resolvedInstrumentID = candidate
			profile = p
			break
		}
	}

	if resolvedInstrumentID == "" || profile == nil {
		if normalizedSymbol == "" {
			normalizedSymbol = strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(profile, "ticker"))))
		}
		return nil, fmt.Errorf("no fundamentals data found for %s", normalizedSymbol)
	}

	if normalizedSymbol == "" {
		normalizedSymbol = strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(profile, "ticker"))))
	}
	if normalizedSymbol == "" {
		normalizedSymbol = strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(profile, "symbol"))))
	}
	if normalizedSymbol == "" {
		normalizedSymbol = strings.ToUpper(strings.TrimSpace(resolvedInstrumentID))
	}

	isETF := strings.EqualFold(strings.TrimSpace(sfStringAny(sfMapGet(profile, "asset_class"))), "ETF") ||
		strings.EqualFold(strings.TrimSpace(sfStringAny(sfMapGet(sfAsMap(sfMapGet(profile, "profile")), "asset_class"))), "ETF")

	financials := []map[string]any{}
	ratios := []map[string]any{}
	earnings := []map[string]any{}

	if !isETF {
		if rows, fetchErr := sfFetchAllPages(ctx, func(page int) (map[string]any, error) {
			return companyEngine.FinancialsReported(ctx, resolvedInstrumentID, "", "", page, stockFundamentalsDefaultPageLimit)
		}, func(payload map[string]any) []map[string]any {
			if rows := sfMapSlice(sfMapGet(payload, "records")); len(rows) > 0 {
				return rows
			}
			return sfMapSlice(sfMapGet(payload, "data"))
		}); fetchErr == nil {
			financials = rows
		} else if !isCompanyFundamentalsNotFound(fetchErr) {
			return nil, fetchErr
		}

		if rows, fetchErr := sfFetchAllPages(ctx, func(page int) (map[string]any, error) {
			return companyEngine.Ratios(ctx, resolvedInstrumentID, page, stockFundamentalsDefaultPageLimit)
		}, func(payload map[string]any) []map[string]any {
			return sfMapSlice(sfMapGet(payload, "data"))
		}); fetchErr == nil {
			ratios = rows
		} else if !isCompanyFundamentalsNotFound(fetchErr) {
			return nil, fetchErr
		}

		if rows, fetchErr := sfFetchAllPages(ctx, func(page int) (map[string]any, error) {
			return companyEngine.Earnings(ctx, resolvedInstrumentID, page, stockFundamentalsDefaultPageLimit)
		}, func(payload map[string]any) []map[string]any {
			return sfMapSlice(sfMapGet(payload, "data"))
		}); fetchErr == nil {
			earnings = rows
		} else if !isCompanyFundamentalsNotFound(fetchErr) {
			return nil, fetchErr
		}
	}

	instrumentPrice := sfBuildInstrumentPrice(ctx, searchEngine, resolvedInstrumentID)
	relatedStocks, relatedBy, relatedValue := sfBuildRelatedStocks(ctx, searchEngine, resolvedInstrumentID, normalizedSymbol)
	newsItems := sfBuildAnnouncementCards(ctx, normalizedSymbol)
	exchangeProducts := sfBuildExchangeProducts(profile, searchRows, resolvedInstrumentID, normalizedSymbol)
	overviewFundamentals := sfBuildOverviewFundamentals(
		normalizedSymbol,
		resolvedInstrumentID,
		profile,
		instrumentPrice,
		financials,
		ratios,
		earnings,
		relatedStocks,
		newsItems,
		relatedBy,
		relatedValue,
	)

	snapshot := map[string]any{
		"symbol":            normalizedSymbol,
		"tab":               normalizedTab,
		"instrument_id":     resolvedInstrumentID,
		"profile":           profile,
		"overview":          overviewFundamentals,
		"financials":        financials,
		"ratios":            ratios,
		"earnings":          earnings,
		"news_items":        newsItems,
		"instrument_price":  instrumentPrice,
		"related_stocks":    relatedStocks,
		"related_by":        relatedBy,
		"related_value":     relatedValue,
		"exchange_products": exchangeProducts,
		"updated_at":        time.Now().UTC().Format(time.RFC3339),
	}
	sfSnapshotCacheSet(requestCacheKey, snapshot)
	sfSnapshotCacheSet(sfSnapshotCacheKey(normalizedSymbol, resolvedInstrumentID, normalizedTab), snapshot)
	return sfCloneMapAny(snapshot), nil
}

func sfFetchAllPages(
	ctx context.Context,
	fetch func(page int) (map[string]any, error),
	selectRows func(payload map[string]any) []map[string]any,
) ([]map[string]any, error) {
	items := make([]map[string]any, 0, 256)
	page := 1
	guard := 0

	for guard < stockFundamentalsMaxPages {
		if err := ctx.Err(); err != nil {
			return items, err
		}
		payload, err := fetch(page)
		if err != nil {
			return items, err
		}
		items = append(items, selectRows(payload)...)
		next := sfReadNextPage(payload)
		if next <= 0 {
			break
		}
		page = next
		guard++
	}

	return items, nil
}

func sfReadNextPage(payload map[string]any) int {
	pagination := sfAsMap(sfMapGet(payload, "pagination"))
	if len(pagination) == 0 {
		return 0
	}
	hasMore, _ := sfBoolAny(sfMapGet(pagination, "has_more"))
	if !hasMore {
		return 0
	}
	next := sfIntAny(sfMapGet(pagination, "next_page"))
	if next > 0 {
		return next
	}
	return 0
}

func sfResolveInstrumentCandidates(rows []map[string]any, symbol string) []string {
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	type candidate struct {
		instrumentID string
		symbol       string
	}
	candidates := make([]candidate, 0, len(rows))

	for _, row := range rows {
		instrument := sfAsMap(sfMapGet(row, "instrument"))
		identifiers := sfAsMap(sfMapGet(row, "instrument_identifiers"))
		instrumentID := strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "instrument_id")),
			sfStringAny(sfMapGet(instrument, "instrument_id")),
			sfStringAny(sfMapGet(identifiers, "instrument_id")),
		))
		if instrumentID == "" {
			continue
		}
		itemSymbol := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(instrument, "symbol")),
			sfStringAny(sfMapGet(row, "symbol")),
		)))
		candidates = append(candidates, candidate{instrumentID: instrumentID, symbol: itemSymbol})
	}

	if len(candidates) == 0 {
		return nil
	}

	exact := make([]candidate, 0, len(candidates))
	others := make([]candidate, 0, len(candidates))
	for _, c := range candidates {
		if c.symbol == normalized {
			exact = append(exact, c)
		} else {
			others = append(others, c)
		}
	}

	ordered := append(exact, others...)
	out := make([]string, 0, len(ordered))
	seen := make(map[string]struct{}, len(ordered))
	for _, c := range ordered {
		if _, exists := seen[c.instrumentID]; exists {
			continue
		}
		seen[c.instrumentID] = struct{}{}
		out = append(out, c.instrumentID)
	}
	return out
}

func sfBuildAnnouncementCards(ctx context.Context, symbol string) []map[string]any {
	events, _, err := fetchNSECalendarFromPostgres(ctx, "corporate_announcements", "", "", "", "", "all", 40, 0)
	if err != nil {
		return nil
	}
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	all := make([]map[string]any, 0, len(events))
	preferred := make([]map[string]any, 0, len(events))

	for idx, row := range events {
		title := strings.TrimSpace(firstNonEmptyString(row.Headline, sfStringPtr(row.AnnouncementText)))
		if title == "" {
			continue
		}
		id := strings.TrimSpace(row.EventID)
		if id == "" {
			id = strconv.Itoa(idx)
		}
		card := map[string]any{
			"id":       id,
			"title":    title,
			"source":   strings.TrimSpace(firstNonEmptyString(row.Source, row.Exchange)),
			"dateText": strings.TrimSpace(firstNonEmptyString(sfStringPtr(row.Date), row.EventTime, row.DisplayDate)),
		}
		if card["source"] == "" {
			card["source"] = "MarketLens"
		}
		if card["dateText"] == "" {
			card["dateText"] = "recent"
		}
		all = append(all, card)

		rowSymbol := strings.ToUpper(strings.TrimSpace(row.Symbol))
		if rowSymbol == normalized || (normalized != "" && strings.Contains(strings.ToUpper(title), normalized)) {
			preferred = append(preferred, card)
		}
	}

	rows := preferred
	if len(rows) == 0 {
		rows = all
	}
	if len(rows) > 15 {
		rows = rows[:15]
	}
	return rows
}

func sfBuildInstrumentPrice(ctx context.Context, engine *searchengine.SearchEngine, instrumentID string) map[string]any {
	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: strings.TrimSpace(instrumentID),
		Limit:        1,
		Offset:       0,
		ActiveOnly:   true,
	}
	payload, err := engine.InstrumentsIntraday(ctx, filter)
	if err != nil {
		return nil
	}
	rows := sfMapSlice(sfMapGet(payload, "results"))
	if len(rows) == 0 {
		return map[string]any{
			"instrument_id": instrumentID,
			"price":         nil,
		}
	}
	row := rows[0]
	for _, candidate := range rows {
		candidateID := strings.TrimSpace(sfStringAny(sfMapGet(candidate, "instrument_id")))
		if candidateID != "" && strings.EqualFold(candidateID, instrumentID) {
			row = candidate
			break
		}
	}
	marketStatus, asOfISO, asOfText := buildPriceSessionContext(row)
	return map[string]any{
		"instrument_id": strings.TrimSpace(sfStringAny(sfMapGet(row, "instrument_id"))),
		"exchange":      strings.TrimSpace(sfStringAny(sfMapGet(row, "exchange"))),
		"market_status": marketStatus,
		"as_of":         asOfISO,
		"as_of_text":    asOfText,
		"price":         sfMapGet(row, "price"),
	}
}

func sfBuildRelatedStocks(ctx context.Context, engine *searchengine.SearchEngine, instrumentID, symbol string) ([]map[string]any, string, string) {
	filter := searchengine.RelatedStocksFilter{
		InstrumentID: strings.TrimSpace(instrumentID),
		Limit:        stockFundamentalsRelatedLimit,
		ActiveOnly:   true,
	}
	payload, err := engine.RelatedStocks(ctx, filter)
	if err != nil {
		return nil, "", ""
	}

	relatedBy := strings.TrimSpace(sfStringAny(sfMapGet(payload, "related_by")))
	relatedValue := strings.TrimSpace(sfStringAny(sfMapGet(payload, "related_value")))
	rows := sfMapSlice(sfMapGet(payload, "results"))
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	cards := make([]map[string]any, 0, len(rows))

	for _, row := range rows {
		rowSymbol := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(row, "symbol"))))
		if rowSymbol == "" || rowSymbol == normalized {
			continue
		}
		price := sfAsMap(sfMapGet(row, "price"))
		instrumentID := strings.TrimSpace(sfStringAny(sfMapGet(row, "instrument_id")))
		market := strings.TrimSpace(sfStringAny(sfMapGet(row, "market")))
		country := strings.TrimSpace(sfStringAny(sfMapGet(row, "country")))
		isin := strings.TrimSpace(sfStringAny(sfMapGet(row, "isin")))
		sector := strings.TrimSpace(sfStringAny(sfMapGet(row, "sector")))
		industry := strings.TrimSpace(sfStringAny(sfMapGet(row, "industry")))
		basicIndustry := strings.TrimSpace(sfStringAny(sfMapGet(row, "basic_industry")))
		marketCap := sfFloatAny(sfMapGet(row, "market_cap"))
		marketCapBucket := strings.TrimSpace(sfStringAny(sfMapGet(row, "market_cap_bucket")))
		updatedAt := strings.TrimSpace(sfStringAny(sfMapGet(row, "updated_at")))
		value := sfFloatAny(firstNonEmptyAnyMap(price, "value", "last_price", "price"))
		changeAbs := sfFloatAny(firstNonEmptyAnyMap(price, "change", "change_abs", "delta"))
		changePct := sfFloatAny(firstNonEmptyAnyMap(price, "change_pct", "pct", "percent_change"))

		cards = append(cards, map[string]any{
			"instrument_id":      instrumentID,
			"instrumentId":       instrumentID,
			"symbol":             rowSymbol,
			"name":               strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "name", "symbol"))),
			"exchange":           strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "exchange", "market"))),
			"market":             market,
			"country":            country,
			"isin":               isin,
			"sector":             sector,
			"industry":           industry,
			"basic_industry":     basicIndustry,
			"market_cap":         marketCap,
			"market_cap_bucket":  marketCapBucket,
			"updated_at":         updatedAt,
			"value":              value,
			"change":             changeAbs,
			"changePct":          changePct,
			"price": map[string]any{
				"value":      value,
				"change":     changeAbs,
				"change_pct": changePct,
			},
		})
		if len(cards) >= stockFundamentalsRelatedLimit {
			break
		}
	}

	return cards, relatedBy, relatedValue
}

func sfFirstRow(rows []map[string]any) map[string]any {
	if len(rows) == 0 {
		return nil
	}
	return rows[0]
}

func sfBuildOverviewFundamentals(
	symbol string,
	instrumentID string,
	profile map[string]any,
	instrumentPrice map[string]any,
	financials []map[string]any,
	ratios []map[string]any,
	earnings []map[string]any,
	relatedStocks []map[string]any,
	newsItems []map[string]any,
	relatedBy string,
	relatedValue string,
) map[string]any {
	profileRecord := sfAsMap(sfMapGet(profile, "record"))
	profileInfo := sfAsMap(sfMapGet(profile, "profile"))
	companyProfile := sfAsMap(sfMapGet(profile, "company_profile"))
	classification := sfAsMap(sfMapGet(profile, "classification"))
	keyStats := sfAsMap(sfMapGet(profile, "key_stats"))
	price := sfAsMap(sfMapGet(instrumentPrice, "price"))

	name := strings.TrimSpace(firstNonEmptyString(
		sfStringAny(sfMapGet(profileRecord, "name")),
		sfStringAny(sfMapGet(profileInfo, "name")),
		sfStringAny(sfMapGet(companyProfile, "name")),
		symbol,
	))
	exchange := strings.TrimSpace(firstNonEmptyString(
		sfStringAny(sfMapGet(profileRecord, "exchange")),
		sfStringAny(sfMapGet(profileInfo, "exchange")),
		sfStringAny(sfMapGet(instrumentPrice, "exchange")),
	))
	isin := strings.TrimSpace(firstNonEmptyString(
		sfStringAny(sfMapGet(profileRecord, "isin")),
		sfStringAny(sfMapGet(profileInfo, "isin")),
		sfStringAny(sfMapGet(companyProfile, "isin")),
		sfStringAny(sfMapGet(profile, "isin")),
	))

	latestEarning := sfFirstRow(earnings)
	latestRatio := sfFirstRow(ratios)
	latestFinancial := sfFirstRow(financials)
	latestRatioMetric := sfAsMap(firstNonEmptyAnyMap(latestRatio, "metric", "metrics"))

	return map[string]any{
		"instrument_id": instrumentID,
		"symbol":        strings.ToUpper(strings.TrimSpace(symbol)),
		"name":          name,
		"exchange":      strings.ToUpper(exchange),
		"isin":          isin,
		"price": map[string]any{
			"last_price": sfFloatAny(firstNonEmptyAnyMap(price, "value", "last_price", "price", "close")),
			"change_abs": sfFloatAny(firstNonEmptyAnyMap(price, "change", "change_abs", "delta")),
			"change_pct": sfFloatAny(firstNonEmptyAnyMap(price, "change_pct", "pct", "percent_change")),
			"prev_close": sfFloatAny(firstNonEmptyAnyMap(price, "prev", "previous_close", "prev_close")),
			"as_of":      sfMapGet(instrumentPrice, "as_of"),
			"as_of_text": sfMapGet(instrumentPrice, "as_of_text"),
		},
		"upcoming_earnings": map[string]any{
			"period":           firstNonEmptyAnyMap(latestEarning, "period", "fiscalPeriod", "quarter", "fiscalQuarter"),
			"eps_actual":       firstNonEmptyAnyMap(latestEarning, "actual_eps", "epsActual", "actualEPS", "eps"),
			"eps_estimate":     firstNonEmptyAnyMap(latestEarning, "estimate_eps", "epsEstimate", "estimateEPS", "eps_estimate"),
			"surprise":         firstNonEmptyAnyMap(latestEarning, "surprise"),
			"surprise_percent": firstNonEmptyAnyMap(latestEarning, "surprise_percent"),
			"updated_at":       firstNonEmptyAnyMap(latestEarning, "updated_at"),
			"report_date":      firstNonEmptyAnyMap(latestEarning, "reportDate", "report_date", "date"),
		},
		"key_stats": latestRatioMetricOrDefault(latestRatioMetric, keyStats),
		"financials_latest": map[string]any{
			"report_date":      firstNonEmptyAnyMap(latestFinancial, "report_date"),
			"period":           firstNonEmptyAnyMap(latestFinancial, "period"),
			"year":             firstNonEmptyAnyMap(latestFinancial, "year"),
			"quarter":          firstNonEmptyAnyMap(latestFinancial, "quarter"),
			"income_statement": firstNonEmptyAnyMap(latestFinancial, "income_statement"),
			"balance_sheet":    firstNonEmptyAnyMap(latestFinancial, "balance_sheet"),
			"cash_flow":        firstNonEmptyAnyMap(latestFinancial, "cash_flow"),
			"updated_at":       firstNonEmptyAnyMap(latestFinancial, "updated_at"),
		},
		"about": map[string]any{
			"business_summary": firstNonEmptyAnyMap(profile, "business_summary"),
			"classification":   classification,
			"company_profile":  companyProfile,
		},
		"related_by":    relatedBy,
		"related_value": relatedValue,
		"related_stocks": relatedStocks,
		"news_items":     newsItems,
	}
}

func latestRatioMetricOrDefault(metric map[string]any, fallback map[string]any) map[string]any {
	if len(metric) > 0 {
		return metric
	}
	if len(fallback) > 0 {
		return fallback
	}
	return map[string]any{}
}

func sfBuildExchangeProducts(profile map[string]any, searchRows []map[string]any, instrumentID, symbol string) []map[string]any {
	companyProfile := sfAsMap(sfMapGet(profile, "company_profile"))
	defaultCurrency := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(
		sfStringAny(sfMapGet(profile, "currency")),
		sfStringAny(sfMapGet(companyProfile, "currency")),
	)))
	if defaultCurrency == "" {
		defaultCurrency = "INR"
	}
	defaultISIN := strings.TrimSpace(firstNonEmptyString(
		sfStringAny(sfMapGet(profile, "isin")),
		sfStringAny(sfMapGet(profile, "instrument_id")),
		sfStringAny(sfMapGet(profile, "_id")),
		sfStringAny(sfMapGet(companyProfile, "isin")),
	))
	fallbackSymbol := strings.ToUpper(strings.TrimSpace(symbol))

	products := make([]map[string]any, 0, 16)
	listingsRaw := sfMapGet(profile, "listings")
	if listingsRaw == nil {
		listingsRaw = sfMapGet(companyProfile, "listings")
	}
	listings := sfMapSlice(listingsRaw)

	for _, row := range listings {
		active, ok := sfBoolAny(sfMapGet(row, "active"))
		if ok && !active {
			continue
		}
		tradingSymbol := strings.TrimSpace(sfStringAny(sfMapGet(row, "trading_symbol")))
		tradingPrefix := ""
		if strings.Contains(tradingSymbol, ":") {
			parts := strings.SplitN(tradingSymbol, ":", 2)
			if len(parts) == 2 {
				tradingPrefix = parts[0]
			}
		}
		exchange := sfNormalizeListingExchange(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "exchange")),
			sfStringAny(sfMapGet(row, "segment")),
			sfStringAny(sfMapGet(row, "source")),
			tradingPrefix,
		))
		if exchange == "" {
			continue
		}
		itemSymbol := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "symbol")),
			fallbackSymbol,
		)))
		products = append(products, map[string]any{
			"instrumentId": instrumentID,
			"symbol":       itemSymbol,
			"isin":         defaultISIN,
			"exchange":     exchange,
			"source":       exchange,
			"currency":     defaultCurrency,
		})
	}

	for _, row := range searchRows {
		instrument := sfAsMap(sfMapGet(row, "instrument"))
		identifiers := sfAsMap(sfMapGet(row, "instrument_identifiers"))
		itemID := strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "instrument_id")),
			sfStringAny(sfMapGet(instrument, "instrument_id")),
			sfStringAny(sfMapGet(identifiers, "instrument_id")),
		))
		if itemID == "" {
			continue
		}
		itemSymbol := strings.ToUpper(strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "symbol")),
			sfStringAny(sfMapGet(instrument, "symbol")),
		)))
		directExchange := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(row, "exchange"))))
		nestedExchange := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(instrument, "exchange"))))
		sourceExchange := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(row, "source"))))
		exchange := sfNormalizeListingExchange(firstNonEmptyString(directExchange, nestedExchange, sourceExchange))
		if sfLooksLikeCountryCode(exchange) {
			exchange = sfNormalizeListingExchange(firstNonEmptyString(nestedExchange, sourceExchange, exchange))
		}
		if exchange == "" {
			continue
		}
		currency := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(row, "currency"))))
		if currency == "" {
			currency = defaultCurrency
		}
		isin := strings.TrimSpace(firstNonEmptyString(
			sfStringAny(sfMapGet(row, "isin")),
			sfStringAny(sfMapGet(identifiers, "isin")),
			defaultISIN,
		))
		products = append(products, map[string]any{
			"instrumentId": itemID,
			"symbol":       itemSymbol,
			"isin":         isin,
			"exchange":     exchange,
			"source":       exchange,
			"currency":     currency,
		})
	}

	if len(products) == 0 {
		exchange := sfNormalizeListingExchange(strings.TrimSpace(sfStringAny(sfMapGet(profile, "exchange"))))
		if exchange != "" {
			products = append(products, map[string]any{
				"instrumentId": instrumentID,
				"symbol":       fallbackSymbol,
				"isin":         defaultISIN,
				"exchange":     exchange,
				"source":       exchange,
				"currency":     defaultCurrency,
			})
		}
	}

	seen := map[string]struct{}{}
	unique := make([]map[string]any, 0, len(products))
	for _, item := range products {
		id := strings.TrimSpace(sfStringAny(sfMapGet(item, "instrumentId")))
		exchange := strings.TrimSpace(sfStringAny(sfMapGet(item, "exchange")))
		if id == "" || exchange == "" {
			continue
		}
		key := id + "::" + exchange
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, item)
	}

	sort.Slice(unique, func(i, j int) bool {
		a := unique[i]
		b := unique[j]
		ra := sfExchangeRank(strings.TrimSpace(sfStringAny(sfMapGet(a, "exchange"))))
		rb := sfExchangeRank(strings.TrimSpace(sfStringAny(sfMapGet(b, "exchange"))))
		if ra != rb {
			return ra < rb
		}
		aSym := strings.TrimSpace(sfStringAny(sfMapGet(a, "symbol")))
		bSym := strings.TrimSpace(sfStringAny(sfMapGet(b, "symbol")))
		if aSym != bSym {
			return aSym < bSym
		}
		return strings.TrimSpace(sfStringAny(sfMapGet(a, "exchange"))) < strings.TrimSpace(sfStringAny(sfMapGet(b, "exchange")))
	})

	if len(unique) > 30 {
		return unique[:30]
	}
	return unique
}

func sfNormalizeTab(value string) string {
	normalized := strings.ToLower(strings.TrimSpace(value))
	if normalized == "" {
		return stockFundamentalsDefaultTab
	}
	if _, ok := stockFundamentalsAllowedTabs[normalized]; ok {
		return normalized
	}
	return stockFundamentalsDefaultTab
}
func sfExchangeRank(exchange string) int {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "NSE":
		return 0
	case "BSE":
		return 1
	default:
		return 2
	}
}

func sfNormalizeListingExchange(value string) string {
	upper := strings.ToUpper(strings.TrimSpace(value))
	switch upper {
	case "XNSE", "NSE_EQ":
		return "NSE"
	case "XBOM", "BSE_EQ":
		return "BSE"
	default:
		return upper
	}
}

func sfLooksLikeCountryCode(value string) bool {
	if len(value) != 2 {
		return false
	}
	for _, ch := range value {
		if ch < 'A' || ch > 'Z' {
			return false
		}
	}
	return true
}

func firstNonEmptyString(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func sfStringPtr(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

func isCompanyFundamentalsNotFound(err error) bool {
	if err == nil {
		return false
	}
	if strings.Contains(strings.ToLower(err.Error()), "not found") {
		return true
	}
	return false
}

func sfAsMap(v any) map[string]any {
	if v == nil {
		return nil
	}
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func sfMapGet(m map[string]any, key string) any {
	if m == nil {
		return nil
	}
	return m[key]
}

func sfMapSlice(v any) []map[string]any {
	switch rows := v.(type) {
	case []map[string]any:
		return rows
	case []any:
		out := make([]map[string]any, 0, len(rows))
		for _, raw := range rows {
			if row, ok := raw.(map[string]any); ok {
				out = append(out, row)
			}
		}
		return out
	default:
		return nil
	}
}

func sfStringAny(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case fmt.Stringer:
		return t.String()
	case []byte:
		return string(t)
	case int:
		return strconv.Itoa(t)
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(t), 'f', -1, 32)
	default:
		return ""
	}
}

func sfIntAny(v any) int {
	switch t := v.(type) {
	case int:
		return t
	case int64:
		return int(t)
	case float64:
		return int(t)
	case float32:
		return int(t)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(t))
		if err == nil {
			return n
		}
	}
	return 0
}

func sfBoolAny(v any) (bool, bool) {
	switch t := v.(type) {
	case bool:
		return t, true
	case string:
		raw := strings.ToLower(strings.TrimSpace(t))
		switch raw {
		case "1", "true", "yes", "y", "on":
			return true, true
		case "0", "false", "no", "n", "off":
			return false, true
		}
	}
	return false, false
}

func sfFloatAny(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case float64:
		return t
	case float32:
		return float64(t)
	case int:
		return float64(t)
	case int64:
		return float64(t)
	case string:
		n, err := strconv.ParseFloat(strings.ReplaceAll(strings.TrimSpace(t), ",", ""), 64)
		if err == nil {
			return n
		}
	}
	return nil
}

