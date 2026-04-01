package routes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	alphaengine "marketlens/data/engines/alpha"
	companyfundamentals "marketlens/data/engines/company_fundamentals"
	screenerengine "marketlens/data/engines/screener"
	searchengine "marketlens/data/engines/search"

	"nhooyr.io/websocket"
)

const (
	appWSCommandTimeout = 15 * time.Second
	appWSDefaultLimit   = 20
	appWSReadLimitBytes = 1 << 20 // 1 MiB
	appWSMaxReqIDLen    = 128
	appWSMaxCommandLen  = 64
	appWSRateWindow     = 1 * time.Second
	appWSRateLimit      = 40
)

type appWSInboundFrame struct {
	M string          `json:"m"`
	P json.RawMessage `json:"p"`
}

type appWSErrorPayload struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type appWSRateLimiter struct {
	windowStart time.Time
	count       int
}

type appWSStreamSubscription struct {
	cancel context.CancelFunc
}

func (l *appWSRateLimiter) Allow(now time.Time) bool {
	if l.windowStart.IsZero() || now.Sub(l.windowStart) >= appWSRateWindow {
		l.windowStart = now
		l.count = 0
	}
	l.count++
	return l.count <= appWSRateLimit
}

func AppCommandWebSocketHandler(w http.ResponseWriter, r *http.Request) {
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

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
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
	startMarketWSHeartbeat(ctx, conn)
	conn.SetReadLimit(appWSReadLimitBytes)
	limiter := &appWSRateLimiter{}
	streamSubs := map[string]appWSStreamSubscription{}
	defer func() {
		for _, sub := range streamSubs {
			sub.cancel()
		}
	}()

	for {
		_, body, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if !limiter.Allow(time.Now()) {
			_ = writeAppWSError(ctx, conn, "", "RATE_LIMITED", "too many websocket requests")
			continue
		}

		var frame appWSInboundFrame
		if err := json.Unmarshal(body, &frame); err != nil {
			_ = writeAppWSError(ctx, conn, "", "BAD_REQUEST", "invalid websocket frame")
			continue
		}

		reqID, payload, err := decodeAppWSParams(frame.P)
		if err != nil {
			_ = writeAppWSError(ctx, conn, reqID, "BAD_REQUEST", err.Error())
			continue
		}

		command := strings.ToLower(strings.TrimSpace(frame.M))
		if err := validateAppWSCommand(command); err != nil {
			_ = writeAppWSError(ctx, conn, reqID, "BAD_REQUEST", err.Error())
			continue
		}

		if command == "market_stream_subscribe" {
			resp, err := handleAppWSMarketStreamSubscribe(ctx, conn, payload, streamSubs)
			if err != nil {
				_ = writeAppWSError(ctx, conn, reqID, "BAD_REQUEST", err.Error())
				continue
			}
			if err := writeAppWSFrame(ctx, conn, "snapshot", []any{reqID, resp}); err != nil {
				return
			}
			if err := writeAppWSFrame(ctx, conn, "complete", []any{reqID}); err != nil {
				return
			}
			continue
		}

		if command == "market_stream_unsubscribe" {
			resp, err := handleAppWSMarketStreamUnsubscribe(payload, streamSubs)
			if err != nil {
				_ = writeAppWSError(ctx, conn, reqID, "BAD_REQUEST", err.Error())
				continue
			}
			if err := writeAppWSFrame(ctx, conn, "snapshot", []any{reqID, resp}); err != nil {
				return
			}
			if err := writeAppWSFrame(ctx, conn, "complete", []any{reqID}); err != nil {
				return
			}
			continue
		}

		cmdCtx, cancelCmd := context.WithTimeout(ctx, appWSCommandTimeout)
		resp, err := handleAppWSCommand(cmdCtx, command, payload)
		cancelCmd()
		if err != nil {
			code := "INTERNAL"
			if companyfundamentals.IsNotFound(err) || strings.Contains(strings.ToLower(err.Error()), "not found") {
				code = "NOT_FOUND"
			} else if strings.Contains(strings.ToLower(err.Error()), "required") || strings.Contains(strings.ToLower(err.Error()), "invalid") {
				code = "BAD_REQUEST"
			}
			_ = writeAppWSError(ctx, conn, reqID, code, err.Error())
			continue
		}

		if err := writeAppWSFrame(ctx, conn, "snapshot", []any{reqID, resp}); err != nil {
			return
		}
		if err := writeAppWSFrame(ctx, conn, "complete", []any{reqID}); err != nil {
			return
		}
	}
}

func decodeAppWSParams(raw json.RawMessage) (string, map[string]any, error) {
	if len(raw) == 0 {
		return "", map[string]any{}, nil
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return "", nil, errors.New("invalid params 'p': expected array")
	}
	if len(arr) == 0 {
		return "", nil, errors.New("invalid params 'p': req_id is required")
	}

	var reqID string
	if err := json.Unmarshal(arr[0], &reqID); err != nil {
		return "", nil, errors.New("invalid req_id in params")
	}
	reqID = strings.TrimSpace(reqID)
	if reqID == "" {
		return "", nil, errors.New("req_id cannot be empty")
	}
	if len(reqID) > appWSMaxReqIDLen {
		return "", nil, errors.New("req_id is too long")
	}

	payload := map[string]any{}
	if len(arr) > 1 && len(arr[1]) > 0 {
		if err := json.Unmarshal(arr[1], &payload); err != nil {
			return reqID, nil, errors.New("invalid payload object")
		}
	}
	return reqID, payload, nil
}

func validateAppWSCommand(command string) error {
	if strings.TrimSpace(command) == "" {
		return errors.New("missing command")
	}
	if len(command) > appWSMaxCommandLen {
		return errors.New("command is too long")
	}
	for _, r := range command {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return errors.New("command contains invalid characters")
	}
	return nil
}

func writeAppWSError(ctx context.Context, conn *websocket.Conn, reqID, code, message string) error {
	return writeAppWSFrame(ctx, conn, "error", []any{reqID, appWSErrorPayload{Code: code, Message: message}})
}

func writeAppWSFrame(ctx context.Context, conn *websocket.Conn, m string, p any) error {
	return writeJSONWithTimeout(ctx, conn, map[string]any{"m": m, "p": p})
}

func handleAppWSCommand(ctx context.Context, command string, payload map[string]any) (map[string]any, error) {
	switch command {
	case "ping":
		return map[string]any{"ok": true, "ts": time.Now().UTC().Format(time.RFC3339Nano)}, nil
	case "search_symbols":
		return handleAppWSSearchSymbols(ctx, payload)
	case "stock_load":
		return handleAppWSStockLoad(ctx, payload)
	case "macro_regime":
		return handleAppWSMacroRegime(ctx)
	case "screener":
		return handleAppWSScreener(ctx, payload)
	case "instruments_intraday":
		return handleAppWSInstrumentsIntraday(ctx, payload)
	case "instruments_price":
		return handleAppWSInstrumentsPrice(ctx, payload)
	case "instruments_related":
		return handleAppWSInstrumentsRelated(ctx, payload)
	case "calendar_all":
		return handleAppWSCalendarAll(ctx, payload)
	case "alpha_signals":
		return handleAppWSAlphaSignals(ctx, payload)
	default:
		return nil, errors.New("unsupported command: " + command)
	}
}

func handleAppWSMacroRegime(ctx context.Context) (map[string]any, error) {
	engine, err := getEconomicEngine()
	if err != nil {
		return nil, err
	}
	resp, err := engine.FetchMacroRegime(ctx)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSScreener(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getScreenerEngine()
	if err != nil {
		return nil, err
	}
	filter := screenerengine.ScreenerFilter{
		Exchange: strings.TrimSpace(asString(payload["exchange"])),
		Country:  strings.TrimSpace(asString(payload["country"])),
		Sector:   strings.TrimSpace(asString(payload["sector"])),
		Industry: strings.TrimSpace(asString(payload["industry"])),
		Limit:    parseAppWSLimit(payload["limit"], 50, 1, 100),
		Offset:   parseAppWSInt(payload["offset"], 0, 0, 100000),
		SortBy:   strings.TrimSpace(asString(payload["sort_by"])),
		SortOrder: strings.TrimSpace(asString(payload["sort_order"])),
		Strategy: strings.TrimSpace(strings.ToLower(asString(payload["strategy"]))),
	}
	applyScreenerStrategy(&filter)
	resp, err := engine.ScreenFundamentals(ctx, filter)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSInstrumentsIntraday(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}
	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: strings.TrimSpace(asString(payload["instrument_id"])),
		Symbol:       strings.TrimSpace(asString(payload["symbol"])),
		Exchange:     strings.TrimSpace(asString(payload["exchange"])),
		Country:      strings.TrimSpace(asString(payload["country"])),
		Query:        strings.TrimSpace(asString(payload["q"])),
		Interval:     strings.TrimSpace(asString(payload["interval"])),
		Limit:        parseAppWSLimit(payload["limit"], 20, 1, 100),
		Offset:       parseAppWSInt(payload["offset"], 0, 0, 100000),
		ActiveOnly:   true,
	}
	if rawActive := strings.TrimSpace(strings.ToLower(asString(payload["active_only"]))); rawActive != "" {
		switch rawActive {
		case "0", "false", "no", "n", "off":
			filter.ActiveOnly = false
		}
	}
	resp, err := engine.InstrumentsIntraday(ctx, filter)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSInstrumentsPrice(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}
	instrumentID := strings.TrimSpace(asString(payload["instrument_id"]))
	if instrumentID == "" {
		return nil, errors.New("instrument_id is required")
	}
	resp, err := buildInstrumentPricePayload(ctx, engine, instrumentID)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSInstrumentsRelated(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}
	instrumentID := strings.TrimSpace(asString(payload["instrument_id"]))
	if instrumentID == "" {
		return nil, errors.New("instrument_id is required")
	}

	filter := searchengine.RelatedStocksFilter{
		InstrumentID: instrumentID,
		Exchange:     strings.TrimSpace(asString(payload["exchange"])),
		Country:      strings.TrimSpace(asString(payload["country"])),
		Limit:        parseAppWSLimit(payload["limit"], 6, 1, 24),
		ActiveOnly:   true,
	}
	if rawActive := strings.TrimSpace(strings.ToLower(asString(payload["active_only"]))); rawActive != "" {
		switch rawActive {
		case "0", "false", "no", "n", "off":
			filter.ActiveOnly = false
		}
	}
	resp, err := engine.RelatedStocks(ctx, filter)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSCalendarAll(ctx context.Context, payload map[string]any) (map[string]any, error) {
	date := strings.TrimSpace(asString(payload["date"]))
	from := strings.TrimSpace(asString(payload["from"]))
	to := strings.TrimSpace(asString(payload["to"]))
	symbol := strings.TrimSpace(asString(payload["symbol"]))
	eventType := normalizeCalendarTypeFilter(strings.TrimSpace(asString(payload["type"])))
	limit := parseAppWSLimit(payload["limit"], 50, 1, 500)
	offset := parseAppWSInt(payload["offset"], 0, 0, 100000)

	events, err := fetchNSECalendarAllFromPostgres(ctx, date, from, to, symbol, eventType, limit, offset)
	if err != nil {
		return nil, err
	}
	total, err := countNSECalendarAllFromPostgres(ctx, date, from, to, symbol, eventType)
	if err != nil {
		return nil, err
	}
	if date != "" {
		from = date
		to = date
	}
	totalPages := 0
	if limit > 0 && total > 0 {
		totalPages = (total + limit - 1) / limit
	}
	hasMore := offset+len(events) < total
	return map[string]any{
		"transport":   "ws",
		"version":     1,
		"exchange":    "NSE",
		"from":        from,
		"to":          to,
		"limit":       limit,
		"offset":      offset,
		"count":       len(events),
		"total":       total,
		"totalPages":  totalPages,
		"hasMore":     hasMore,
		"events":      events,
	}, nil
}

func handleAppWSAlphaSignals(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getAlphaEngine()
	if err != nil {
		return nil, err
	}
	req := alphaengine.AlphaSignalRequest{
		Source:      strings.TrimSpace(strings.ToLower(asString(payload["source"]))),
		FeatureName: strings.TrimSpace(strings.ToLower(asString(payload["feature_name"]))),
		Strategy:    strings.TrimSpace(strings.ToLower(asString(payload["strategy"]))),
		Horizon:     strings.TrimSpace(strings.ToLower(asString(payload["horizon"]))),
		RunID:       strings.TrimSpace(asString(payload["run_id"])),
		ApplyHealth: asBoolAny(payload["apply_health"]),
		Exchange:    strings.TrimSpace(asString(payload["exchange"])),
		Currency:    strings.TrimSpace(asString(payload["currency"])),
		Sector:      strings.TrimSpace(asString(payload["sector"])),
		LongN:       parseAppWSLimit(payload["long_n"], 20, 1, 500),
		ShortN:      parseAppWSLimit(payload["short_n"], 20, 1, 500),
		Persist:     asBoolAny(payload["persist"]),
	}
	resp, err := engine.GenerateSignals(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp == nil {
		resp = map[string]any{}
	}
	resp["transport"] = "ws"
	return resp, nil
}

func handleAppWSSearchSymbols(ctx context.Context, payload map[string]any) (map[string]any, error) {
	engine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}
	q := strings.TrimSpace(asString(payload["q"]))
	if q == "" {
		return nil, errors.New("q is required")
	}
	limit := parseAppWSLimit(payload["limit"], 20, 1, 20)

	resp, err := engine.Suggest(ctx, q, limit)
	if err == nil {
		resp["transport"] = "ws"
		return resp, nil
	}

	fallback, err := engine.Search(ctx, q, limit, 0)
	if err != nil {
		return nil, err
	}
	fallback["transport"] = "ws"
	fallback["fallback"] = "search"
	return fallback, nil
}

func handleAppWSStockLoad(ctx context.Context, payload map[string]any) (map[string]any, error) {
	searchEngine, err := getSearchEngine()
	if err != nil {
		return nil, err
	}
	fundEngine, err := getCompanyFundamentalsEngine()
	if err != nil {
		return nil, err
	}

	symbol := strings.ToUpper(strings.TrimSpace(asString(payload["symbol"])))
	inputInstrumentID := strings.TrimSpace(asString(payload["instrument_id"]))
	if symbol == "" && inputInstrumentID == "" {
		return nil, errors.New("symbol or instrument_id is required")
	}

	resolvedInstrumentID, profile, searchResults, err := resolveStockInstrumentAndProfile(ctx, searchEngine, fundEngine, symbol, inputInstrumentID)
	if err != nil {
		return nil, err
	}

	financialsRows := []map[string]any{}
	ratiosRows := []map[string]any{}
	earningsRows := []map[string]any{}

	if payloadRows, err := fetchAllPagedRows(ctx, func(page int) (map[string]any, error) {
		return fundEngine.FinancialsReported(ctx, resolvedInstrumentID, "", "", page, 100)
	}, []string{"records", "data"}, 10); err == nil {
		financialsRows = payloadRows
	}
	if payloadRows, err := fetchAllPagedRows(ctx, func(page int) (map[string]any, error) {
		return fundEngine.Ratios(ctx, resolvedInstrumentID, page, 100)
	}, []string{"data"}, 10); err == nil {
		ratiosRows = payloadRows
	}
	if payloadRows, err := fetchAllPagedRows(ctx, func(page int) (map[string]any, error) {
		return fundEngine.Earnings(ctx, resolvedInstrumentID, page, 100)
	}, []string{"data"}, 10); err == nil {
		earningsRows = payloadRows
	}

	pricePayload, _ := buildInstrumentPricePayload(ctx, searchEngine, resolvedInstrumentID)
	relatedPayload, _ := searchEngine.RelatedStocks(ctx, searchengine.RelatedStocksFilter{
		InstrumentID: resolvedInstrumentID,
		Limit:        8,
		ActiveOnly:   true,
	})

	return map[string]any{
		"transport":      "ws",
		"symbol":         symbol,
		"instrument_id":  resolvedInstrumentID,
		"profile":        profile,
		"financials":     financialsRows,
		"ratios":         ratiosRows,
		"earnings":       earningsRows,
		"price":          pricePayload,
		"related":        relatedPayload,
		"search_results": searchResults,
		"loaded_at":      time.Now().UTC().Format(time.RFC3339Nano),
	}, nil
}

func resolveStockInstrumentAndProfile(
	ctx context.Context,
	searchEngine *searchengine.SearchEngine,
	fundEngine *companyfundamentals.Engine,
	symbol string,
	inputInstrumentID string,
) (string, map[string]any, []map[string]any, error) {
	if inputInstrumentID != "" {
		profile, err := fundEngine.CompanyProfile(ctx, inputInstrumentID)
		if err == nil {
			return inputInstrumentID, profile, nil, nil
		}
	}

	if symbol == "" {
		return "", nil, nil, errors.New("unable to resolve symbol")
	}

	searchPayload, err := searchEngine.Search(ctx, symbol, 20, 0)
	if err != nil {
		return "", nil, nil, err
	}
	searchResults := mapRows(searchPayload["results"])
	candidates := resolveInstrumentCandidatesFromRows(searchResults, symbol)
	if len(candidates) == 0 {
		return "", nil, searchResults, errors.New("no instrument_id found for " + symbol)
	}

	for _, candidate := range candidates {
		profile, profileErr := fundEngine.CompanyProfile(ctx, candidate)
		if profileErr == nil {
			return candidate, profile, searchResults, nil
		}
	}

	return "", nil, searchResults, errors.New("no fundamentals data found for " + symbol)
}

func resolveInstrumentCandidatesFromRows(rows []map[string]any, symbol string) []string {
	normalized := strings.ToUpper(strings.TrimSpace(symbol))
	type candidate struct {
		instrumentID string
		itemSymbol   string
	}
	all := make([]candidate, 0, len(rows))
	for _, row := range rows {
		instrumentID := strings.TrimSpace(asString(row["instrument_id"]))
		if instrumentID == "" {
			if nested, ok := row["instrument"].(map[string]any); ok {
				instrumentID = strings.TrimSpace(asString(nested["instrument_id"]))
			}
		}
		if instrumentID == "" {
			continue
		}
		itemSymbol := strings.ToUpper(strings.TrimSpace(asString(row["symbol"])))
		if itemSymbol == "" {
			if nested, ok := row["instrument"].(map[string]any); ok {
				itemSymbol = strings.ToUpper(strings.TrimSpace(asString(nested["symbol"])))
			}
		}
		all = append(all, candidate{instrumentID: instrumentID, itemSymbol: itemSymbol})
	}

	sort.SliceStable(all, func(i, j int) bool {
		if all[i].itemSymbol == normalized && all[j].itemSymbol != normalized {
			return true
		}
		if all[j].itemSymbol == normalized && all[i].itemSymbol != normalized {
			return false
		}
		return all[i].instrumentID < all[j].instrumentID
	})

	seen := map[string]struct{}{}
	ordered := make([]string, 0, len(all))
	for _, c := range all {
		if _, ok := seen[c.instrumentID]; ok {
			continue
		}
		seen[c.instrumentID] = struct{}{}
		ordered = append(ordered, c.instrumentID)
	}
	return ordered
}

func mapRows(v any) []map[string]any {
	rows := []map[string]any{}
	switch list := v.(type) {
	case []map[string]any:
		rows = append(rows, list...)
	case []any:
		for _, item := range list {
			if rec, ok := item.(map[string]any); ok {
				rows = append(rows, rec)
			}
		}
	}
	return rows
}

func parseAppWSLimit(v any, fallback, minValue, maxValue int) int {
	if fallback <= 0 {
		fallback = appWSDefaultLimit
	}
	return parseAppWSInt(v, fallback, minValue, maxValue)
}

func parseAppWSInt(v any, fallback, minValue, maxValue int) int {
	if v == nil {
		return fallback
	}
	n := fallback
	switch t := v.(type) {
	case float64:
		n = int(t)
	case float32:
		n = int(t)
	case int:
		n = t
	case int64:
		n = int(t)
	case string:
		if parsed, err := strconv.Atoi(strings.TrimSpace(t)); err == nil {
			n = parsed
		}
	}
	if n < minValue {
		n = minValue
	}
	if n > maxValue {
		n = maxValue
	}
	return n
}

func fetchAllPagedRows(
	ctx context.Context,
	fetchPage func(page int) (map[string]any, error),
	rowKeys []string,
	maxPages int,
) ([]map[string]any, error) {
	if maxPages <= 0 {
		maxPages = 1
	}
	rows := make([]map[string]any, 0, 128)
	nextPage := 1
	for nextPage > 0 && nextPage <= maxPages {
		payload, err := fetchPage(nextPage)
		if err != nil {
			return rows, err
		}
		for _, key := range rowKeys {
			rows = append(rows, mapRows(payload[key])...)
		}
		nextPage = readNextPageFromPayload(payload)
		select {
		case <-ctx.Done():
			return rows, ctx.Err()
		default:
		}
	}
	return rows, nil
}

func readNextPageFromPayload(payload map[string]any) int {
	pagination, ok := payload["pagination"].(map[string]any)
	if !ok {
		return 0
	}
	hasMore := asBoolAny(pagination["has_more"])
	if !hasMore {
		return 0
	}
	switch n := pagination["next_page"].(type) {
	case float64:
		return int(n)
	case float32:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	case string:
		v, _ := strconv.Atoi(strings.TrimSpace(n))
		return v
	default:
		return 0
	}
}

func buildInstrumentPricePayload(ctx context.Context, engine *searchengine.SearchEngine, instrumentID string) (map[string]any, error) {
	if strings.TrimSpace(instrumentID) == "" {
		return nil, errors.New("instrument_id is required")
	}

	filter := searchengine.InstrumentsIntradayFilter{
		InstrumentID: strings.TrimSpace(instrumentID),
		Limit:        1,
		Offset:       0,
		ActiveOnly:   true,
	}

	payload, err := engine.InstrumentsIntraday(ctx, filter)
	if err != nil {
		return nil, err
	}
	if payload == nil {
		return map[string]any{"instrument_id": instrumentID, "price": nil}, nil
	}

	results := mapRows(payload["results"])
	if len(results) == 0 {
		return map[string]any{"instrument_id": instrumentID, "price": nil}, nil
	}

	row := results[0]
	if id := strings.TrimSpace(asString(row["instrument_id"])); id != "" && !strings.EqualFold(id, instrumentID) {
		for _, candidate := range results {
			if strings.EqualFold(strings.TrimSpace(asString(candidate["instrument_id"])), instrumentID) {
				row = candidate
				break
			}
		}
	}
	marketStatus, asOfISO, asOfText := buildPriceSessionContext(row)
	return map[string]any{
		"instrument_id": strings.TrimSpace(asString(row["instrument_id"])),
		"exchange":      strings.TrimSpace(asString(row["exchange"])),
		"market_status": marketStatus,
		"as_of":         asOfISO,
		"as_of_text":    asOfText,
		"price":         row["price"],
	}, nil
}

func handleAppWSMarketStreamSubscribe(
	ctx context.Context,
	conn *websocket.Conn,
	payload map[string]any,
	streamSubs map[string]appWSStreamSubscription,
) (map[string]any, error) {
	subscriptionID := strings.TrimSpace(asString(payload["subscription_id"]))
	if subscriptionID == "" {
		return nil, errors.New("subscription_id is required")
	}
	if len(subscriptionID) > appWSMaxReqIDLen {
		return nil, errors.New("subscription_id is too long")
	}

	stream := strings.TrimSpace(strings.ToLower(asString(payload["stream"])))
	if stream == "" {
		stream = "ticks"
	}
	provider := parseMarketProvider(asString(payload["provider"]))

	if existing, ok := streamSubs[subscriptionID]; ok {
		existing.cancel()
	}

	subCtx, cancelCtx := context.WithCancel(ctx)
	stop := cancelCtx

	switch stream {
	case "ticks":
		source := providerToSource(provider)
		redisStream := getMarketWSRedisStream(provider)
		updates, cancelSub, err := redisStream.SubscribeMarket(ctx, 8192)
		if err != nil {
			cancelCtx()
			return nil, err
		}
		stop = func() {
			cancelSub()
			cancelCtx()
		}

		go func() {
			defer cancelSub()
			for {
				select {
				case <-subCtx.Done():
					return
				case evt, ok := <-updates:
					if !ok {
						return
					}
					if source != "" && strings.ToLower(strings.TrimSpace(evt.Source)) != source {
						continue
					}
					if err := writeAppWSFrame(subCtx, conn, "stream", []any{subscriptionID, tickUpdatePayload(provider, evt)}); err != nil {
						return
					}
				}
			}
		}()
	case "heatmap":
		redisStream := getMarketWSRedisStream(provider)
		heatmapIndex := strings.TrimSpace(asString(payload["index"]))
		heatmapTopic := strings.TrimSpace(asString(payload["topic"]))
		heatmapSub := parseHeatmapSubscription(heatmapTopic, heatmapIndex)

		scope := strings.ToLower(strings.TrimSpace(heatmapSub.Scope))
		subscribeKey := "GLOBAL"
		switch scope {
		case "index":
			subscribeKey = heatmapSub.Index
		case "sector":
			subscribeKey = "SECTOR:" + heatmapSub.Sector
		}

		updates, cancelSub, err := redisStream.SubscribeHeatmap(ctx, subscribeKey, wsHeatmapSubBuffer)
		if err != nil {
			cancelCtx()
			return nil, err
		}
		stop = func() {
			cancelSub()
			cancelCtx()
		}

		go func() {
			defer cancelSub()
			lastSeqByKey := make(map[string]int64, 8)

			if bundle, err := appWSHeatmapSnapshotPayload(subCtx, redisStream, heatmapSub); err == nil {
				_ = writeAppWSFrame(subCtx, conn, "stream", []any{
					subscriptionID,
					map[string]any{
						"type":     "snapshot",
						"stream":   "heatmap",
						"provider": provider,
						"data":     bundle,
					},
				})
			}

			for {
				select {
				case <-subCtx.Done():
					return
				case msg, ok := <-updates:
					if !ok {
						return
					}

					if deltaMsg, ok := heatmapDeltaPayloadFromRedis(provider, msg); ok {
						if isStaleHeatmapDelta(deltaMsg, lastSeqByKey) {
							continue
						}
						if err := writeAppWSFrame(subCtx, conn, "stream", []any{subscriptionID, deltaMsg}); err != nil {
							return
						}
						continue
					}

					if err := writeAppWSFrame(subCtx, conn, "stream", []any{subscriptionID, heatmapUpdatePayload(provider, msg)}); err != nil {
						return
					}
				}
			}
		}()
	default:
		cancelCtx()
		return nil, errors.New("unsupported stream: " + stream)
	}
	streamSubs[subscriptionID] = appWSStreamSubscription{cancel: stop}

	return map[string]any{
		"ok":              true,
		"subscription_id": subscriptionID,
		"stream":          stream,
		"provider":        provider,
		"transport":       "ws",
	}, nil
}

func appWSHeatmapSnapshotPayload(
	ctx context.Context,
	redisStream any,
	sub heatmapSubscription,
) (map[string]any, error) {
	rs, ok := redisStream.(interface {
		LatestHeatmapViews(ctx context.Context, index string) (map[string]any, error)
		LatestAllHeatmapSectors(ctx context.Context) (map[string]any, error)
	})
	if !ok {
		return nil, errors.New("heatmap snapshot unavailable")
	}

	if strings.EqualFold(sub.Scope, "index") {
		return rs.LatestHeatmapViews(ctx, sub.Index)
	}

	bundle, err := rs.LatestAllHeatmapSectors(ctx)
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(sub.Scope, "sector") {
		return filterHeatmapBundleBySector(bundle, sub.Sector), nil
	}
	return bundle, nil
}

func handleAppWSMarketStreamUnsubscribe(
	payload map[string]any,
	streamSubs map[string]appWSStreamSubscription,
) (map[string]any, error) {
	subscriptionID := strings.TrimSpace(asString(payload["subscription_id"]))
	if subscriptionID == "" {
		return nil, errors.New("subscription_id is required")
	}
	if len(subscriptionID) > appWSMaxReqIDLen {
		return nil, errors.New("subscription_id is too long")
	}

	if existing, ok := streamSubs[subscriptionID]; ok {
		existing.cancel()
		delete(streamSubs, subscriptionID)
		return map[string]any{
			"ok":              true,
			"subscription_id": subscriptionID,
			"transport":       "ws",
		}, nil
	}

	return map[string]any{
		"ok":              true,
		"subscription_id": subscriptionID,
		"transport":       "ws",
		"status":          "not_found",
	}, nil
}
