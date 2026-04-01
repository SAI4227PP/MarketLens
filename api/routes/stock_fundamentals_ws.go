package routes

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	searchengine "marketlens/data/engines/search"

	"nhooyr.io/websocket"
)

const (
	stockFundamentalsDefaultPageLimit = 100
	stockFundamentalsMaxPages         = 100
	stockFundamentalsDefaultTab       = "overview"
)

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

func StockFundamentalsWebSocketHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	rawSymbol := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("symbol")))
	rawInstrumentID := strings.TrimSpace(r.URL.Query().Get("instrument_id"))
	rawTab := sfNormalizeTab(r.URL.Query().Get("tab"))
	if rawSymbol == "" && rawInstrumentID == "" {
		writeError(w, http.StatusBadRequest, "symbol or instrument_id is required")
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	defer func() {
		_ = conn.Close(websocket.StatusNormalClosure, "closed")
	}()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	startMarketWSReadPump(ctx, cancel, conn)
	startMarketWSHeartbeat(ctx, conn)

	_ = writeJSONWithTimeout(ctx, conn, map[string]any{
		"type": "stockfundamental_loading",
		"data": map[string]any{"symbol": rawSymbol, "tab": rawTab},
	})

	snapshot, snapErr := loadStockFundamentalsSnapshot(ctx, rawSymbol, rawInstrumentID, rawTab)
	if snapErr != nil {
		_ = writeJSONWithTimeout(ctx, conn, map[string]any{
			"type": "stockfundamental_error",
			"data": map[string]any{"message": snapErr.Error(), "symbol": rawSymbol, "tab": rawTab},
		})
		return
	}

	if err := writeJSONWithTimeout(ctx, conn, map[string]any{
		"type": "stockfundamental_snapshot",
		"data": snapshot,
	}); err != nil {
		return
	}

	<-ctx.Done()
}

func loadStockFundamentalsSnapshot(ctx context.Context, symbol, instrumentID, tab string) (map[string]any, error) {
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

	return map[string]any{
		"symbol":            normalizedSymbol,
		"tab":               normalizedTab,
		"instrument_id":     resolvedInstrumentID,
		"profile":           profile,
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
	}, nil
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
		title := strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "headline", "attchmntText", "announcement_text", "announcementText")))
		if title == "" {
			continue
		}
		id := strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "eventId", "id")))
		if id == "" {
			id = strconv.Itoa(idx)
		}
		card := map[string]any{
			"id":       id,
			"title":    title,
			"source":   strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "source", "rawSource", "exchange"))),
			"dateText": strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "date", "time", "created_at", "createdAt"))),
		}
		if card["source"] == "" {
			card["source"] = "MarketLens"
		}
		if card["dateText"] == "" {
			card["dateText"] = "recent"
		}
		all = append(all, card)

		rowSymbol := strings.ToUpper(strings.TrimSpace(sfStringAny(sfMapGet(row, "symbol"))))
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
		Limit:        8,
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
		cards = append(cards, map[string]any{
			"instrumentId": strings.TrimSpace(sfStringAny(sfMapGet(row, "instrument_id"))),
			"symbol":       rowSymbol,
			"name":         strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "name", "symbol"))),
			"exchange":     strings.TrimSpace(sfStringAny(firstNonEmptyAnyMap(row, "exchange", "market"))),
			"value":        sfFloatAny(firstNonEmptyAnyMap(price, "value", "last_price", "price")),
			"changePct":    sfFloatAny(firstNonEmptyAnyMap(price, "change_pct", "pct", "percent_change")),
		})
		if len(cards) >= 8 {
			break
		}
	}

	return cards, relatedBy, relatedValue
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

