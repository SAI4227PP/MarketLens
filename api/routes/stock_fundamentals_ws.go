package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	searchengine "marketlens/data/engines/search"

	"nhooyr.io/websocket"
)

const (
	stockFundamentalsDefaultPageLimit = 100
	stockFundamentalsMaxPages         = 100
	stockFundamentalsDefaultTab       = "overview"
	stockFundamentalsRelatedLimit     = 12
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

var stockFundamentalsClientSockets sync.Map

type stockFundamentalsClientMessage struct {
	Action         string `json:"action"`
	SubscriptionID string `json:"subscription_id"`
	Symbol         string `json:"symbol"`
	InstrumentID   string `json:"instrument_id"`
	Tab            string `json:"tab"`
}

type stockFundamentalsSubscription struct {
	SubscriptionID string
	Symbol         string
	InstrumentID   string
	Tab            string
}

func StockFundamentalsWebSocketHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}

	rawSymbol := strings.ToUpper(strings.TrimSpace(r.URL.Query().Get("symbol")))
	rawInstrumentID := strings.TrimSpace(r.URL.Query().Get("instrument_id"))
	rawTab := sfNormalizeTab(r.URL.Query().Get("tab"))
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
	subscriptions := map[string]stockFundamentalsSubscription{}

	sendPayload := func(payload map[string]any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return writeJSONWithTimeout(ctx, conn, payload)
	}

	sendForSubscription := func(sub stockFundamentalsSubscription) error {
		loadingData := map[string]any{
			"symbol": sub.Symbol,
			"tab":    sfNormalizeTab(sub.Tab),
		}
		if sub.SubscriptionID != "" {
			loadingData["subscription_id"] = sub.SubscriptionID
		}
		if err := sendPayload(map[string]any{
			"type": "stockfundamental_loading",
			"data": loadingData,
		}); err != nil {
			return err
		}

		snapshot, snapErr := loadStockFundamentalsSnapshot(ctx, sub.Symbol, sub.InstrumentID, sub.Tab)
		if snapErr != nil {
			errData := map[string]any{
				"message": snapErr.Error(),
				"symbol":  sub.Symbol,
				"tab":     sfNormalizeTab(sub.Tab),
			}
			if sub.SubscriptionID != "" {
				errData["subscription_id"] = sub.SubscriptionID
			}
			return sendPayload(map[string]any{
				"type": "stockfundamental_error",
				"data": errData,
			})
		}

		if sub.SubscriptionID != "" {
			snapshot["subscription_id"] = sub.SubscriptionID
		}
		return sendPayload(map[string]any{
			"type": "stockfundamental_snapshot",
			"data": snapshot,
		})
	}

	if rawSymbol != "" || rawInstrumentID != "" {
		initial := stockFundamentalsSubscription{
			SubscriptionID: "initial",
			Symbol:         rawSymbol,
			InstrumentID:   rawInstrumentID,
			Tab:            rawTab,
		}
		subscriptions[initial.SubscriptionID] = initial
		log.Printf("fundamentals ws subscribe client_id=%q subscription_id=%q symbol=%q instrument_id=%q tab=%q", clientID, initial.SubscriptionID, initial.Symbol, initial.InstrumentID, initial.Tab)
		if err := sendForSubscription(initial); err != nil {
			log.Printf("fundamentals ws snapshot send failed client_id=%q subscription_id=%q err=%v", clientID, initial.SubscriptionID, err)
			return
		}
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
				"type": "stockfundamental_error",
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
			sub := stockFundamentalsSubscription{
				SubscriptionID: subID,
				Symbol:         strings.ToUpper(strings.TrimSpace(msg.Symbol)),
				InstrumentID:   strings.TrimSpace(msg.InstrumentID),
				Tab:            sfNormalizeTab(msg.Tab),
			}
			if sub.Symbol == "" && sub.InstrumentID == "" {
				_ = sendPayload(map[string]any{
					"type": "stockfundamental_error",
					"data": map[string]any{
						"subscription_id": subID,
						"message":         "symbol or instrument_id is required for subscribe",
					},
				})
				continue
			}
			subscriptions[subID] = sub
			log.Printf("fundamentals ws subscribe client_id=%q subscription_id=%q symbol=%q instrument_id=%q tab=%q", clientID, subID, sub.Symbol, sub.InstrumentID, sub.Tab)
			if err := sendForSubscription(sub); err != nil {
				log.Printf("fundamentals ws snapshot send failed client_id=%q subscription_id=%q err=%v", clientID, subID, err)
				return
			}
		case "unsubscribe":
			delete(subscriptions, subID)
			log.Printf("fundamentals ws unsubscribe client_id=%q subscription_id=%q", clientID, subID)
			_ = sendPayload(map[string]any{
				"type": "stockfundamental_unsubscribed",
				"data": map[string]any{"subscription_id": subID},
			})
		case "ping":
			_ = sendPayload(map[string]any{
				"type": "stockfundamental_pong",
				"data": map[string]any{"subscription_id": subID},
			})
		default:
			_ = sendPayload(map[string]any{
				"type": "stockfundamental_error",
				"data": map[string]any{
					"subscription_id": subID,
					"message":         "unsupported action",
				},
			})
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

	return map[string]any{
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

