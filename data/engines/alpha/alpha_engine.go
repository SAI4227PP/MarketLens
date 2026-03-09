package alphaengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"marketlens/data/storage"
	"strconv"
	"strings"
	"time"
)

type AlphaEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type AlphaSignalRequest struct {
	Source      string
	FeatureName string
	Strategy    string
	Horizon     string
	Exchange    string
	Currency    string
	Sector      string
	LongN       int
	ShortN      int
	Persist     bool
}

type AlphaEngine struct {
	cfg         AlphaEngineConfig
	queryClient *storage.ClickHouseQueryClient
}

func NewAlphaEngineWithConfig(cfg AlphaEngineConfig) *AlphaEngine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		15*time.Second,
	)
	return &AlphaEngine{
		cfg: cfg,
		queryClient: storage.NewClickHouseQueryClient(storage.ClickHouseQueryClientConfig{
			Endpoint:            cfg.ClickHouseEndpoint,
			RequestTimeout:      cfg.RequestTimeout,
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     90 * time.Second,
		}),
	}
}

func (a *AlphaEngine) GenerateSignals(ctx context.Context, req AlphaSignalRequest) (map[string]any, error) {
	cfg, err := normalizeAlphaRequest(req)
	if err != nil {
		return nil, err
	}
	if cfg.Source == "feature" {
		return a.generateFeatureSignals(ctx, cfg)
	}
	table, anchor, asOfExpr, rankCol, peRankCol := resolveAlphaSource(cfg.Horizon)
	params := map[string]string{}
	whereParts := []string{fmt.Sprintf("r.%s = latest_anchor", anchor)}

	if cfg.Exchange != "" {
		whereParts = append(whereParts, "upper(r.exchange) = upper({exchange:String})")
		params["exchange"] = cfg.Exchange
	}
	if cfg.Currency != "" {
		whereParts = append(whereParts, "upper(r.currency) = upper({currency:String})")
		params["currency"] = cfg.Currency
	}
	if cfg.Sector != "" {
		whereParts = append(whereParts, "lower(r.sector) = lower({sector:String})")
		params["sector"] = cfg.Sector
	}

	primaryOrderLong, primaryOrderShort, factor, confidenceCol := resolveStrategyOrder(cfg.Strategy, rankCol, peRankCol)
	whereClause := strings.Join(whereParts, " AND ")
	signals, err := a.querySides(
		ctx,
		table,
		anchor,
		asOfExpr,
		whereClause,
		params,
		cfg.LongN,
		cfg.ShortN,
		primaryOrderLong,
		primaryOrderShort,
		factor,
		confidenceCol,
	)
	if err != nil {
		return nil, err
	}
	longCount, shortCount := countSignalsBySide(signals)

	inserted := 0
	if cfg.Persist && len(signals) > 0 {
		if err := a.persistSignals(ctx, signals); err != nil {
			return nil, err
		}
		inserted = len(signals)
	}

	return map[string]any{
		"source":    "clickhouse",
		"sourceMode": "factor_rank",
		"strategy":  cfg.Strategy,
		"horizon":   cfg.Horizon,
		"exchange":  cfg.Exchange,
		"currency":  cfg.Currency,
		"sector":    cfg.Sector,
		"count":     len(signals),
		"longCount": longCount,
		"shortCount": shortCount,
		"persisted": cfg.Persist,
		"inserted":  inserted,
		"rows":      signals,
	}, nil
}

func (a *AlphaEngine) generateFeatureSignals(ctx context.Context, cfg AlphaSignalRequest) (map[string]any, error) {
	qp := map[string]string{
		"feature_name": cfg.FeatureName,
		"exchange":     cfg.Exchange,
		"currency":     cfg.Currency,
	}
	if cfg.LongN > 0 {
		qp["long_limit"] = strconv.Itoa(cfg.LongN)
	}
	if cfg.ShortN > 0 {
		qp["short_limit"] = strconv.Itoa(cfg.ShortN)
	}
	filters := []string{
		"r.feature_name = {feature_name:String}",
		"({exchange:String} = '' OR upper(r.exchange) = upper({exchange:String}))",
		"({currency:String} = '' OR upper(r.currency) = upper({currency:String}))",
		"r.date = latest_date",
	}
	parts := make([]string, 0, 2)
	expected := 0
	if cfg.LongN > 0 {
		expected += cfg.LongN
		parts = append(parts, `SELECT
toString(latest_date) AS as_of,
toString(r.date) AS trade_date,
r.exchange AS exchange,
r.currency AS currency,
r.symbol AS symbol,
{feature_name:String} AS factor,
'LONG' AS signal,
1.0 AS confidence,
r.feature_value AS score,
'daily' AS horizon
FROM `+a.cfg.ClickHouseDatabase+`.feature_store AS r
WHERE `+strings.Join(filters, " AND ")+`
ORDER BY r.feature_value DESC, r.symbol ASC
LIMIT {long_limit:UInt32}`)
	}
	if cfg.ShortN > 0 {
		expected += cfg.ShortN
		parts = append(parts, `SELECT
toString(latest_date) AS as_of,
toString(r.date) AS trade_date,
r.exchange AS exchange,
r.currency AS currency,
r.symbol AS symbol,
{feature_name:String} AS factor,
'SHORT' AS signal,
1.0 AS confidence,
r.feature_value AS score,
'daily' AS horizon
FROM `+a.cfg.ClickHouseDatabase+`.feature_store AS r
WHERE `+strings.Join(filters, " AND ")+`
ORDER BY r.feature_value ASC, r.symbol ASC
LIMIT {short_limit:UInt32}`)
	}
	query := fmt.Sprintf(`WITH (
SELECT max(date) FROM %s.feature_store
WHERE feature_name = {feature_name:String}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
) AS latest_date
%s
FORMAT JSONEachRow`, a.cfg.ClickHouseDatabase, strings.Join(parts, "\nUNION ALL\n"))
	signals, err := a.queryClient.QueryJSONEachRow(ctx, query, qp, expected)
	if err != nil {
		return nil, err
	}
	longCount, shortCount := countSignalsBySide(signals)
	inserted := 0
	if cfg.Persist && len(signals) > 0 {
		if err := a.persistSignals(ctx, signals); err != nil {
			return nil, err
		}
		inserted = len(signals)
	}
	return map[string]any{
		"source":     "clickhouse",
		"sourceMode": "feature_store",
		"strategy":   cfg.FeatureName,
		"horizon":    "daily",
		"exchange":   cfg.Exchange,
		"currency":   cfg.Currency,
		"sector":     "",
		"count":      len(signals),
		"longCount":  longCount,
		"shortCount": shortCount,
		"persisted":  cfg.Persist,
		"inserted":   inserted,
		"rows":       signals,
	}, nil
}

func (a *AlphaEngine) querySides(
	ctx context.Context,
	table, anchor, asOfExpr, whereClause string,
	params map[string]string,
	longLimit, shortLimit int,
	longOrderExpr, shortOrderExpr, factor, confidenceCol string,
) ([]map[string]any, error) {
	if longLimit <= 0 && shortLimit <= 0 {
		return nil, nil
	}
	qp := cloneStringMap(params)
	qp["strategy"] = factor
	parts := make([]string, 0, 2)
	expected := 0
	if longLimit > 0 {
		qp["long_limit"] = strconv.Itoa(longLimit)
		expected += longLimit
		parts = append(parts, fmt.Sprintf(`SELECT
%s AS as_of,
toString(r.date) AS trade_date,
r.exchange AS exchange,
r.currency AS currency,
r.symbol AS symbol,
{strategy:String} AS factor,
'LONG' AS signal,
if(r.%s <= 1, 1.0, greatest(0.01, 1.0 - ((toFloat64(r.%s) - 1.0) / 1000.0))) AS confidence,
r.score AS score,
if('%s' = 'intraday', 'intraday', if('%s' = 'daily', 'daily', 'sector')) AS horizon
FROM %s.%s AS r
WHERE %s
ORDER BY %s
LIMIT {long_limit:UInt32}`, asOfExpr, confidenceCol, confidenceCol, tableHorizon(table), tableHorizon(table), a.cfg.ClickHouseDatabase, table, whereClause, longOrderExpr))
	}
	if shortLimit > 0 {
		qp["short_limit"] = strconv.Itoa(shortLimit)
		expected += shortLimit
		parts = append(parts, fmt.Sprintf(`SELECT
%s AS as_of,
toString(r.date) AS trade_date,
r.exchange AS exchange,
r.currency AS currency,
r.symbol AS symbol,
{strategy:String} AS factor,
'SHORT' AS signal,
if(r.%s <= 1, 1.0, greatest(0.01, 1.0 - ((toFloat64(r.%s) - 1.0) / 1000.0))) AS confidence,
r.score AS score,
if('%s' = 'intraday', 'intraday', if('%s' = 'daily', 'daily', 'sector')) AS horizon
FROM %s.%s AS r
WHERE %s
ORDER BY %s
LIMIT {short_limit:UInt32}`, asOfExpr, confidenceCol, confidenceCol, tableHorizon(table), tableHorizon(table), a.cfg.ClickHouseDatabase, table, whereClause, shortOrderExpr))
	}
	query := fmt.Sprintf(`WITH (SELECT max(%s) FROM %s.%s) AS latest_anchor
%s
FORMAT JSONEachRow`, anchor, a.cfg.ClickHouseDatabase, table, strings.Join(parts, "\nUNION ALL\n"))
	return a.queryClient.QueryJSONEachRow(ctx, query, qp, expected)
}

func (a *AlphaEngine) persistSignals(ctx context.Context, rows []map[string]any) error {
	if len(rows) == 0 {
		return nil
	}
	now := time.Now().UTC()
	lines := make([][]byte, 0, len(rows))
	for _, row := range rows {
		tradeDate := strings.TrimSpace(asString(row["trade_date"]))
		if tradeDate == "" {
			tradeDate = now.Format("2006-01-02")
		}
		payload := map[string]any{
			"signal_ts":    now.Format(time.RFC3339Nano),
			"trade_date":   tradeDate,
			"exchange":     strings.ToUpper(strings.TrimSpace(asString(row["exchange"]))),
			"currency":     strings.ToUpper(strings.TrimSpace(asString(row["currency"]))),
			"symbol":       strings.ToUpper(strings.TrimSpace(asString(row["symbol"]))),
			"strategy":     strings.ToLower(strings.TrimSpace(asString(row["factor"]))),
			"factor":       strings.ToLower(strings.TrimSpace(asString(row["factor"]))),
			"signal":       strings.ToUpper(strings.TrimSpace(asString(row["signal"]))),
			"confidence":   asFloat64OrZero(row["confidence"]),
			"score":        asFloat64OrZero(row["score"]),
			"horizon":      strings.ToLower(strings.TrimSpace(asString(row["horizon"]))),
			"metadata_json": map[string]any{
				"as_of": asString(row["as_of"]),
			},
			"ingested_at": now.Format(time.RFC3339Nano),
		}
		b, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		lines = append(lines, append(b, '\n'))
	}
	body := joinLines(lines)
	query := fmt.Sprintf("INSERT INTO %s.alpha_signals FORMAT JSONEachRow", a.cfg.ClickHouseDatabase)
	return a.queryClient.Execute(ctx, query, nil, body)
}

func normalizeAlphaRequest(req AlphaSignalRequest) (AlphaSignalRequest, error) {
	cfg := req
	cfg.Source = strings.ToLower(strings.TrimSpace(cfg.Source))
	if cfg.Source == "" {
		cfg.Source = "rank"
	}
	switch cfg.Source {
	case "rank", "feature":
	default:
		return AlphaSignalRequest{}, fmt.Errorf("invalid source: %s", cfg.Source)
	}
	cfg.FeatureName = strings.ToLower(strings.TrimSpace(cfg.FeatureName))
	if cfg.Source == "feature" {
		if cfg.FeatureName == "" {
			return AlphaSignalRequest{}, errors.New("feature_name is required when source=feature")
		}
		if !isSafeFactorName(cfg.FeatureName) {
			return AlphaSignalRequest{}, fmt.Errorf("invalid feature_name: %s", cfg.FeatureName)
		}
	}
	cfg.Strategy = strings.ToLower(strings.TrimSpace(cfg.Strategy))
	if cfg.Strategy == "" {
		cfg.Strategy = "momentum"
	}
	if cfg.Source != "feature" {
		switch cfg.Strategy {
		case "momentum", "quality", "value":
		default:
			return AlphaSignalRequest{}, fmt.Errorf("invalid strategy: %s", cfg.Strategy)
		}
	}
	cfg.Horizon = strings.ToLower(strings.TrimSpace(cfg.Horizon))
	if cfg.Horizon == "" {
		cfg.Horizon = "intraday"
	}
	if cfg.Source != "feature" {
		switch cfg.Horizon {
		case "intraday", "daily", "sector":
		default:
			return AlphaSignalRequest{}, fmt.Errorf("invalid horizon: %s", cfg.Horizon)
		}
	}
	cfg.Exchange = strings.ToUpper(strings.TrimSpace(cfg.Exchange))
	cfg.Currency = strings.ToUpper(strings.TrimSpace(cfg.Currency))
	cfg.Sector = strings.TrimSpace(cfg.Sector)
	if cfg.Source != "feature" && cfg.Horizon == "sector" && cfg.Sector == "" {
		return AlphaSignalRequest{}, errors.New("sector is required when horizon=sector")
	}
	if cfg.LongN <= 0 {
		cfg.LongN = 20
	}
	if cfg.ShortN <= 0 {
		cfg.ShortN = 20
	}
	if cfg.LongN > 500 {
		cfg.LongN = 500
	}
	if cfg.ShortN > 500 {
		cfg.ShortN = 500
	}
	return cfg, nil
}

func isSafeFactorName(s string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return false
	}
	return true
}

func resolveAlphaSource(horizon string) (table, anchor, asOfExpr, rankCol, peRankCol string) {
	switch horizon {
	case "daily":
		return "factor_rank_daily", "date", "toString(r.date)", "roe_rank", "pe_rank"
	case "sector":
		return "factor_rank_sector", "date", "toString(r.date)", "sector_roe_rank", "sector_pe_rank"
	default:
		return "factor_rank_intraday", "bucket", "toString(r.bucket)", "roe_rank", "pe_rank"
	}
}

func resolveStrategyOrder(strategy, rankCol, peRankCol string) (string, string, string, string) {
	switch strategy {
	case "quality":
		return fmt.Sprintf("%s ASC, score DESC, symbol ASC", rankCol), fmt.Sprintf("%s DESC, score ASC, symbol ASC", rankCol), "quality", rankCol
	case "value":
		return fmt.Sprintf("%s ASC, score DESC, symbol ASC", peRankCol), fmt.Sprintf("%s DESC, score ASC, symbol ASC", peRankCol), "value", peRankCol
	default:
		return "score DESC, symbol ASC", "score ASC, symbol ASC", "momentum", rankCol
	}
}

func tableHorizon(table string) string {
	switch table {
	case "factor_rank_daily":
		return "daily"
	case "factor_rank_sector":
		return "sector"
	default:
		return "intraday"
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func joinLines(lines [][]byte) []byte {
	total := 0
	for _, l := range lines {
		total += len(l)
	}
	out := make([]byte, 0, total)
	for _, l := range lines {
		out = append(out, l...)
	}
	return out
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []byte:
		return strings.TrimSpace(string(x))
	default:
		return strings.TrimSpace(fmt.Sprintf("%v", v))
	}
}

func asFloat64OrZero(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case float32:
		return float64(x)
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(x), 64)
		if err == nil {
			return f
		}
	}
	return 0
}

func countSignalsBySide(rows []map[string]any) (longCount, shortCount int) {
	for _, row := range rows {
		switch strings.ToUpper(strings.TrimSpace(asString(row["signal"]))) {
		case "LONG":
			longCount++
		case "SHORT":
			shortCount++
		}
	}
	return longCount, shortCount
}
