package featurestoreengine

import (
	"context"
	"errors"
	"fmt"
	"marketlens/data/storage"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type FeatureStoreConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type FeatureDefinition struct {
	FeatureName    string `json:"feature_name"`
	Expression     string `json:"expression"`
	Frequency      string `json:"frequency"`
	Category       string `json:"category"`
	SourceTable    string `json:"source_table"`
	Enabled        bool   `json:"enabled"`
	LookbackWindow int    `json:"lookback_window"`
}

type FeatureComputeRequest struct {
	FeatureName string
	FromDate    string
	ToDate      string
	Exchange    string
	Currency    string
	Incremental bool
	OverlapDays int
}

type FeatureQueryRequest struct {
	Features string
	Symbols  string
	FromDate string
	ToDate   string
	Exchange string
	Currency string
	Limit    int
}

type FeatureStoreEngine struct {
	cfg         FeatureStoreConfig
	queryClient *storage.ClickHouseQueryClient
}

func NewFeatureStoreEngineWithConfig(cfg FeatureStoreConfig) *FeatureStoreEngine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		20*time.Second,
	)
	return &FeatureStoreEngine{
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

func (f *FeatureStoreEngine) UpsertDefinition(ctx context.Context, def FeatureDefinition) (map[string]any, error) {
	cfg, err := normalizeFeatureDefinition(def)
	if err != nil {
		return nil, err
	}
	if err := validateFeatureExpression(cfg.Expression); err != nil {
		return nil, err
	}
	q := fmt.Sprintf(`INSERT INTO %s.feature_definitions
(
feature_name, expression, frequency, category, source_table, enabled, lookback_window, created_at, updated_at
)
VALUES
(
{feature_name:String}, {expression:String}, {frequency:String}, {category:String}, {source_table:String},
{enabled:UInt8}, {lookback_window:UInt16}, now(), now()
)`, f.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name":    cfg.FeatureName,
		"expression":      cfg.Expression,
		"frequency":       cfg.Frequency,
		"category":        cfg.Category,
		"source_table":    cfg.SourceTable,
		"enabled":         boolToUInt8(cfg.Enabled),
		"lookback_window": strconv.Itoa(cfg.LookbackWindow),
	}
	if err := f.queryClient.Execute(ctx, q, params, nil); err != nil {
		return nil, err
	}
	return map[string]any{
		"source":       "clickhouse",
		"status":       "upserted",
		"feature_name": cfg.FeatureName,
		"definition":   cfg,
	}, nil
}

func (f *FeatureStoreEngine) ListDefinitions(ctx context.Context, enabledOnly bool) (map[string]any, error) {
	where := "1=1"
	if enabledOnly {
		where = "enabled = 1"
	}
	q := fmt.Sprintf(`SELECT
feature_name,
expression,
frequency,
category,
source_table,
enabled,
lookback_window,
toString(created_at) AS created_at,
toString(updated_at) AS updated_at
FROM %s.feature_definitions
WHERE %s
ORDER BY updated_at DESC, feature_name ASC
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase, where)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, nil, 256)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source":      "clickhouse",
		"enabledOnly": enabledOnly,
		"count":       len(rows),
		"rows":        rows,
	}, nil
}

func (f *FeatureStoreEngine) ComputeFeature(ctx context.Context, req FeatureComputeRequest) (map[string]any, error) {
	featureName := strings.ToLower(strings.TrimSpace(req.FeatureName))
	if featureName == "" {
		return f.computeAllEnabled(ctx, req)
	}
	def, err := f.loadDefinition(ctx, featureName)
	if err != nil {
		return nil, err
	}
	fromDate, toDate, err := resolveFeatureRange(req.FromDate, req.ToDate, def.LookbackWindow)
	if err != nil {
		return nil, err
	}
	exchange := strings.ToUpper(strings.TrimSpace(req.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	if req.Incremental && strings.TrimSpace(req.FromDate) == "" {
		incrementalFrom, ok, incErr := f.resolveIncrementalFromDate(ctx, featureName, exchange, currency, req.OverlapDays)
		if incErr != nil {
			return nil, incErr
		}
		if ok {
			fromDate = incrementalFrom
		}
	}

	deleteQ := fmt.Sprintf(`ALTER TABLE %s.feature_store DELETE
WHERE feature_name = {feature_name:String}
AND date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))`, f.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": featureName,
		"from_date":    fromDate,
		"to_date":      toDate,
		"exchange":     exchange,
		"currency":     currency,
	}
	if err := f.queryClient.Execute(ctx, deleteQ, params, nil); err != nil {
		return nil, err
	}

	sourceDateExpr, sourceTSExpr, err := sourceDateAndTSExpr(def.SourceTable)
	if err != nil {
		return nil, err
	}
	compiledExpr, err := rewriteTimeSeriesOperators(def.Expression, sourceDateExpr)
	if err != nil {
		return nil, err
	}
	insertQ := fmt.Sprintf(`INSERT INTO %s.feature_store
(exchange, currency, symbol, date, feature_name, feature_value, ts, ingested_at)
SELECT
exchange,
currency,
	symbol,
	%s AS date,
	{feature_name:String} AS feature_name,
	toFloat64(%s) AS feature_value,
%s AS ts,
now() AS ingested_at
FROM %s.%s
	WHERE %s >= {from_date:Date}
AND %s <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
AND isFinite(toFloat64(%s))`, f.cfg.ClickHouseDatabase, sourceDateExpr, compiledExpr, sourceTSExpr, f.cfg.ClickHouseDatabase, def.SourceTable, sourceDateExpr, sourceDateExpr, compiledExpr)
	if err := f.queryClient.Execute(ctx, insertQ, params, nil); err != nil {
		return nil, err
	}

	countQ := fmt.Sprintf(`SELECT
count() AS rows,
toString(min(date)) AS min_date,
toString(max(date)) AS max_date
FROM %s.feature_store
WHERE feature_name = {feature_name:String}
AND date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	countRows, err := f.queryClient.QueryJSONEachRow(ctx, countQ, params, 1)
	if err != nil {
		return nil, err
	}
	summary := map[string]any{"rows": 0, "min_date": "", "max_date": ""}
	if len(countRows) > 0 {
		summary = countRows[0]
	}
	return map[string]any{
		"source":       "clickhouse",
		"status":       "computed",
		"feature_name": featureName,
		"from_date":    fromDate,
		"to_date":      toDate,
		"exchange":     exchange,
		"currency":     currency,
		"incremental":  req.Incremental,
		"summary":      summary,
	}, nil
}

func (f *FeatureStoreEngine) computeAllEnabled(ctx context.Context, req FeatureComputeRequest) (map[string]any, error) {
	q := fmt.Sprintf(`SELECT feature_name
FROM %s.feature_definitions
WHERE enabled = 1
ORDER BY updated_at DESC, feature_name ASC
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, nil, 256)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("no enabled feature definitions found")
	}
	results := make([]map[string]any, 0, len(rows))
	failed := 0
	for _, row := range rows {
		name := strings.ToLower(strings.TrimSpace(asString(row["feature_name"])))
		if name == "" {
			continue
		}
		out, runErr := f.ComputeFeature(ctx, FeatureComputeRequest{
			FeatureName: name,
			FromDate:    req.FromDate,
			ToDate:      req.ToDate,
			Exchange:    req.Exchange,
			Currency:    req.Currency,
			Incremental: req.Incremental,
			OverlapDays: req.OverlapDays,
		})
		if runErr != nil {
			failed++
			results = append(results, map[string]any{
				"feature_name": name,
				"status":       "failed",
				"error":        runErr.Error(),
			})
			continue
		}
		results = append(results, map[string]any{
			"feature_name": name,
			"status":       "computed",
			"result":       out,
		})
	}
	return map[string]any{
		"source":  "clickhouse",
		"mode":    "batch",
		"count":   len(results),
		"failed":  failed,
		"results": results,
	}, nil
}

func (f *FeatureStoreEngine) QueryFeatures(ctx context.Context, req FeatureQueryRequest) (map[string]any, error) {
	features := normalizeList(req.Features, false)
	if len(features) == 0 {
		return nil, errors.New("features is required")
	}
	symbols := normalizeList(req.Symbols, true)
	if len(symbols) == 0 {
		return nil, errors.New("symbols is required")
	}
	fromDate, toDate, err := resolveFeatureRange(req.FromDate, req.ToDate, 252)
	if err != nil {
		return nil, err
	}
	exchange := strings.ToUpper(strings.TrimSpace(req.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	limit := req.Limit
	if limit <= 0 {
		limit = 1000
	}
	if limit > 50000 {
		limit = 50000
	}

	featureExpr, featureParams := buildParamList(features, "f")
	symbolExpr, symbolParams := buildParamList(symbols, "s")
	params := map[string]string{
		"from_date": fromDate,
		"to_date":   toDate,
		"exchange":  exchange,
		"currency":  currency,
		"limit":     strconv.Itoa(limit),
	}
	for k, v := range featureParams {
		params[k] = v
	}
	for k, v := range symbolParams {
		params[k] = v
	}
	query := fmt.Sprintf(`SELECT
exchange,
currency,
symbol,
toString(date) AS date,
feature_name,
feature_value
FROM %s.feature_store
PREWHERE symbol IN (%s)
AND feature_name IN (%s)
WHERE date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
ORDER BY date ASC, symbol ASC, feature_name ASC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase, symbolExpr, featureExpr)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, query, params, limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source":    "clickhouse",
		"features":  features,
		"symbols":   symbols,
		"exchange":  exchange,
		"currency":  currency,
		"from_date": fromDate,
		"to_date":   toDate,
		"count":     len(rows),
		"rows":      rows,
	}, nil
}

func (f *FeatureStoreEngine) loadDefinition(ctx context.Context, featureName string) (FeatureDefinition, error) {
	q := fmt.Sprintf(`SELECT
feature_name,
expression,
frequency,
category,
source_table,
enabled,
lookback_window
FROM %s.feature_definitions
WHERE feature_name = {feature_name:String}
AND enabled = 1
ORDER BY updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, map[string]string{"feature_name": featureName}, 1)
	if err != nil {
		return FeatureDefinition{}, err
	}
	if len(rows) == 0 {
		return FeatureDefinition{}, fmt.Errorf("enabled feature definition not found: %s", featureName)
	}
	row := rows[0]
	return normalizeFeatureDefinition(FeatureDefinition{
		FeatureName:    asString(row["feature_name"]),
		Expression:     asString(row["expression"]),
		Frequency:      asString(row["frequency"]),
		Category:       asString(row["category"]),
		SourceTable:    asString(row["source_table"]),
		Enabled:        asBool(asString(row["enabled"])),
		LookbackWindow: asInt(asString(row["lookback_window"]), 252),
	})
}

func normalizeFeatureDefinition(def FeatureDefinition) (FeatureDefinition, error) {
	cfg := def
	cfg.FeatureName = strings.ToLower(strings.TrimSpace(cfg.FeatureName))
	if cfg.FeatureName == "" {
		return FeatureDefinition{}, errors.New("feature_name is required")
	}
	if !isSafeName(cfg.FeatureName) {
		return FeatureDefinition{}, errors.New("invalid feature_name")
	}
	cfg.Expression = strings.TrimSpace(cfg.Expression)
	if cfg.Expression == "" {
		return FeatureDefinition{}, errors.New("expression is required")
	}
	cfg.Frequency = strings.ToLower(strings.TrimSpace(cfg.Frequency))
	if cfg.Frequency == "" {
		cfg.Frequency = "daily"
	}
	if cfg.Frequency != "daily" {
		return FeatureDefinition{}, fmt.Errorf("unsupported frequency: %s", cfg.Frequency)
	}
	cfg.SourceTable = strings.ToLower(strings.TrimSpace(cfg.SourceTable))
	if cfg.SourceTable == "" {
		cfg.SourceTable = "factor_snapshot"
	}
	if cfg.SourceTable != "factor_snapshot" && cfg.SourceTable != "feature_store" && cfg.SourceTable != "factor_timeseries" {
		return FeatureDefinition{}, fmt.Errorf("unsupported source_table: %s", cfg.SourceTable)
	}
	cfg.Category = strings.ToLower(strings.TrimSpace(cfg.Category))
	if cfg.Category == "" {
		cfg.Category = "derived"
	}
	if cfg.LookbackWindow <= 0 {
		cfg.LookbackWindow = 252
	}
	if cfg.LookbackWindow > 5000 {
		cfg.LookbackWindow = 5000
	}
	return cfg, nil
}

var featureIdentRegexp = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)
var mean20Regexp = regexp.MustCompile(`(?i)mean_20d\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)`)
var vol30Regexp = regexp.MustCompile(`(?i)vol_30d\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*\)`)

func validateFeatureExpression(expr string) error {
	raw := strings.TrimSpace(expr)
	if raw == "" {
		return errors.New("expression is required")
	}
	l := strings.ToLower(raw)
	forbidden := []string{";", "--", "/*", "*/", "'", "\"", " select ", " from ", " insert ", " delete ", " drop ", " alter ", " union ", " join "}
	for _, s := range forbidden {
		if strings.Contains(" "+l+" ", s) {
			return errors.New("expression contains forbidden SQL snippet")
		}
	}
	if !isSafeExprChars(raw) {
		return errors.New("expression contains unsupported characters")
	}
	allowedCols := allowedFeatureColumns()
	allowedFuncs := map[string]struct{}{
		"log": {}, "ln": {}, "exp": {}, "abs": {}, "sqrt": {}, "pow": {}, "greatest": {}, "least": {}, "ifnull": {}, "nullif": {}, "mean_20d": {}, "vol_30d": {},
	}
	for _, token := range featureIdentRegexp.FindAllString(raw, -1) {
		x := strings.ToLower(strings.TrimSpace(token))
		if _, ok := allowedCols[x]; ok {
			continue
		}
		if _, ok := allowedFuncs[x]; ok {
			continue
		}
		if x == "e" {
			continue
		}
		if _, err := strconv.ParseFloat(x, 64); err == nil {
			continue
		}
		return fmt.Errorf("expression identifier is not allowlisted: %s", token)
	}
	return nil
}

func resolveFeatureRange(rawFrom, rawTo string, lookback int) (string, string, error) {
	now := time.Now().UTC()
	to := strings.TrimSpace(rawTo)
	if to == "" {
		to = now.Format("2006-01-02")
	}
	if _, err := time.Parse("2006-01-02", to); err != nil {
		return "", "", errors.New("to_date must be YYYY-MM-DD")
	}
	from := strings.TrimSpace(rawFrom)
	if from == "" {
		if lookback <= 0 {
			lookback = 252
		}
		from = now.AddDate(0, 0, -lookback).Format("2006-01-02")
	}
	if _, err := time.Parse("2006-01-02", from); err != nil {
		return "", "", errors.New("from_date must be YYYY-MM-DD")
	}
	return from, to, nil
}

func (f *FeatureStoreEngine) resolveIncrementalFromDate(ctx context.Context, featureName, exchange, currency string, overlapDays int) (string, bool, error) {
	if overlapDays <= 0 {
		overlapDays = 2
	}
	q := fmt.Sprintf(`SELECT toString(max(date)) AS max_date
FROM %s.feature_store
WHERE feature_name = {feature_name:String}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	params := map[string]string{
		"feature_name": featureName,
		"exchange":     exchange,
		"currency":     currency,
	}
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, params, 1)
	if err != nil {
		return "", false, err
	}
	if len(rows) == 0 {
		return "", false, nil
	}
	maxDate := strings.TrimSpace(asString(rows[0]["max_date"]))
	if maxDate == "" {
		return "", false, nil
	}
	t, err := time.Parse("2006-01-02", maxDate)
	if err != nil {
		return "", false, nil
	}
	from := t.AddDate(0, 0, -overlapDays).Format("2006-01-02")
	return from, true, nil
}

func sourceDateAndTSExpr(sourceTable string) (string, string, error) {
	switch strings.ToLower(strings.TrimSpace(sourceTable)) {
	case "factor_snapshot", "feature_store":
		return "date", "toDateTime(date)", nil
	case "factor_timeseries":
		return "toDate(ts)", "ts", nil
	default:
		return "", "", fmt.Errorf("unsupported source_table: %s", sourceTable)
	}
}

func rewriteTimeSeriesOperators(expr, orderExpr string) (string, error) {
	out := strings.TrimSpace(expr)
	if out == "" {
		return "", errors.New("expression is required")
	}
	if strings.TrimSpace(orderExpr) == "" {
		orderExpr = "date"
	}

	replaceWindow := func(input string, re *regexp.Regexp, aggExpr func(col string) string) (string, error) {
		replErr := error(nil)
		replaced := re.ReplaceAllStringFunc(input, func(raw string) string {
			m := re.FindStringSubmatch(raw)
			if len(m) < 2 {
				replErr = errors.New("invalid time-series operator format")
				return raw
			}
			col := strings.ToLower(strings.TrimSpace(m[1]))
			if _, ok := allowedFeatureColumns()[col]; !ok {
				replErr = fmt.Errorf("time-series operator uses unsupported column: %s", col)
				return raw
			}
			return aggExpr(col)
		})
		if replErr != nil {
			return "", replErr
		}
		return replaced, nil
	}

	var err error
	out, err = replaceWindow(out, mean20Regexp, func(col string) string {
		return fmt.Sprintf(
			"avg(ifNull(%s,0)) OVER (PARTITION BY exchange, currency, symbol ORDER BY %s ROWS BETWEEN 19 PRECEDING AND CURRENT ROW)",
			col,
			orderExpr,
		)
	})
	if err != nil {
		return "", err
	}
	out, err = replaceWindow(out, vol30Regexp, func(col string) string {
		return fmt.Sprintf(
			"ifNull(stddevSamp(ifNull(%s,0)) OVER (PARTITION BY exchange, currency, symbol ORDER BY %s ROWS BETWEEN 29 PRECEDING AND CURRENT ROW),0)",
			col,
			orderExpr,
		)
	})
	if err != nil {
		return "", err
	}
	return out, nil
}

func allowedFeatureColumns() map[string]struct{} {
	return map[string]struct{}{
		"pe": {}, "pb": {}, "roe": {}, "price": {}, "market_cap": {}, "debt_to_equity": {}, "profit_margin": {}, "revenue_growth": {}, "earnings_momentum": {},
	}
}

func normalizeList(raw string, upper bool) []string {
	parts := strings.Split(strings.TrimSpace(raw), ",")
	out := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, p := range parts {
		x := strings.TrimSpace(p)
		if upper {
			x = strings.ToUpper(x)
		} else {
			x = strings.ToLower(x)
		}
		if x == "" || !isSafeName(strings.ReplaceAll(strings.ToLower(x), ":", "_")) {
			continue
		}
		if _, ok := seen[x]; ok {
			continue
		}
		seen[x] = struct{}{}
		out = append(out, x)
	}
	return out
}

func buildParamList(items []string, prefix string) (string, map[string]string) {
	params := make(map[string]string, len(items))
	clauses := make([]string, 0, len(items))
	for i, v := range items {
		k := fmt.Sprintf("%s%d", prefix, i)
		clauses = append(clauses, fmt.Sprintf("{%s:String}", k))
		params[k] = v
	}
	return strings.Join(clauses, ", "), params
}

func isSafeName(s string) bool {
	if strings.TrimSpace(s) == "" {
		return false
	}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == ':' || r == '.' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func isSafeExprChars(s string) bool {
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case ' ', '_', '+', '-', '*', '/', '(', ')', '.', ',', '<', '>', '=', '!', '%':
			continue
		default:
			return false
		}
	}
	return true
}

func boolToUInt8(v bool) string {
	if v {
		return "1"
	}
	return "0"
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

func asBool(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true":
		return true
	default:
		return false
	}
}

func asInt(v string, fallback int) int {
	i, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return i
}
