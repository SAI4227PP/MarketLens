package factorlibengine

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

type FactorLibraryConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type FactorDefinition struct {
	FactorName     string `json:"factor_name"`
	Formula        string `json:"formula"`
	Frequency      string `json:"frequency"`
	Category       string `json:"category"`
	SourceTable    string `json:"source_table"`
	Enabled        bool   `json:"enabled"`
	Normalize      bool   `json:"normalize"`
	Neutralize     string `json:"neutralize"`
	LookbackWindow int    `json:"lookback_window"`
}

type FactorComputeRequest struct {
	FactorName string
	FromDate   string
	ToDate     string
	Exchange   string
	Currency   string
}

type FactorLibraryEngine struct {
	cfg         FactorLibraryConfig
	queryClient *storage.ClickHouseQueryClient
}

func NewFactorLibraryEngineWithConfig(cfg FactorLibraryConfig) *FactorLibraryEngine {
	cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.RequestTimeout = storage.ResolveClickHouseDefaults(
		cfg.ClickHouseEndpoint,
		cfg.ClickHouseDatabase,
		cfg.RequestTimeout,
		20*time.Second,
	)
	return &FactorLibraryEngine{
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

func (f *FactorLibraryEngine) UpsertDefinition(ctx context.Context, def FactorDefinition) (map[string]any, error) {
	cfg, err := normalizeDefinition(def)
	if err != nil {
		return nil, err
	}
	if err := validateFormula(cfg.Formula); err != nil {
		return nil, err
	}
	if err := f.queryClient.Execute(ctx, fmt.Sprintf(`ALTER TABLE %s.factor_definitions DELETE
WHERE factor_name = {factor_name:String}`, f.cfg.ClickHouseDatabase), map[string]string{
		"factor_name": cfg.FactorName,
	}, nil); err != nil {
		return nil, err
	}
	q := fmt.Sprintf(`INSERT INTO %s.factor_definitions
(
factor_name, formula, frequency, category, source_table, enabled, normalize, neutralize, lookback_window, created_at, updated_at
)
VALUES
(
{factor_name:String}, {formula:String}, {frequency:String}, {category:String}, {source_table:String},
{enabled:UInt8}, {normalize:UInt8}, {neutralize:String}, {lookback_window:UInt16}, now(), now()
)`, f.cfg.ClickHouseDatabase)
	params := map[string]string{
		"factor_name":     cfg.FactorName,
		"formula":         cfg.Formula,
		"frequency":       cfg.Frequency,
		"category":        cfg.Category,
		"source_table":    cfg.SourceTable,
		"enabled":         boolToCHUInt8(cfg.Enabled),
		"normalize":       boolToCHUInt8(cfg.Normalize),
		"neutralize":      cfg.Neutralize,
		"lookback_window": strconv.Itoa(cfg.LookbackWindow),
	}
	if err := f.queryClient.Execute(ctx, q, params, nil); err != nil {
		return nil, err
	}
	return map[string]any{
		"source":      "clickhouse",
		"status":      "upserted",
		"factor_name": cfg.FactorName,
		"definition":  cfg,
	}, nil
}

func (f *FactorLibraryEngine) ListDefinitions(ctx context.Context, enabledOnly bool) (map[string]any, error) {
	where := "1=1"
	params := map[string]string{}
	if enabledOnly {
		where = "enabled = 1"
	}
	q := fmt.Sprintf(`SELECT
factor_name,
formula,
frequency,
category,
source_table,
enabled,
normalize,
neutralize,
lookback_window,
toString(created_at) AS created_at,
toString(updated_at) AS updated_at
FROM %s.factor_definitions
FINAL
WHERE %s
ORDER BY updated_at DESC, factor_name ASC
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase, where)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, params, 256)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source":      "clickhouse",
		"count":       len(rows),
		"enabledOnly": enabledOnly,
		"rows":        rows,
	}, nil
}

func (f *FactorLibraryEngine) ComputeFactor(ctx context.Context, req FactorComputeRequest) (map[string]any, error) {
	factorName := strings.ToLower(strings.TrimSpace(req.FactorName))
	if factorName == "" {
		return f.computeAllEnabled(ctx, req)
	}
	def, err := f.loadEnabledDefinition(ctx, factorName)
	if err != nil {
		return nil, err
	}
	fromDate, toDate, err := resolveComputeRange(req.FromDate, req.ToDate, def.LookbackWindow)
	if err != nil {
		return nil, err
	}
	exchange := strings.ToUpper(strings.TrimSpace(req.Exchange))
	currency := strings.ToUpper(strings.TrimSpace(req.Currency))
	baseFormula := strings.TrimSpace(def.Formula)

	if err := f.queryClient.Execute(ctx, fmt.Sprintf(`ALTER TABLE %s.factor_rank_snapshot DELETE
WHERE factor_name = {factor_name:String}
AND date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))`, f.cfg.ClickHouseDatabase), map[string]string{
		"factor_name": factorName,
		"from_date":   fromDate,
		"to_date":     toDate,
		"exchange":    exchange,
		"currency":    currency,
	}, nil); err != nil {
		return nil, err
	}

	if err := f.queryClient.Execute(ctx, fmt.Sprintf(`ALTER TABLE %s.factor_library_values DELETE
WHERE factor_name = {factor_name:String}
AND date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))`, f.cfg.ClickHouseDatabase), map[string]string{
		"factor_name": factorName,
		"from_date":   fromDate,
		"to_date":     toDate,
		"exchange":    exchange,
		"currency":    currency,
	}, nil); err != nil {
		return nil, err
	}

	insertValues := fmt.Sprintf(`INSERT INTO %s.factor_library_values
(exchange, currency, symbol, date, factor_name, factor_value, normalized_value, neutralized_value, ingested_at)
WITH raw AS (
	SELECT
		exchange,
		currency,
		symbol,
		date,
		ifNull(sector, 'unknown') AS sector,
		market_cap,
		toFloat64(%s) AS factor_value
	FROM %s.%s
	WHERE date >= {from_date:Date}
	AND date <= {to_date:Date}
	AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
	AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
), adjusted AS (
	SELECT
		exchange,
		currency,
		symbol,
		date,
		sector,
		market_cap,
		factor_value,
		if(
			{normalize:UInt8} = 1,
			ifNull(
				(factor_value - avg(factor_value) OVER (PARTITION BY exchange, currency, date)) /
				nullIf(stddevSamp(factor_value) OVER (PARTITION BY exchange, currency, date), 0),
				0
			),
			NULL
		) AS normalized_value,
		if(
			{neutralize:String} = 'sector',
			factor_value - avg(factor_value) OVER (PARTITION BY exchange, currency, date, sector),
			factor_value
		) AS neutralized_value
	FROM raw
	WHERE isFinite(factor_value)
)
SELECT
exchange,
currency,
symbol,
date,
{factor_name:String} AS factor_name,
factor_value,
normalized_value,
neutralized_value,
now() AS ingested_at
FROM adjusted`, f.cfg.ClickHouseDatabase, baseFormula, f.cfg.ClickHouseDatabase, def.SourceTable)

	params := map[string]string{
		"factor_name": factorName,
		"from_date":   fromDate,
		"to_date":     toDate,
		"exchange":    exchange,
		"currency":    currency,
		"normalize":   boolToCHUInt8(def.Normalize),
		"neutralize":  def.Neutralize,
	}
	if err := f.queryClient.Execute(ctx, insertValues, params, nil); err != nil {
		return nil, err
	}

	insertRanks := fmt.Sprintf(`INSERT INTO %s.factor_rank_snapshot
(exchange, currency, date, symbol, factor_name, factor_value, factor_rank, market_cap, forward_return_1d, forward_return_5d, forward_return_21d, ingested_at)
SELECT
v.exchange,
v.currency,
v.date,
v.symbol,
v.factor_name,
if({normalize:UInt8}=1 AND v.normalized_value IS NOT NULL, v.normalized_value, v.neutralized_value) AS rank_value,
toUInt32(row_number() OVER (
	PARTITION BY v.exchange, v.currency, v.date, v.factor_name
	ORDER BY if({normalize:UInt8}=1 AND v.normalized_value IS NOT NULL, v.normalized_value, v.neutralized_value) DESC, v.symbol ASC
)) AS factor_rank,
ifNull(fs.market_cap, 0) AS market_cap,
NULL AS forward_return_1d,
NULL AS forward_return_5d,
NULL AS forward_return_21d,
now() AS ingested_at
FROM %s.factor_library_values AS v
ANY LEFT JOIN %s.factor_snapshot AS fs
ON fs.exchange = v.exchange
AND fs.currency = v.currency
AND fs.symbol = v.symbol
AND fs.date = v.date
WHERE v.factor_name = {factor_name:String}
AND v.date >= {from_date:Date}
AND v.date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(v.exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(v.currency) = upper({currency:String}))`, f.cfg.ClickHouseDatabase, f.cfg.ClickHouseDatabase, f.cfg.ClickHouseDatabase)
	if err := f.queryClient.Execute(ctx, insertRanks, params, nil); err != nil {
		return nil, err
	}

	countQuery := fmt.Sprintf(`SELECT
count() AS rows,
toString(min(date)) AS min_date,
toString(max(date)) AS max_date
FROM %s.factor_library_values
WHERE factor_name = {factor_name:String}
AND date >= {from_date:Date}
AND date <= {to_date:Date}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	countRows, err := f.queryClient.QueryJSONEachRow(ctx, countQuery, params, 1)
	if err != nil {
		return nil, err
	}
	summary := map[string]any{
		"rows":     0,
		"min_date": "",
		"max_date": "",
	}
	if len(countRows) > 0 {
		summary = countRows[0]
	}
	return map[string]any{
		"source":      "clickhouse",
		"status":      "computed",
		"factor_name": factorName,
		"from_date":   fromDate,
		"to_date":     toDate,
		"exchange":    exchange,
		"currency":    currency,
		"summary":     summary,
	}, nil
}

func (f *FactorLibraryEngine) computeAllEnabled(ctx context.Context, req FactorComputeRequest) (map[string]any, error) {
	q := fmt.Sprintf(`SELECT factor_name
FROM %s.factor_definitions
FINAL
WHERE enabled = 1
ORDER BY updated_at DESC, factor_name ASC
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, nil, 256)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, errors.New("no enabled factor definitions found")
	}
	results := make([]map[string]any, 0, len(rows))
	failed := 0
	for _, row := range rows {
		name := strings.ToLower(strings.TrimSpace(asString(row["factor_name"])))
		if name == "" {
			continue
		}
		out, runErr := f.ComputeFactor(ctx, FactorComputeRequest{
			FactorName: name,
			FromDate:   req.FromDate,
			ToDate:     req.ToDate,
			Exchange:   req.Exchange,
			Currency:   req.Currency,
		})
		if runErr != nil {
			failed++
			results = append(results, map[string]any{
				"factor_name": name,
				"status":      "failed",
				"error":       runErr.Error(),
			})
			continue
		}
		results = append(results, map[string]any{
			"factor_name": name,
			"status":      "computed",
			"result":      out,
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

func (f *FactorLibraryEngine) loadEnabledDefinition(ctx context.Context, factorName string) (FactorDefinition, error) {
	q := fmt.Sprintf(`SELECT
factor_name,
formula,
frequency,
category,
source_table,
enabled,
normalize,
neutralize,
lookback_window
FROM %s.factor_definitions
FINAL
WHERE factor_name = {factor_name:String}
AND enabled = 1
ORDER BY updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, f.cfg.ClickHouseDatabase)
	rows, err := f.queryClient.QueryJSONEachRow(ctx, q, map[string]string{"factor_name": factorName}, 1)
	if err != nil {
		return FactorDefinition{}, err
	}
	if len(rows) == 0 {
		return FactorDefinition{}, fmt.Errorf("enabled factor definition not found: %s", factorName)
	}
	row := rows[0]
	def := FactorDefinition{
		FactorName:     strings.ToLower(strings.TrimSpace(asString(row["factor_name"]))),
		Formula:        strings.TrimSpace(asString(row["formula"])),
		Frequency:      strings.ToLower(strings.TrimSpace(asString(row["frequency"]))),
		Category:       strings.ToLower(strings.TrimSpace(asString(row["category"]))),
		SourceTable:    strings.ToLower(strings.TrimSpace(asString(row["source_table"]))),
		Enabled:        asBool(row["enabled"]),
		Normalize:      asBool(row["normalize"]),
		Neutralize:     strings.ToLower(strings.TrimSpace(asString(row["neutralize"]))),
		LookbackWindow: asInt(row["lookback_window"], 252),
	}
	return normalizeDefinition(def)
}

func normalizeDefinition(def FactorDefinition) (FactorDefinition, error) {
	cfg := def
	cfg.FactorName = strings.ToLower(strings.TrimSpace(cfg.FactorName))
	if cfg.FactorName == "" {
		return FactorDefinition{}, errors.New("factor_name is required")
	}
	if !isSafeFactorName(cfg.FactorName) {
		return FactorDefinition{}, errors.New("invalid factor_name")
	}
	cfg.Formula = strings.TrimSpace(cfg.Formula)
	if cfg.Formula == "" {
		return FactorDefinition{}, errors.New("formula is required")
	}
	cfg.Frequency = strings.ToLower(strings.TrimSpace(cfg.Frequency))
	if cfg.Frequency == "" {
		cfg.Frequency = "daily"
	}
	if cfg.Frequency != "daily" {
		return FactorDefinition{}, fmt.Errorf("unsupported frequency: %s", cfg.Frequency)
	}
	cfg.SourceTable = strings.ToLower(strings.TrimSpace(cfg.SourceTable))
	if cfg.SourceTable == "" {
		cfg.SourceTable = "factor_snapshot"
	}
	if cfg.SourceTable != "factor_snapshot" {
		return FactorDefinition{}, fmt.Errorf("unsupported source_table: %s", cfg.SourceTable)
	}
	cfg.Category = strings.ToLower(strings.TrimSpace(cfg.Category))
	if cfg.Category == "" {
		cfg.Category = "custom"
	}
	cfg.Neutralize = strings.ToLower(strings.TrimSpace(cfg.Neutralize))
	if cfg.Neutralize == "" {
		cfg.Neutralize = "none"
	}
	switch cfg.Neutralize {
	case "none", "sector":
	default:
		return FactorDefinition{}, fmt.Errorf("unsupported neutralize mode: %s", cfg.Neutralize)
	}
	if cfg.LookbackWindow <= 0 {
		cfg.LookbackWindow = 252
	}
	if cfg.LookbackWindow > 5000 {
		cfg.LookbackWindow = 5000
	}
	return cfg, nil
}

var identifierRegexp = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)

func validateFormula(formula string) error {
	raw := strings.TrimSpace(formula)
	if raw == "" {
		return errors.New("formula is required")
	}
	lower := strings.ToLower(raw)
	forbiddenSnippets := []string{";", "--", "/*", "*/", "'", "\"", " select ", " from ", " insert ", " delete ", " drop ", " alter ", " union ", " join "}
	for _, s := range forbiddenSnippets {
		if strings.Contains(" "+lower+" ", s) {
			return errors.New("formula contains forbidden SQL snippet")
		}
	}
	if !isSafeFormulaChars(raw) {
		return errors.New("formula contains unsupported characters")
	}
	allowedColumns := map[string]struct{}{
		"pe": {}, "pb": {}, "roe": {}, "price": {}, "market_cap": {}, "debt_to_equity": {}, "profit_margin": {}, "revenue_growth": {}, "earnings_momentum": {},
	}
	allowedFunctions := map[string]struct{}{
		"log": {}, "ln": {}, "exp": {}, "abs": {}, "sqrt": {}, "pow": {}, "greatest": {}, "least": {}, "ifnull": {}, "nullif": {},
	}
	matches := identifierRegexp.FindAllString(raw, -1)
	for _, token := range matches {
		l := strings.ToLower(strings.TrimSpace(token))
		if _, ok := allowedColumns[l]; ok {
			continue
		}
		if _, ok := allowedFunctions[l]; ok {
			continue
		}
		if l == "e" {
			continue
		}
		if _, err := strconv.ParseFloat(l, 64); err == nil {
			continue
		}
		return fmt.Errorf("formula identifier is not allowlisted: %s", token)
	}
	return nil
}

func resolveComputeRange(rawFrom, rawTo string, lookback int) (string, string, error) {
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

func isSafeFactorName(s string) bool {
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' {
			continue
		}
		return false
	}
	return true
}

func isSafeFormulaChars(s string) bool {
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

func boolToCHUInt8(v bool) string {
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

func asBool(v any) bool {
	switch strings.ToLower(strings.TrimSpace(asString(v))) {
	case "1", "true":
		return true
	default:
		return false
	}
}

func asInt(v any, fallback int) int {
	i, err := strconv.Atoi(strings.TrimSpace(asString(v)))
	if err != nil {
		return fallback
	}
	return i
}
