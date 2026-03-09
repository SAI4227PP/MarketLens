package screenerengine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type ScreenerEngineConfig struct {
	ClickHouseEndpoint string
	ClickHouseDatabase string
	RequestTimeout     time.Duration
}

type ScreenerFilter struct {
	Source      string
	FeatureName string
	PELT        *float64
	ROEGT       *float64
	PBLT        *float64
	MarketCapGT *float64
	Sector      string
	Industry    string
	Country     string
	Exchange    string
	Currency    string
	DebtToEquityLT   *float64
	ProfitMarginGT   *float64
	RevenueGrowthGT  *float64
	EarningsMomentumGT *float64
	Strategy    string
	SortBy      string
	SortOrder   string
	Limit       int
	Offset      int
}

type CrossAssetFilter struct {
	ScreenerFilter
	MacroRegime        string
	EarningsMomentumGT *float64
	Date               string
}

type ScreenerEngine struct {
	cfg    ScreenerEngineConfig
	client *http.Client
}

func NewScreenerEngineWithConfig(cfg ScreenerEngineConfig) *ScreenerEngine {
	if strings.TrimSpace(cfg.ClickHouseEndpoint) == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if strings.TrimSpace(cfg.ClickHouseDatabase) == "" {
		cfg.ClickHouseDatabase = "finnhub_market"
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	return &ScreenerEngine{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.RequestTimeout},
	}
}

func (s *ScreenerEngine) ScreenFundamentals(ctx context.Context, f ScreenerFilter) (map[string]any, error) {
	if f.Limit <= 0 {
		f.Limit = 50
	}
	if f.Limit > 1000 {
		f.Limit = 1000
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	conditions := make([]string, 0, 15)
	params := map[string]string{
		"limit":    strconv.Itoa(f.Limit),
		"offset":   strconv.Itoa(f.Offset),
		"exchange": strings.TrimSpace(f.Exchange),
		"currency": strings.TrimSpace(f.Currency),
	}
	if f.PELT != nil {
		conditions = append(conditions, "fs.pe < {pe_lt:Float64}")
		params["pe_lt"] = floatString(*f.PELT)
	}
	if f.ROEGT != nil {
		conditions = append(conditions, "fs.roe > {roe_gt:Float64}")
		params["roe_gt"] = floatString(*f.ROEGT)
	}
	if f.PBLT != nil {
		conditions = append(conditions, "fs.pb < {pb_lt:Float64}")
		params["pb_lt"] = floatString(*f.PBLT)
	}
	if f.MarketCapGT != nil {
		conditions = append(conditions, "fs.market_cap > {market_cap_gt:Float64}")
		params["market_cap_gt"] = floatString(*f.MarketCapGT)
	}
	if strings.TrimSpace(f.Sector) != "" {
		conditions = append(conditions, "lower(fs.sector) = lower({sector:String})")
		params["sector"] = strings.TrimSpace(f.Sector)
	}
	if strings.TrimSpace(f.Industry) != "" {
		conditions = append(conditions, "lower(fs.industry) = lower({industry:String})")
		params["industry"] = strings.TrimSpace(f.Industry)
	}
	if strings.TrimSpace(f.Country) != "" {
		conditions = append(conditions, "upper(fs.country) = upper({country:String})")
		params["country"] = strings.TrimSpace(f.Country)
	}
	if strings.TrimSpace(f.Exchange) != "" {
		conditions = append(conditions, "upper(fs.exchange) = upper({exchange:String})")
		params["exchange"] = strings.TrimSpace(f.Exchange)
	}
	if strings.TrimSpace(f.Currency) != "" {
		conditions = append(conditions, "upper(fs.currency) = upper({currency:String})")
		params["currency"] = strings.TrimSpace(f.Currency)
	}
	if f.DebtToEquityLT != nil {
		conditions = append(conditions, "fs.debt_to_equity < {debt_to_equity_lt:Float64}")
		params["debt_to_equity_lt"] = floatString(*f.DebtToEquityLT)
	}
	if f.ProfitMarginGT != nil {
		conditions = append(conditions, "fs.profit_margin > {profit_margin_gt:Float64}")
		params["profit_margin_gt"] = floatString(*f.ProfitMarginGT)
	}
	if f.RevenueGrowthGT != nil {
		conditions = append(conditions, "fs.revenue_growth > {revenue_growth_gt:Float64}")
		params["revenue_growth_gt"] = floatString(*f.RevenueGrowthGT)
	}
	if f.EarningsMomentumGT != nil {
		conditions = append(conditions, "ifNull(fs.earnings_momentum, 0) > {earnings_momentum_gt:Float64}")
		params["earnings_momentum_gt"] = floatString(*f.EarningsMomentumGT)
	}
	whereClause := "1 = 1"
	if len(conditions) > 0 {
		whereClause += " AND " + strings.Join(conditions, " AND ")
	}
	if strings.EqualFold(strings.TrimSpace(f.Source), "feature") {
		featureName := strings.ToLower(strings.TrimSpace(f.FeatureName))
		if !isSafeFeatureName(featureName) {
			return nil, errors.New("feature_name is required and must be lowercase snake_case when source=feature")
		}
		params["feature_name"] = featureName
		sortExpr := resolveSortExpr(f.SortBy, f.SortOrder, false)
		if strings.EqualFold(strings.TrimSpace(f.SortBy), "score") || strings.EqualFold(strings.TrimSpace(f.SortBy), "feature") || strings.TrimSpace(f.SortBy) == "" {
			sortExpr = "f.feature_value DESC, fs.roe DESC, fs.pe ASC, fs.market_cap DESC"
		}
		query := fmt.Sprintf(`WITH (SELECT max(date) FROM %s.feature_store
WHERE feature_name = {feature_name:String}
AND ({exchange:String} = '' OR upper(exchange) = upper({exchange:String}))
AND ({currency:String} = '' OR upper(currency) = upper({currency:String}))
) AS latest_date
SELECT
f.symbol AS symbol,
f.exchange AS exchange,
f.currency AS currency,
toString(f.date) AS date,
fs.pe AS pe,
fs.pb AS pb,
fs.roe AS roe,
fs.price AS price,
fs.market_cap AS market_cap,
fs.sector AS sector,
fs.industry AS industry,
fs.country AS country,
fs.debt_to_equity AS debt_to_equity,
fs.profit_margin AS profit_margin,
fs.revenue_growth AS revenue_growth,
fs.earnings_momentum AS earnings_momentum,
f.feature_value AS score
FROM %s.feature_store AS f
ANY LEFT JOIN %s.factor_snapshot AS fs
ON fs.exchange = f.exchange AND fs.currency = f.currency AND fs.symbol = f.symbol AND fs.date = f.date
WHERE f.feature_name = {feature_name:String}
AND f.date = latest_date
AND %s
ORDER BY %s
LIMIT {limit:UInt32}
OFFSET {offset:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, whereClause, sortExpr)
		rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params, f.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"source":     "clickhouse",
			"sourceMode": "feature_store",
			"feature":    featureName,
			"count":      len(rows),
			"strategy":   f.Strategy,
			"sortBy":     f.SortBy,
			"sortOrder":  f.SortOrder,
			"limit":      f.Limit,
			"offset":     f.Offset,
			"rows":       rows,
		}, nil
	}
	sortExpr := resolveSortExpr(f.SortBy, f.SortOrder, false)
	selectScore := ""
	scoreOrder := ""
	scoreMode := strings.EqualFold(strings.TrimSpace(f.SortBy), "score")
	sectorStrategy := strings.EqualFold(strings.TrimSpace(f.Strategy), "sector")
	if scoreMode {
		selectScore = `,
fr.score AS score`
		scoreOrder = "score DESC, roe DESC, pe ASC, market_cap DESC"
	}
	if sectorStrategy {
		if scoreMode {
			sortExpr = scoreOrder
		}
		query := fmt.Sprintf(`WITH (SELECT max(date) FROM %s.factor_rank_sector) AS latest_date
SELECT
fr.symbol AS symbol,
fr.exchange AS exchange,
fr.currency AS currency,
toString(fr.date) AS date,
fs.pe AS pe,
fs.pb AS pb,
fs.roe AS roe,
fs.price AS price,
fs.market_cap AS market_cap,
ifNull(fs.sector, fr.sector) AS sector,
fs.industry AS industry,
fs.country AS country,
fs.debt_to_equity AS debt_to_equity,
fs.profit_margin AS profit_margin,
fs.revenue_growth AS revenue_growth,
fs.earnings_momentum AS earnings_momentum,
fr.score AS score,
fr.sector_roe_rank AS sector_roe_rank,
fr.sector_pe_rank AS sector_pe_rank
FROM %s.factor_rank_sector
AS fr
ANY LEFT JOIN %s.factor_snapshot AS fs
ON fs.exchange = fr.exchange AND fs.currency = fr.currency AND fs.symbol = fr.symbol AND fs.date = fr.date
WHERE fr.date = latest_date
AND %s
ORDER BY %s
LIMIT {limit:UInt32}
OFFSET {offset:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, s.cfg.ClickHouseDatabase, whereClause, sortExpr)
		rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params, f.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"source":    "clickhouse",
			"count":     len(rows),
			"strategy":  f.Strategy,
			"sortBy":    f.SortBy,
			"sortOrder": f.SortOrder,
			"limit":     f.Limit,
			"offset":    f.Offset,
			"rows":      rows,
		}, nil
	}
	if scoreMode {
		sortExpr = scoreOrder
		rankTable, anchorColumn := resolveFundamentalRankTable(f.Strategy)
		scoreConditions := make([]string, 0, len(conditions))
		for _, cond := range conditions {
			scoreConditions = append(scoreConditions, strings.ReplaceAll(cond, "fs.", "fr."))
		}
		scoreWhereClause := "1 = 1"
		if len(scoreConditions) > 0 {
			scoreWhereClause += " AND " + strings.Join(scoreConditions, " AND ")
		}
		query := fmt.Sprintf(`WITH (SELECT max(%s) FROM %s.%s) AS latest_anchor
SELECT
fr.symbol AS symbol,
fr.exchange AS exchange,
fr.currency AS currency,
toString(fr.date) AS date,
fr.pe AS pe,
fr.pb AS pb,
fr.roe AS roe,
fr.price AS price,
fr.market_cap AS market_cap,
fr.sector AS sector,
fr.industry AS industry,
fr.country AS country,
fr.debt_to_equity AS debt_to_equity,
fr.profit_margin AS profit_margin,
fr.revenue_growth AS revenue_growth,
fr.earnings_momentum AS earnings_momentum%s
FROM %s.%s
AS fr
WHERE fr.%s = latest_anchor
AND %s
ORDER BY %s
LIMIT {limit:UInt32}
OFFSET {offset:UInt32}
FORMAT JSONEachRow`, anchorColumn, s.cfg.ClickHouseDatabase, rankTable, selectScore, anchorColumn, scoreWhereClause, sortExpr)
		rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params, f.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"source": "clickhouse",
			"count":  len(rows),
			"strategy": f.Strategy,
			"sortBy": f.SortBy,
			"sortOrder": f.SortOrder,
			"limit":  f.Limit,
			"offset": f.Offset,
			"rows":   rows,
		}, nil
	}
	query := fmt.Sprintf(`SELECT
fs.symbol AS symbol,
fs.exchange AS exchange,
fs.currency AS currency,
toString(fs.date) AS date,
fs.pe AS pe,
fs.pb AS pb,
fs.roe AS roe,
fs.price AS price,
fs.market_cap AS market_cap,
fs.sector AS sector,
fs.industry AS industry,
fs.country AS country,
fs.debt_to_equity AS debt_to_equity,
fs.profit_margin AS profit_margin,
fs.revenue_growth AS revenue_growth,
fs.earnings_momentum AS earnings_momentum%s
FROM %s.factor_snapshot
AS fs
WHERE %s
ORDER BY %s
LIMIT {limit:UInt32}
OFFSET {offset:UInt32}
FORMAT JSONEachRow`, selectScore, s.cfg.ClickHouseDatabase, whereClause, sortExpr)
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params, f.Limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source": "clickhouse",
		"count":  len(rows),
		"strategy": f.Strategy,
		"sortBy": f.SortBy,
		"sortOrder": f.SortOrder,
		"limit":  f.Limit,
		"offset": f.Offset,
		"rows":   rows,
	}, nil
}

func (s *ScreenerEngine) ScreenCrossAsset(ctx context.Context, f CrossAssetFilter) (map[string]any, error) {
	if f.Limit <= 0 {
		f.Limit = 50
	}
	if f.Limit > 1000 {
		f.Limit = 1000
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	conditions := make([]string, 0, 10)
	params := map[string]string{
		"limit":  strconv.Itoa(f.Limit),
		"offset": strconv.Itoa(f.Offset),
	}
	if f.PELT != nil {
		conditions = append(conditions, "pe < {pe_lt:Float64}")
		params["pe_lt"] = floatString(*f.PELT)
	}
	if f.ROEGT != nil {
		conditions = append(conditions, "roe > {roe_gt:Float64}")
		params["roe_gt"] = floatString(*f.ROEGT)
	}
	if f.PBLT != nil {
		conditions = append(conditions, "pb < {pb_lt:Float64}")
		params["pb_lt"] = floatString(*f.PBLT)
	}
	if f.MarketCapGT != nil {
		conditions = append(conditions, "market_cap > {market_cap_gt:Float64}")
		params["market_cap_gt"] = floatString(*f.MarketCapGT)
	}
	if strings.TrimSpace(f.MacroRegime) != "" {
		if !isValidMacroRegime(f.MacroRegime) {
			return nil, fmt.Errorf("invalid macro_regime: %s", f.MacroRegime)
		}
		conditions = append(conditions, "macro_regime = {macro_regime:String}")
		params["macro_regime"] = strings.TrimSpace(strings.ToLower(f.MacroRegime))
	}
	if f.EarningsMomentumGT != nil {
		conditions = append(conditions, "earnings_momentum > {earnings_momentum_gt:Float64}")
		params["earnings_momentum_gt"] = floatString(*f.EarningsMomentumGT)
	}
	if strings.TrimSpace(f.Date) != "" {
		conditions = append(conditions, "date = {date:Date}")
		params["date"] = strings.TrimSpace(f.Date)
	}
	if strings.TrimSpace(f.Exchange) != "" {
		conditions = append(conditions, "upper(exchange) = upper({exchange:String})")
		params["exchange"] = strings.TrimSpace(f.Exchange)
	}
	if strings.TrimSpace(f.Currency) != "" {
		conditions = append(conditions, "upper(currency) = upper({currency:String})")
		params["currency"] = strings.TrimSpace(f.Currency)
	}
	whereClause := "1 = 1"
	if len(conditions) > 0 {
		whereClause += " AND " + strings.Join(conditions, " AND ")
	}
	selectScore := ""
	scoreOrder := ""
	scoreMode := strings.EqualFold(strings.TrimSpace(f.SortBy), "score")
	if scoreMode {
		selectScore = `,
(
	0.4 * roe +
	0.3 * ifNull(earnings_momentum, 0) -
	0.2 * pe
) AS score`
		scoreOrder = "score DESC, roe DESC, pe ASC, market_cap DESC"
	}
	sortExpr := resolveSortExpr(f.SortBy, f.SortOrder, true)
	if scoreMode {
		sortExpr = scoreOrder
	}
	query := fmt.Sprintf(`SELECT
symbol,
exchange,
currency,
toString(date) AS date,
pe,
pb,
roe,
price,
market_cap,
earnings_momentum,
macro_regime%s
FROM %s.asset_factors_daily
WHERE %s
ORDER BY %s
LIMIT {limit:UInt32}
OFFSET {offset:UInt32}
FORMAT JSONEachRow`, selectScore, s.cfg.ClickHouseDatabase, whereClause, sortExpr)
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params, f.Limit)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"source": "clickhouse",
		"count":  len(rows),
		"sortBy": f.SortBy,
		"sortOrder": f.SortOrder,
		"limit":  f.Limit,
		"offset": f.Offset,
		"rows":   rows,
	}, nil
}

func (s *ScreenerEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string, expectedRows int) ([]map[string]any, error) {
	endpoint := strings.TrimRight(s.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return nil, err
	}
	q := req.URL.Query()
	q.Set("query", query)
	for k, v := range params {
		q.Set("param_"+k, v)
	}
	req.URL.RawQuery = q.Encode()
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}
	dec := json.NewDecoder(resp.Body)
	if expectedRows <= 0 {
		expectedRows = 256
	}
	rows := make([]map[string]any, 0, expectedRows)
	for {
		row := map[string]any{}
		if err := dec.Decode(&row); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func floatString(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func resolveSortExpr(sortBy, sortOrder string, crossAsset bool) string {
	s := strings.ToLower(strings.TrimSpace(sortBy))
	order := strings.ToUpper(strings.TrimSpace(sortOrder))
	if order != "ASC" && order != "DESC" {
		order = "DESC"
	}
	allowed := map[string]string{
		"roe":        "roe",
		"pe":         "pe",
		"market_cap": "market_cap",
		"price":      "price",
	}
	if crossAsset {
		allowed["earnings_momentum"] = "earnings_momentum"
	}
	col, ok := allowed[s]
	if !ok {
		return "roe DESC, pe ASC, market_cap DESC"
	}
	if col == "pe" && sortOrder == "" {
		order = "ASC"
	}
	return fmt.Sprintf("%s %s", col, order)
}

func isValidMacroRegime(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "expansion", "recession", "stagflation", "disinflation", "unknown":
		return true
	default:
		return false
	}
}

func resolveFundamentalRankTable(strategy string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(strategy)) {
	case "daily":
		return "factor_rank_daily", "date"
	default:
		return "factor_rank_intraday", "bucket"
	}
}

func isSafeFeatureName(s string) bool {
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
