package companyfundamentals

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"marketlens/data/storage"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const defaultCurrency = "USD"

type EngineConfig struct {
	PostgresDSN        string
	RedisAddr          string
	RedisTTL           time.Duration
	ClickHouseEndpoint string
	ClickHouseDatabase string
	TimeseriesTable    string
	FactorsTable       string
	RequestTimeout     time.Duration
}
type Engine struct {
	cfg      EngineConfig
	pgStore  *storage.PostgresRecordStore
	chClient *http.Client
}

type FundamentalSeriesPoint struct {
	Date         string  `json:"date"`
	Value        float64 `json:"value"`
	FiscalYear   int     `json:"fiscalYear,omitempty"`
	FiscalPeriod string  `json:"fiscalPeriod,omitempty"`
	FiledDate    string  `json:"filedDate,omitempty"`
	Unit         string  `json:"unit,omitempty"`
}

type FactorScreenFilter struct {
	ROEGTE          *float64
	DebtToEquityLTE *float64
	PEGTE           *float64
	PBLTE           *float64
	ROAGTE          *float64
	Limit           int
}

func NewEngineWithConfig(cfg EngineConfig) *Engine {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var pgStore *storage.PostgresRecordStore
	if strings.TrimSpace(cfg.PostgresDSN) != "" {
		if store, err := storage.NewPostgresRecordStore(ctx, cfg.PostgresDSN); err == nil {
			pgStore = store
		}
	}

	return &Engine{
		cfg:      cfg,
		pgStore:  pgStore,
		chClient: &http.Client{Timeout: 15 * time.Second},
	}
}

func (e *Engine) CompanyProfile(ctx context.Context, symbol string) (map[string]any, error) {
	if e == nil || e.pgStore == nil {
		return nil, errors.New("company fundamentals engine is not configured")
	}
	ctx, cancel := withTimeout(ctx, e.cfg.RequestTimeout)
	defer cancel()

	symbol = normalizeSymbol(symbol)
	row, ok, err := e.pgStore.FetchFundamentalsProfile(ctx, symbol)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("company profile not found")
	}
	if isEquityFundamentalsRow(row) {
		return normalizeEquityFundamentalsRow(row), nil
	}
	if isETFFundamentalsRow(row) {
		return normalizeETFFundamentalsRow(row), nil
	}

	currency := asString(row["currency"])
	if strings.TrimSpace(currency) == "" {
		currency = defaultCurrency
	}
	ticker := asString(row["ticker"])
	if strings.TrimSpace(ticker) == "" {
		ticker = symbol
	}

	payload := map[string]any{
		"schema_version":       1,
		"source":               "postgres",
		"provider":             "marketlens",
		"currency":             currency,
		"ingest_time":          row["updated_at"],
		"ticker":               ticker,
		"name":                 row["name"],
		"exchange":             row["exchange"],
		"sharesOutstanding":    toFloat(row["shares_outstanding"]),
		"marketCapitalization": toFloat(row["market_cap"]),
		"weburl":               row["website"],
		"logo":                 row["logo"],
		"ipoDate":              row["ipo_date"],
		"finnhubIndustry":      row["sector"],
		"gsector":              row["sector"],
		"instrument_id":        row["instrument_id"],
		"country":              row["country"],
		"profile":              row["profile"],
		"updated_at":           row["updated_at"],
		"record":               row,
	}
	return payload, nil
}

func (e *Engine) FinancialsReported(ctx context.Context, symbol, from, to string, page, limit int) (map[string]any, error) {
	if e == nil || e.pgStore == nil {
		return nil, errors.New("company fundamentals engine is not configured")
	}
	ctx, cancel := withTimeout(ctx, e.cfg.RequestTimeout)
	defer cancel()

	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := e.pgStore.FetchFinancialStatementsPage(ctx, symbol, from, to, limit+1, offset)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("financial statements not found")
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}

	payload := buildFinancialsReportedPayload("postgres", symbol, rows)
	payload["pagination"] = map[string]any{
		"page":      page,
		"limit":     limit,
		"has_more":  hasMore,
		"next_page": nextPageOrNil(page, hasMore),
	}
	return payload, nil
}

func (e *Engine) Ratios(ctx context.Context, symbol string, page, limit int) (map[string]any, error) {
	if e == nil || e.pgStore == nil {
		return nil, errors.New("company fundamentals engine is not configured")
	}
	ctx, cancel := withTimeout(ctx, e.cfg.RequestTimeout)
	defer cancel()

	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := e.pgStore.FetchRatios(ctx, symbol, limit+1, offset)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("metrics not found")
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}

	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		metric, _ := row["metrics"].(map[string]any)
		if metric == nil {
			metric = map[string]any{}
		}
		data = append(data, map[string]any{
			"instrument_id": row["instrument_id"],
			"date":          row["date"],
			"metric":        metric,
			"metrics":       metric,
			"updated_at":    row["updated_at"],
			"record":        row,
		})
	}

	first := data[0]
	payload := map[string]any{
		"schema_version": 1,
		"source":         "postgres",
		"provider":       "marketlens",
		"currency":       defaultCurrency,
		"ingest_time":    first["updated_at"],
		"symbol":         symbol,
		"instrument_id":  first["instrument_id"],
		"date":           first["date"],
		"metric":         first["metric"],
		"metrics":        first["metrics"],
		"updated_at":     first["updated_at"],
		"record":         first["record"],
		"data":           data,
		"count":          len(data),
		"pagination": map[string]any{
			"page":      page,
			"limit":     limit,
			"has_more":  hasMore,
			"next_page": nextPageOrNil(page, hasMore),
		},
	}
	return payload, nil
}

func (e *Engine) Earnings(ctx context.Context, symbol string, page, limit int) (map[string]any, error) {
	if e == nil || e.pgStore == nil {
		return nil, errors.New("company fundamentals engine is not configured")
	}
	ctx, cancel := withTimeout(ctx, e.cfg.RequestTimeout)
	defer cancel()

	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := e.pgStore.FetchEarningsPage(ctx, symbol, limit+1, offset)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("earnings not found")
	}
	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}

	data := buildEarningsRows(rows)
	payload := map[string]any{
		"schema_version": 1,
		"source":         "postgres",
		"provider":       "marketlens",
		"currency":       defaultCurrency,
		"symbol":         symbol,
		"data":           data,
		"count":          len(data),
		"pagination": map[string]any{
			"page":      page,
			"limit":     limit,
			"has_more":  hasMore,
			"next_page": nextPageOrNil(page, hasMore),
		},
	}
	if len(data) > 0 {
		payload["ingest_time"] = data[0]["updated_at"]
	}
	return payload, nil
}

func (e *Engine) Metric(ctx context.Context, symbol string, page, limit int) (map[string]any, error) {
	payload, err := e.Ratios(ctx, symbol, page, limit)
	if err != nil {
		return nil, err
	}
	data, _ := payload["data"].([]map[string]any)
	if len(data) == 0 {
		anyRows, _ := payload["data"].([]any)
		data = make([]map[string]any, 0, len(anyRows))
		for _, v := range anyRows {
			if row, ok := v.(map[string]any); ok {
				data = append(data, row)
			}
		}
	}
	if len(data) == 0 {
		return nil, errors.New("metrics not found")
	}
	first := data[0]
	return map[string]any{
		"schema_version": 1,
		"source":         "postgres",
		"provider":       "marketlens",
		"currency":       defaultCurrency,
		"ingest_time":    first["updated_at"],
		"symbol":         normalizeSymbol(symbol),
		"metric":         first["metric"],
		"metrics":        first["metrics"],
		"record":         first["record"],
		"data":           data,
		"count":          len(data),
		"pagination":     payload["pagination"],
	}, nil
}

func (e *Engine) FundamentalTimeseries(ctx context.Context, symbol, concept string, limit int) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	concept = strings.TrimSpace(concept)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	if concept == "" {
		return nil, errors.New("concept is required")
	}
	if limit <= 0 {
		limit = 40
	}
	if limit > 1000 {
		limit = 1000
	}
	if strings.TrimSpace(e.cfg.TimeseriesTable) == "" {
		return nil, errors.New("timeseries table is not configured")
	}

	query := fmt.Sprintf(
		"SELECT end_date, value, fiscal_year, fiscal_period, filed_date, unit FROM %s.%s WHERE symbol = {symbol:String} AND concept = {concept:String} ORDER BY end_date ASC LIMIT %d FORMAT JSONEachRow",
		e.cfg.ClickHouseDatabase,
		e.cfg.TimeseriesTable,
		limit,
	)
	rows, err := e.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"symbol":  symbol,
		"concept": concept,
	})
	if err != nil {
		return nil, err
	}
	series := make([]FundamentalSeriesPoint, 0, len(rows))
	for _, row := range rows {
		series = append(series, FundamentalSeriesPoint{
			Date:         fmt.Sprintf("%v", row["end_date"]),
			Value:        toFloat(row["value"]),
			FiscalYear:   int(toFloat(row["fiscal_year"])),
			FiscalPeriod: fmt.Sprintf("%v", row["fiscal_period"]),
			FiledDate:    fmt.Sprintf("%v", row["filed_date"]),
			Unit:         fmt.Sprintf("%v", row["unit"]),
		})
	}
	return map[string]any{
		"symbol":  symbol,
		"concept": concept,
		"series":  series,
	}, nil
}

func (e *Engine) FactorsScreener(ctx context.Context, filter FactorScreenFilter) (map[string]any, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	if strings.TrimSpace(e.cfg.FactorsTable) == "" {
		return nil, errors.New("factors table is not configured")
	}

	conditions := []string{"1=1"}
	params := map[string]string{}
	if filter.ROEGTE != nil {
		conditions = append(conditions, "roe >= {roe_gte:Float64}")
		params["roe_gte"] = formatFloatParam(*filter.ROEGTE)
	}
	if filter.DebtToEquityLTE != nil {
		conditions = append(conditions, "debt_to_equity <= {debt_to_equity_lte:Float64}")
		params["debt_to_equity_lte"] = formatFloatParam(*filter.DebtToEquityLTE)
	}
	if filter.PEGTE != nil {
		conditions = append(conditions, "pe >= {pe_gte:Float64}")
		params["pe_gte"] = formatFloatParam(*filter.PEGTE)
	}
	if filter.PBLTE != nil {
		conditions = append(conditions, "pb <= {pb_lte:Float64}")
		params["pb_lte"] = formatFloatParam(*filter.PBLTE)
	}
	if filter.ROAGTE != nil {
		conditions = append(conditions, "roa >= {roa_gte:Float64}")
		params["roa_gte"] = formatFloatParam(*filter.ROAGTE)
	}

	query := fmt.Sprintf(`SELECT
symbol,
as_of_date,
shares_outstanding,
revenue,
net_income,
assets,
liabilities,
equity,
eps,
book_value_per_share,
price,
market_cap,
pe,
pb,
roe,
roa,
debt_to_equity,
revenue_growth,
eps_growth,
profit_margin,
asset_turnover
FROM (
    SELECT
    symbol,
    as_of_date,
    shares_outstanding,
    revenue,
    net_income,
    assets,
    liabilities,
    equity,
    eps,
    book_value_per_share,
    price,
    market_cap,
    pe,
    pb,
    roe,
    roa,
    debt_to_equity,
    revenue_growth,
    eps_growth,
    profit_margin,
    asset_turnover
    FROM %s.%s
    ORDER BY as_of_date DESC, ingested_at DESC
    LIMIT 1 BY symbol
)
WHERE %s
ORDER BY roe DESC
LIMIT %d
FORMAT JSONEachRow`,
		e.cfg.ClickHouseDatabase,
		e.cfg.FactorsTable,
		strings.Join(conditions, " AND "),
		limit,
	)
	rows, err := e.clickhouseQueryJSONEachRow(ctx, query, params)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"count": len(rows),
		"data":  rows,
	}, nil
}

func (e *Engine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string) ([]map[string]any, error) {
	endpoint := strings.TrimRight(e.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	client := e.chClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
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

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("clickhouse query failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}

	rows := []map[string]any{}
	scanner := bufio.NewScanner(resp.Body)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		row := map[string]any{}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func (e *Engine) Close() error {
	if e == nil || e.pgStore == nil {
		return nil
	}
	return e.pgStore.Close()
}

func IsNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	return strings.Contains(msg, "not found")
}

func withTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}

func normalizeSymbol(symbol string) string {
	s := strings.ToUpper(strings.TrimSpace(symbol))
	s = strings.ReplaceAll(s, ".", "-")
	return s
}

func sanitizePagination(page, limit, defaultLimit, maxLimit int) (int, int, int) {
	if page <= 0 {
		page = 1
	}
	if limit <= 0 {
		limit = defaultLimit
	}
	if maxLimit > 0 && limit > maxLimit {
		limit = maxLimit
	}
	offset := (page - 1) * limit
	if offset < 0 {
		offset = 0
	}
	return page, limit, offset
}

func nextPageOrNil(page int, hasMore bool) any {
	if !hasMore {
		return nil
	}
	return page + 1
}

func buildFinancialsReportedPayload(source, symbol string, rows []map[string]any) map[string]any {
	out := map[string]any{
		"schema_version": 1,
		"source":         source,
		"provider":       "marketlens",
		"currency":       defaultCurrency,
		"ingest_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"symbol":         symbol,
		"data":           []map[string]any{},
	}
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		data = append(data, map[string]any{
			"symbol":  symbol,
			"period":  row["period"],
			"year":    row["year"],
			"quarter": row["quarter"],
			"endDate": row["report_date"],
			"report": map[string]any{
				"bs": row["balance_sheet"],
				"ic": row["income_statement"],
				"cf": row["cash_flow"],
			},
		})
	}
	out["data"] = data
	out["records"] = rows
	out["count"] = len(rows)
	return out
}

func buildEarningsRows(rows []map[string]any) []map[string]any {
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		data = append(data, map[string]any{
			"instrument_id":    row["instrument_id"],
			"period":           row["period"],
			"endDate":          row["period"],
			"actual":           row["actual_eps"],
			"estimate":         row["estimate_eps"],
			"surprise":         row["surprise"],
			"surprisePercent":  row["surprise_percent"],
			"actual_eps":       row["actual_eps"],
			"estimate_eps":     row["estimate_eps"],
			"surprise_percent": row["surprise_percent"],
			"updated_at":       row["updated_at"],
			"record":           row,
		})
	}
	return data
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return ""
	}
}

func toFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int32:
		return float64(n)
	case int64:
		return float64(n)
	case json.Number:
		f, err := n.Float64()
		if err == nil {
			return f
		}
		return 0
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		if err == nil {
			return f
		}
		return 0
	default:
		return 0
	}
}

func formatFloatParam(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func isETFFundamentalsRow(row map[string]any) bool {
	if row == nil {
		return false
	}
	if assetClass, ok := row["asset_class"].(string); ok && strings.EqualFold(strings.TrimSpace(assetClass), "ETF") {
		return true
	}
	if cls, ok := row["etf_classification"].(map[string]any); ok {
		if isETF, ok := cls["is_etf"].(bool); ok && isETF {
			return true
		}
	}
	if row["etf_market"] != nil {
		return true
	}
	return false
}
func isEquityFundamentalsRow(row map[string]any) bool {
	if row == nil {
		return false
	}
	if assetClass, ok := row["asset_class"].(string); ok {
		normalized := strings.TrimSpace(assetClass)
		if strings.EqualFold(normalized, "EQUITY") || strings.EqualFold(normalized, "EQ") {
			return true
		}
	}
	if companyProfile, ok := row["company_profile"].(map[string]any); ok {
		series := strings.TrimSpace(asString(companyProfile["series"]))
		if strings.EqualFold(series, "EQ") {
			return true
		}
	}
	return false
}
func normalizeETFFundamentalsRow(row map[string]any) map[string]any {
	if row == nil {
		return map[string]any{}
	}
	instrumentID := strings.TrimSpace(asString(row["instrument_id"]))
	updatedAt := strings.TrimSpace(asString(row["updated_at"]))
	out := map[string]any{
		"_id":                instrumentID,
		"asset_class":        strings.TrimSpace(asString(row["asset_class"])),
		"charts":             row["charts"],
		"classification":     row["classification"],
		"fund_info":          row["fund_info"],
		"fund_profile":       row["fund_profile"],
		"identifiers":        map[string]any{"instrument_id": instrumentID},
		"key_stats":          row["key_stats"],
		"liquidity":          row["liquidity"],
		"performance":        row["performance"],
		"portfolio_analysis": row["portfolio_analysis"],
		"price_info":         row["price_info"],
		"technical":          row["technical"],
		"updated_at":         updatedAt,
	}
	return out
}
func normalizeEquityFundamentalsRow(row map[string]any) map[string]any {
    if row == nil {
        return map[string]any{}
    }
    instrumentID := strings.TrimSpace(asString(row["instrument_id"]))
    updatedAt := strings.TrimSpace(asString(row["updated_at"]))
    return map[string]any{
        "_id":              instrumentID,
        "instrument_id":    instrumentID,
        "isin":             row["isin"],
        "business_summary": row["business_summary"],
        "classification":   row["classification"],
        "company_profile":  row["company_profile"],
        "listings":         row["listings"],
        "index_membership": row["index_membership"],
        "key_stats":        row["key_stats"],
        "trading_info":     row["trading_info"],
        "updated_at":       updatedAt,
    }
}

