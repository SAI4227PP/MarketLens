package secengine

import (
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/csv"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"marketlens/data/storage"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type SECFinancialEngineConfig struct {
	BaseURL              string
	UserAgent            string
	RedisAddr            string
	RedisTTL             time.Duration
	TradeStreamKey       string
	RealtimeFactorMinInterval time.Duration
	PostgresDSN          string
	ClickHouseEndpoint   string
	ClickHouseDatabase   string
	ClickHouseRestTable  string
	ClickHouseTicksDB    string
	ClickHouseTicksTable string
	TimeseriesTable      string
	FactorsTable         string
	FactorTimeseriesTable string
	FactsCacheTTL        time.Duration
	KafkaBrokers         string
	FilingsTopic         string
}

const defaultFundamentalsTimeseriesTable = "fundamentals_timeseries"
const defaultFundamentalFactorsTable = "fundamental_factors"
const defaultFactorTimeseriesTable = "factor_timeseries"
const defaultFactorDeltasTable = "factor_deltas"
const secCurrency = "USD"
const secExchange = "NASDAQ"

type SECFinancialEngine struct {
	cfg          SECFinancialEngineConfig
	client       *http.Client
	redisClient  *redis.Client
	chClient     *http.Client
	rateTicker   *time.Ticker
	rateLimiter  <-chan time.Time
	store        storage.RecordStore
	pgStore      *storage.PostgresRecordStore
	initErr      error
	tickerMapMu  sync.RWMutex
	tickerToCIK  map[string]string
	tickerMapTTL time.Time
	realtimeFactorMu       sync.Mutex
	lastRealtimeFactorPush map[string]time.Time
	realtimeFilingMu       sync.Mutex
	lastRealtimeFilingPush map[string]time.Time
	kafkaWriterMu          sync.Mutex
	kafkaWriter            *kafka.Writer
}

type secTickerRecord struct {
	Ticker string `json:"ticker"`
	CIK    int    `json:"cik_str"`
	Title  string `json:"title"`
}

type secSubmissions struct {
	CIK          string   `json:"cik"`
	Name         string   `json:"name"`
	SIC          string   `json:"sic"`
	SICDesc      string   `json:"sicDescription"`
	Tickers      []string `json:"tickers"`
	Exchanges    []string `json:"exchanges"`
	Category     string   `json:"category"`
	Description  string   `json:"description"`
	Website      string   `json:"website"`
	InvestorSite string   `json:"investorWebsite"`
	Filings      struct {
		Recent struct {
			Form            []string `json:"form"`
			FilingDate      []string `json:"filingDate"`
			AccessionNumber []string `json:"accessionNumber"`
			PrimaryDocument []string `json:"primaryDocument"`
		} `json:"recent"`
	} `json:"filings"`
}

type secForm4 struct {
	ReportingOwners []struct {
		ReportingOwnerID struct {
			Name string `xml:"rptOwnerName"`
		} `xml:"reportingOwnerId"`
		ReportingOwnerRelationship struct {
			OfficerTitle string `xml:"officerTitle"`
		} `xml:"reportingOwnerRelationship"`
	} `xml:"reportingOwner"`
	NonDerivativeTable struct {
		Transactions []struct {
			SecurityTitle struct {
				Value string `xml:"value"`
			} `xml:"securityTitle"`
			TransactionDate struct {
				Value string `xml:"value"`
			} `xml:"transactionDate"`
			TransactionCoding struct {
				TransactionCode string `xml:"transactionCode"`
			} `xml:"transactionCoding"`
			TransactionAmounts struct {
				TransactionShares struct {
					Value string `xml:"value"`
				} `xml:"transactionShares"`
				TransactionPricePerShare struct {
					Value string `xml:"value"`
				} `xml:"transactionPricePerShare"`
				TransactionAcquiredDisposedCode struct {
					Value string `xml:"value"`
				} `xml:"transactionAcquiredDisposedCode"`
			} `xml:"transactionAmounts"`
			OwnershipNature struct {
				DirectOrIndirectOwnership struct {
					Value string `xml:"value"`
				} `xml:"directOrIndirectOwnership"`
			} `xml:"ownershipNature"`
		} `xml:"nonDerivativeTransaction"`
	} `xml:"nonDerivativeTable"`
}

type secBulkSubmissionRow struct {
	Accession string
	Symbol    string
	FiledDate string
	FormType  string
}

type secBulkOwnerRow struct {
	Accession string
	Name      string
}

type secFilingEvent struct {
	Symbol    string `json:"symbol"`
	CIK       string `json:"cik"`
	Form      string `json:"form"`
	Filed     string `json:"filed"`
	Accession string `json:"accession"`
	Source    string `json:"source"`
}

type secFilingRecord struct {
	Symbol          string `json:"symbol"`
	CIK             string `json:"cik"`
	Form            string `json:"form"`
	Filed           string `json:"filed"`
	Accession       string `json:"accession"`
	PrimaryDocument string `json:"primaryDocument,omitempty"`
	Source          string `json:"source"`
}

type secCompanyFacts struct {
	CIK        int                                           `json:"cik"`
	EntityName string                                        `json:"entityName"`
	Facts      map[string]map[string]secFactConceptContainer `json:"facts"`
}

type secFactConceptContainer struct {
	Label string                   `json:"label"`
	Units map[string][]secFactItem `json:"units"`
}

type secFactItem struct {
	Form  string `json:"form"`
	FY    int    `json:"fy"`
	FP    string `json:"fp"`
	Frame string `json:"frame"`
	End   string `json:"end"`
	Filed string `json:"filed"`
	Val   any    `json:"val"`
}

type normalizedFact struct {
	Concept string
	Label   string
	Unit    string
	Form    string
	End     string
	Filed   string
	Value   float64
}

type timeseriesRow struct {
	Symbol       string  `json:"symbol"`
	Concept      string  `json:"concept"`
	Value        float64 `json:"value"`
	FiscalYear   int     `json:"fiscal_year"`
	FiscalPeriod string  `json:"fiscal_period"`
	EndDate      string  `json:"end_date"`
	FiledDate    string  `json:"filed_date"`
	Form         string  `json:"form"`
	Taxonomy     string  `json:"taxonomy"`
	Unit         string  `json:"unit"`
	IngestedAt   string  `json:"ingested_at"`
}

type factorRow struct {
	Symbol            string  `json:"symbol"`
	AsOfDate          string  `json:"as_of_date"`
	SharesOutstanding float64 `json:"shares_outstanding"`
	Revenue           float64 `json:"revenue"`
	NetIncome         float64 `json:"net_income"`
	Assets            float64 `json:"assets"`
	Liabilities       float64 `json:"liabilities"`
	Equity            float64 `json:"equity"`
	EPS               float64 `json:"eps"`
	BookValuePerShare float64 `json:"book_value_per_share"`
	Price             float64 `json:"price"`
	MarketCap         float64 `json:"market_cap"`
	PE                float64 `json:"pe"`
	PB                float64 `json:"pb"`
	ROE               float64 `json:"roe"`
	ROA               float64 `json:"roa"`
	DebtToEquity      float64 `json:"debt_to_equity"`
	RevenueGrowth     float64 `json:"revenue_growth"`
	EPSGrowth         float64 `json:"eps_growth"`
	ProfitMargin      float64 `json:"profit_margin"`
	AssetTurnover     float64 `json:"asset_turnover"`
	IngestedAt        string  `json:"ingested_at"`
}

type factorTimeseriesRow struct {
	Symbol            string  `json:"symbol"`
	Timestamp         string  `json:"ts"`
	AsOfDate          string  `json:"as_of_date"`
	SharesOutstanding float64 `json:"shares_outstanding"`
	Revenue           float64 `json:"revenue"`
	NetIncome         float64 `json:"net_income"`
	Assets            float64 `json:"assets"`
	Liabilities       float64 `json:"liabilities"`
	Equity            float64 `json:"equity"`
	EPS               float64 `json:"eps"`
	BookValuePerShare float64 `json:"book_value_per_share"`
	Price             float64 `json:"price"`
	MarketCap         float64 `json:"market_cap"`
	PE                float64 `json:"pe"`
	PB                float64 `json:"pb"`
	ROE               float64 `json:"roe"`
	ROA               float64 `json:"roa"`
	DebtToEquity      float64 `json:"debt_to_equity"`
	RevenueGrowth     float64 `json:"revenue_growth"`
	EPSGrowth         float64 `json:"eps_growth"`
	ProfitMargin      float64 `json:"profit_margin"`
	AssetTurnover     float64 `json:"asset_turnover"`
	UpdateSource      string  `json:"update_source"`
	IngestedAt        string  `json:"ingested_at"`
}

type factorDeltaRow struct {
	Symbol       string  `json:"symbol"`
	Timestamp    string  `json:"ts"`
	AsOfDate     string  `json:"as_of_date"`
	Field        string  `json:"field"`
	OldValue     float64 `json:"old_value"`
	NewValue     float64 `json:"new_value"`
	UpdateSource string  `json:"update_source"`
	IngestedAt   string  `json:"ingested_at"`
}

type UniverseLoadSummary struct {
	TotalSymbols int64 `json:"totalSymbols"`
	Fetched      int64 `json:"fetched"`
	Failed       int64 `json:"failed"`
	RowsInserted int64 `json:"rowsInserted"`
	FactorRows   int64 `json:"factorRowsInserted"`
}

func NewSECFinancialEngineWithConfig(cfg SECFinancialEngineConfig) *SECFinancialEngine {
	if cfg.BaseURL == "" {
		cfg.BaseURL = "https://data.sec.gov"
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "MarketLens/1.0 (ops@marketlens.local)"
	}
	if cfg.RedisAddr == "" {
		cfg.RedisAddr = "localhost:6379"
	}
	if cfg.RedisTTL <= 0 {
		cfg.RedisTTL = 6 * time.Hour
	}
	if cfg.PostgresDSN == "" {
		cfg.PostgresDSN = "postgres://marketlens:marketlens@localhost:5432/market_data?sslmode=disable"
	}
	if cfg.TradeStreamKey == "" {
		cfg.TradeStreamKey = "market.price.latest"
	}
	if cfg.RealtimeFactorMinInterval <= 0 {
		cfg.RealtimeFactorMinInterval = 30 * time.Second
	}
	if cfg.ClickHouseEndpoint == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if cfg.ClickHouseDatabase == "" {
		cfg.ClickHouseDatabase = "market_data"
	}
	if cfg.ClickHouseRestTable == "" {
		cfg.ClickHouseRestTable = "rest_data"
	}
	if strings.TrimSpace(cfg.ClickHouseTicksDB) == "" {
		cfg.ClickHouseTicksDB = cfg.ClickHouseDatabase
	}
	if strings.TrimSpace(cfg.ClickHouseTicksTable) == "" {
		cfg.ClickHouseTicksTable = "ticks"
	}
	if cfg.FactsCacheTTL <= 0 {
		cfg.FactsCacheTTL = 12 * time.Hour
	}
	if strings.TrimSpace(cfg.FilingsTopic) == "" {
		cfg.FilingsTopic = "market.sec.filings"
	}
	// Keep SEC engine aligned with shared ClickHouse bootstrap table naming
	// unless explicitly overridden by config/env.
	if strings.TrimSpace(cfg.TimeseriesTable) == "" {
		cfg.TimeseriesTable = defaultFundamentalsTimeseriesTable
	}
	if strings.TrimSpace(cfg.FactorsTable) == "" {
		cfg.FactorsTable = defaultFundamentalFactorsTable
	}
	if strings.TrimSpace(cfg.FactorTimeseriesTable) == "" {
		cfg.FactorTimeseriesTable = defaultFactorTimeseriesTable
	}

	var (
		composed storage.RecordStore
		initErr  error
	)
	redisStore := storage.NewRedisRecordStore(cfg.RedisAddr, cfg.RedisTTL)
	pgStore, pgErr := storage.NewPostgresRecordStore(context.Background(), cfg.PostgresDSN)
	chStore := storage.NewClickHouseRecordStore(cfg.ClickHouseEndpoint, cfg.ClickHouseDatabase, cfg.ClickHouseRestTable)
	if pgErr == nil {
		if err := pgStore.Setup(context.Background()); err != nil {
			initErr = fmt.Errorf("sec postgres setup failed: %w", err)
		} else {
			if err := chStore.Setup(context.Background()); err == nil {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
			} else {
				// Keep SEC persistence live on Postgres even when ClickHouse is unavailable.
				composed = storage.NewCompositeStore(redisStore, pgStore)
			}
		}
	} else {
		initErr = fmt.Errorf("sec postgres init failed: %w", pgErr)
	}
	if initErr == nil && composed == nil {
		composed = storage.NewCompositeStore(redisStore, pgStore)
	}

	rateTicker := time.NewTicker(120 * time.Millisecond)
	engine := &SECFinancialEngine{
		cfg:         cfg,
		client:      &http.Client{Timeout: 20 * time.Second},
		redisClient: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		chClient:    &http.Client{Timeout: 15 * time.Second},
		rateTicker:  rateTicker,
		rateLimiter: rateTicker.C,
		store:       composed,
		pgStore:     pgStore,
		initErr:     initErr,
		tickerToCIK: map[string]string{},
		lastRealtimeFactorPush: map[string]time.Time{},
		lastRealtimeFilingPush: map[string]time.Time{},
	}
	return engine
}

func (s *SECFinancialEngine) FetchFinancialsReported(ctx context.Context, symbol, from, to string) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	cik, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}

	facts, err := s.fetchCompanyFacts(ctx, cik)
	if err != nil {
		return nil, err
	}
	if err := s.ensureTimeseriesCached(ctx, symbol, facts); err != nil {
		return nil, err
	}

	fromTS, toTS, err := parseOptionalDateRange(from, to)
	if err != nil {
		return nil, err
	}

	bs, bsForm, bsEnd := s.statementFacts(facts, "bs", fromTS, toTS)
	ic, icForm, icEnd := s.statementFacts(facts, "ic", fromTS, toTS)
	cf, cfForm, cfEnd := s.statementFacts(facts, "cf", fromTS, toTS)

	form := mostRecentForm(bsForm, icForm, cfForm)
	endDate := latestDate(bsEnd, icEnd, cfEnd)

	payload := map[string]any{
		"schema_version": 1,
		"source":         "sec",
		"provider":       "sec",
		"currency":       "USD",
		"ingest_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"cik":            cik,
		"symbol":         symbol,
		"data": []map[string]any{
			{
				"symbol":  symbol,
				"cik":     cik,
				"form":    form,
				"endDate": endDate,
				"report": map[string]any{
					"bs": bs,
					"ic": ic,
					"cf": cf,
				},
			},
		},
	}
	if perr := s.persist(ctx, "fundamentals", "/stock/financials-reported", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

func (s *SECFinancialEngine) FetchFinancialsReportedFromStore(ctx context.Context, symbol, from, to string) (map[string]any, error) {
	return s.FetchFinancialsReportedFromStorePaged(ctx, symbol, from, to, 1, 100)
}

func (s *SECFinancialEngine) FetchFinancialsReportedFromStorePaged(ctx context.Context, symbol, from, to string, page, limit int) (map[string]any, error) {
	if s == nil {
		return nil, errors.New("sec engine is not configured")
	}
	if s.pgStore == nil {
		return nil, errors.New("postgres store is not configured")
	}
	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := s.pgStore.FetchFinancialStatementsPage(ctx, symbol, from, to, limit+1, offset)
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

func (s *SECFinancialEngine) FetchCompanyProfile(ctx context.Context, symbol string) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	cik, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}
	sub, err := s.fetchSubmissions(ctx, cik)
	if err != nil {
		return nil, err
	}
	facts, err := s.fetchCompanyFacts(ctx, cik)
	if err != nil {
		return nil, err
	}
	if err := s.ensureTimeseriesCached(ctx, symbol, facts); err != nil {
		return nil, err
	}
	sharesOutstanding := s.valueByConcepts(
		facts,
		[]string{"EntityCommonStockSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingBasic"},
	)
	var marketCap any = nil
	if latestPrice, ok, priceErr := s.getLatestTradePriceFromRedis(ctx, symbol); priceErr == nil && ok && sharesOutstanding > 0 {
		marketCap = latestPrice * sharesOutstanding
	}

	profile := map[string]any{
		"schema_version":       1,
		"source":               "sec",
		"provider":             "sec",
		"currency":             "USD",
		"ingest_time":          time.Now().UTC().Format(time.RFC3339Nano),
		"ticker":               symbol,
		"name":                 sub.Name,
		"finnhubIndustry":      sub.SICDesc,
		"gsector":              sub.Category,
		"exchange":             firstOrEmpty(sub.Exchanges),
		"sharesOutstanding":    sharesOutstanding,
		"marketCapitalization": marketCap,
		"weburl":               firstNonEmpty(sub.Website, sub.InvestorSite),
		"logo":                 buildLogoURL(firstNonEmpty(sub.Website, sub.InvestorSite)),
		"logoFallback":         buildLogoFallbackURL(firstNonEmpty(sub.Website, sub.InvestorSite)),
		"ipoDate":              deriveIPODate(sub),
		"cik":                  cik,
	}
	if perr := s.persist(ctx, "fundamentals", "/company/profile2", symbol, profile); perr != nil {
		return nil, perr
	}
	return profile, nil
}

func (s *SECFinancialEngine) FetchCompanyProfileFromStore(ctx context.Context, symbol string) (map[string]any, error) {
	if s == nil {
		return nil, errors.New("sec engine is not configured")
	}
	if s.pgStore == nil {
		return nil, errors.New("postgres store is not configured")
	}
	symbol = normalizeSymbol(symbol)
	row, ok, err := s.pgStore.FetchFundamentalsProfile(ctx, symbol)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("company profile not found")
	}

	currency := asString(row["currency"])
	if strings.TrimSpace(currency) == "" {
		currency = secCurrency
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

func (s *SECFinancialEngine) fetchFundamentalsProfileFromClickHouse(ctx context.Context, symbol string) (map[string]any, bool, error) {
	symbol = strings.TrimSpace(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	query := fmt.Sprintf(`SELECT
instrument_id,
name,
ticker,
country,
currency,
exchange,
sector,
toString(ipo_date) AS ipo_date,
logo,
phone,
website,
shares_outstanding,
market_cap,
profile,
updated_at
FROM %s.fundamentals
WHERE
upper(ticker) = upper({symbol:String})
OR upper(instrument_id) = upper({symbol:String})
OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String})
ORDER BY updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase)

	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"symbol": symbol,
	})
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	row := rows[0]
	out := map[string]any{
		"instrument_id":      asString(row["instrument_id"]),
		"name":               asString(row["name"]),
		"ticker":             asString(row["ticker"]),
		"country":            asString(row["country"]),
		"currency":           asString(row["currency"]),
		"exchange":           asString(row["exchange"]),
		"sector":             asString(row["sector"]),
		"ipo_date":           asString(row["ipo_date"]),
		"logo":               asString(row["logo"]),
		"phone":              asString(row["phone"]),
		"website":            asString(row["website"]),
		"shares_outstanding": toFloat(row["shares_outstanding"]),
		"market_cap":         toFloat(row["market_cap"]),
		"profile":            row["profile"],
		"updated_at":         asString(row["updated_at"]),
	}
	return out, true, nil
}

func (s *SECFinancialEngine) FetchStockMetric(ctx context.Context, symbol string) (map[string]any, error) {
	return nil, errors.New("sec stock metric fetch is disabled; use /v1/sec/ratios")
}

func (s *SECFinancialEngine) FetchStockMetricFromStore(ctx context.Context, symbol string) (map[string]any, error) {
	return s.FetchStockMetricFromStorePaged(ctx, symbol, 1, 1)
}

func (s *SECFinancialEngine) FetchStockMetricFromStorePaged(ctx context.Context, symbol string, page, limit int) (map[string]any, error) {
	if s == nil {
		return nil, errors.New("sec engine is not configured")
	}
	if s.pgStore == nil {
		return nil, errors.New("postgres store is not configured")
	}
	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := s.pgStore.FetchRatios(ctx, symbol, limit+1, offset)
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
		"currency":       secCurrency,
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

func (s *SECFinancialEngine) FetchBasicFinancials(ctx context.Context, symbol string) (map[string]any, error) {
	return nil, errors.New("sec basic financials fetch is disabled; use /v1/sec/ratios")
}

func (s *SECFinancialEngine) FetchBasicFinancialsFromStore(ctx context.Context, symbol string) (map[string]any, error) {
	rawMetric, err := s.FetchStockMetricFromStore(ctx, symbol)
	if err != nil {
		return nil, err
	}
	metric, _ := rawMetric["metrics"].(map[string]any)

	revenue := toFloat(metric["revenueTTM"])
	netIncome := toFloat(metric["netIncomeTTM"])
	assets := toFloat(metric["totalAssets"])
	liabilities := toFloat(metric["totalLiabilities"])
	equity := toFloat(metric["totalEquity"])

	netMargin := safeRatio(netIncome, revenue)
	assetTurnover := safeRatio(revenue, assets)
	equityMultiplier := safeRatio(assets, equity)

	payload := map[string]any{
		"schema_version": 1,
		"source":         "store",
		"provider":       "marketlens",
		"currency":       "USD",
		"ingest_time":    rawMetric["updated_at"],
		"symbol":         normalizeSymbol(symbol),
		"metric": map[string]any{
			"netMargin":        netMargin,
			"assetTurnover":    assetTurnover,
			"equityMultiplier": equityMultiplier,
			"debtToEquity":     safeRatio(liabilities, equity),
			"roeTTM":           toFloat(metric["roeTTM"]),
			"roeTTMPercent":    toFloat(metric["roeTTMPercent"]),
			"revenueTTM":       revenue,
			"netIncomeTTM":     netIncome,
		},
	}
	return payload, nil
}

func (s *SECFinancialEngine) FetchEarningsFromStore(ctx context.Context, symbol string, limit int) ([]map[string]any, error) {
	payload, err := s.FetchEarningsFromStorePaged(ctx, symbol, 1, limit)
	if err != nil {
		return nil, err
	}
	rows, _ := payload["data"].([]map[string]any)
	if rows == nil {
		return []map[string]any{}, nil
	}
	return rows, nil
}

func (s *SECFinancialEngine) FetchEarningsFromStorePaged(ctx context.Context, symbol string, page, limit int) (map[string]any, error) {
	if s == nil {
		return nil, errors.New("sec engine is not configured")
	}
	if s.pgStore == nil {
		return nil, errors.New("postgres store is not configured")
	}
	symbol = normalizeSymbol(symbol)
	page, limit, offset := sanitizePagination(page, limit, 100, 1000)
	rows, ok, err := s.pgStore.FetchEarningsPage(ctx, symbol, limit+1, offset)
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
		"currency":       secCurrency,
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

func buildFinancialsReportedPayload(source, symbol string, rows []map[string]any) map[string]any {
	out := map[string]any{
		"schema_version": 1,
		"source":         source,
		"provider":       "marketlens",
		"currency":       "USD",
		"ingest_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"symbol":         symbol,
		"data":           []map[string]any{},
	}
	data := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		data = append(data, map[string]any{
			"symbol":   symbol,
			"period":   row["period"],
			"year":     row["year"],
			"quarter":  row["quarter"],
			"endDate":  row["report_date"],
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

func (s *SECFinancialEngine) fetchFinancialStatementsFromClickHouse(ctx context.Context, symbol, from, to string, limit int) ([]map[string]any, bool, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	conds := []string{
		"upper(instrument_id) = upper({symbol:String}) OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String})",
	}
	params := map[string]string{"symbol": symbol, "limit": strconv.Itoa(limit)}
	if strings.TrimSpace(from) != "" {
		conds = append(conds, "report_date >= {from:Date}")
		params["from"] = strings.TrimSpace(from)
	}
	if strings.TrimSpace(to) != "" {
		conds = append(conds, "report_date <= {to:Date}")
		params["to"] = strings.TrimSpace(to)
	}
	query := fmt.Sprintf(`SELECT
instrument_id,
toString(report_date) AS report_date,
period,
year,
quarter,
income_statement,
balance_sheet,
cash_flow,
updated_at
FROM %s.financial_statements
WHERE %s
ORDER BY report_date DESC, updated_at DESC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, strings.Join(conds, " AND "))
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params)
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return rows, true, nil
}

func (s *SECFinancialEngine) fetchRatiosFromClickHouse(ctx context.Context, symbol string) (map[string]any, bool, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	query := fmt.Sprintf(`SELECT
instrument_id,
toString(date) AS date,
metrics,
updated_at
FROM %s.ratios
WHERE
upper(instrument_id) = upper({symbol:String})
OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String})
ORDER BY date DESC, updated_at DESC
LIMIT 1
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase)
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"symbol": symbol,
	})
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return rows[0], true, nil
}

func (s *SECFinancialEngine) fetchEarningsFromClickHouse(ctx context.Context, symbol string, limit int) ([]map[string]any, bool, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, false, errors.New("symbol is required")
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	query := fmt.Sprintf(`SELECT
instrument_id,
period,
actual_eps,
estimate_eps,
surprise,
surprise_percent,
updated_at
FROM %s.earnings
WHERE
upper(instrument_id) = upper({symbol:String})
OR upper(arrayElement(splitByChar(':', instrument_id), 2)) = upper({symbol:String})
ORDER BY updated_at DESC, period DESC
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase)
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
		"symbol": symbol,
		"limit":  strconv.Itoa(limit),
	})
	if err != nil {
		return nil, false, err
	}
	if len(rows) == 0 {
		return nil, false, nil
	}
	return buildEarningsRows(rows), true, nil
}

func (s *SECFinancialEngine) PublishFilingEvents(ctx context.Context, symbol, from, to string, limit int) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	cik, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}
	sub, err := s.fetchSubmissions(ctx, cik)
	if err != nil {
		return nil, err
	}
	fromTS, toTS, err := parseOptionalDateRange(from, to)
	if err != nil {
		return nil, err
	}
	events := extractFilingEventsFromSubmissions(symbol, cik, sub, fromTS, toTS, limit)
	if len(events) == 0 {
		return map[string]any{
			"symbol":   symbol,
			"topic":    s.cfg.FilingsTopic,
			"published": 0,
			"data":     []secFilingEvent{},
		}, nil
	}
	if err := s.publishFilingEventsToKafka(ctx, events); err != nil {
		return nil, err
	}
	payload := map[string]any{
		"symbol":   symbol,
		"topic":    s.cfg.FilingsTopic,
		"published": len(events),
		"data":     events,
	}
	if perr := s.persist(ctx, "filings", "/stock/filings/events", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

func (s *SECFinancialEngine) FetchAllFilings(ctx context.Context, symbol, from, to string, limit int) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil, errors.New("symbol is required")
	}
	cik, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}
	sub, err := s.fetchSubmissions(ctx, cik)
	if err != nil {
		return nil, err
	}
	fromTS, toTS, err := parseOptionalDateRange(from, to)
	if err != nil {
		return nil, err
	}
	forms := sub.Filings.Recent.Form
	filedDates := sub.Filings.Recent.FilingDate
	accessions := sub.Filings.Recent.AccessionNumber
	primaryDocs := sub.Filings.Recent.PrimaryDocument

	n := len(forms)
	out := make([]secFilingRecord, 0, n)
	for i := 0; i < n; i++ {
		form := strings.ToUpper(strings.TrimSpace(safeAt(forms, i)))
		filed := strings.TrimSpace(safeAt(filedDates, i))
		accession := strings.TrimSpace(safeAt(accessions, i))
		if form == "" || filed == "" {
			continue
		}
		if !withinRange(filed, fromTS, toTS) && (fromTS != (time.Time{}) || toTS != (time.Time{})) {
			continue
		}
		out = append(out, secFilingRecord{
			Symbol:          symbol,
			CIK:             cik,
			Form:            form,
			Filed:           filed,
			Accession:       accession,
			PrimaryDocument: strings.TrimSpace(safeAt(primaryDocs, i)),
			Source:          "sec_submissions",
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Filed > out[j].Filed })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	payload := map[string]any{
		"symbol": symbol,
		"cik":    cik,
		"count":  len(out),
		"data":   out,
	}
	if perr := s.persist(ctx, "filings", "/stock/filings/all", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

// AutoPublishFilingEventsFromTrade publishes SEC filing events to Kafka for a symbol at most once per interval.
// It is safe to call from high-frequency trade paths.
func (s *SECFinancialEngine) AutoPublishFilingEventsFromTrade(ctx context.Context, symbol string) error {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil
	}
	now := time.Now().UTC()
	allowed, err := s.allowRealtimeFilingPublish(ctx, symbol, now, 24*time.Hour)
	if err != nil || !allowed {
		return err
	}
	from := now.AddDate(0, 0, -45).Format("2006-01-02")
	_, pubErr := s.PublishFilingEvents(ctx, symbol, from, "", 100)
	if pubErr != nil {
		s.clearRealtimeFilingPublishGate(ctx, symbol)
		return pubErr
	}
	return nil
}

func (s *SECFinancialEngine) FetchInsiderTransactions(ctx context.Context, symbol, from, to string) (map[string]any, error) {
	symbol = normalizeSymbol(symbol)
	_, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}
	fromTS, toTS, err := parseOptionalDateRange(from, to)
	if err != nil {
		return nil, err
	}
	data, bulkErr := s.fetchInsiderTransactionsFromBulk(ctx, symbol, fromTS, toTS)
	if len(data) == 0 {
		data, err = s.fetchInsiderTransactionsFromForm4(ctx, symbol, fromTS, toTS)
		if err != nil {
			if bulkErr != nil {
				return nil, fmt.Errorf("bulk insider dataset failed: %v; form4 fallback failed: %w", bulkErr, err)
			}
			return nil, err
		}
	}
	sort.Slice(data, func(i, j int) bool {
		return asString(data[i]["date"]) > asString(data[j]["date"])
	})

	payload := map[string]any{
		"symbol": symbol,
		"data":   data,
	}
	if perr := s.persist(ctx, "insider", "/stock/insider-transactions", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

func (s *SECFinancialEngine) FetchInsiderSentiment(ctx context.Context, symbol, from, to string) (map[string]any, error) {
	txPayload, err := s.FetchInsiderTransactions(ctx, symbol, from, to)
	if err != nil {
		return nil, err
	}
	rows, _ := txPayload["data"].([]map[string]any)
	if rows == nil {
		tmp, _ := txPayload["data"].([]any)
		rows = make([]map[string]any, 0, len(tmp))
		for _, v := range tmp {
			if m, ok := v.(map[string]any); ok {
				rows = append(rows, m)
			}
		}
	}

	buyVolume := 0.0
	sellVolume := 0.0
	buyCount := 0
	sellCount := 0
	for _, row := range rows {
		tt := strings.ToLower(strings.TrimSpace(asString(row["transactionType"])))
		shares := toFloat(row["shares"])
		if tt == "buy" {
			buyVolume += shares
			buyCount++
		} else if tt == "sell" {
			sellVolume += shares
			sellCount++
		}
	}
	totalVolume := buyVolume + sellVolume
	buyRatio := 0.0
	sellPressure := 0.0
	if totalVolume > 0 {
		buyRatio = buyVolume / totalVolume
		sellPressure = sellVolume / totalVolume
	}
	payload := map[string]any{
		"symbol": symbol,
		"metric": map[string]any{
			"insider_buy_volume": buyVolume,
			"insider_buy_ratio":  buyRatio,
			"insider_sell_pressure": sellPressure,
			"buy_count":             buyCount,
			"sell_count":            sellCount,
		},
	}
	if perr := s.persist(ctx, "insider", "/stock/insider-sentiment", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

type FundamentalSeriesPoint struct {
	Date       string  `json:"date"`
	Value      float64 `json:"value"`
	FiscalYear int     `json:"fiscalYear,omitempty"`
	FiscalPeriod string `json:"fiscalPeriod,omitempty"`
	FiledDate  string  `json:"filedDate,omitempty"`
	Unit       string  `json:"unit,omitempty"`
}

type FactorScreenFilter struct {
	ROEGTE          *float64
	DebtToEquityLTE *float64
	PEGTE           *float64
	PBLTE           *float64
	ROAGTE          *float64
	Limit           int
}

func (s *SECFinancialEngine) FetchFundamentalTimeseries(ctx context.Context, symbol, concept string, limit int) (map[string]any, error) {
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

	query := fmt.Sprintf(
		"SELECT end_date, value, fiscal_year, fiscal_period, filed_date, unit FROM %s.%s WHERE symbol = {symbol:String} AND concept = {concept:String} ORDER BY end_date ASC LIMIT %d FORMAT JSONEachRow",
		s.cfg.ClickHouseDatabase,
		s.cfg.TimeseriesTable,
		limit,
	)

	rows, err := s.clickhouseQueryJSONEachRow(
		ctx,
		query,
		map[string]string{
			"symbol":  symbol,
			"concept": concept,
		},
	)
	if err != nil {
		return nil, err
	}

	series := make([]FundamentalSeriesPoint, 0, len(rows))
	for _, row := range rows {
		series = append(series, FundamentalSeriesPoint{
			Date:         asString(row["end_date"]),
			Value:        toFloat(row["value"]),
			FiscalYear:   int(toFloat(row["fiscal_year"])),
			FiscalPeriod: asString(row["fiscal_period"]),
			FiledDate:    asString(row["filed_date"]),
			Unit:         asString(row["unit"]),
		})
	}

	return map[string]any{
		"symbol":  symbol,
		"concept": concept,
		"series":  series,
	}, nil
}

func (s *SECFinancialEngine) LoadUniverseFundamentals(ctx context.Context, symbols []string, workers int) (UniverseLoadSummary, error) {
	unique := uniqueSymbols(symbols)
	if len(unique) == 0 {
		return UniverseLoadSummary{}, nil
	}
	if workers <= 0 {
		workers = 20
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan string, workers*2)
	rows := make(chan timeseriesRow, workers*256)
	factorRows := make([]factorRow, 0, len(unique))
	var factorMu sync.Mutex
	var fetched atomic.Int64
	var failed atomic.Int64
	var wg sync.WaitGroup

	worker := func() {
		defer wg.Done()
		for symbol := range jobs {
			if runCtx.Err() != nil {
				return
			}
			cik, err := s.resolveCIK(runCtx, symbol)
			if err != nil {
				failed.Add(1)
				continue
			}
			facts, err := s.fetchCompanyFacts(runCtx, cik)
			if err != nil {
				failed.Add(1)
				continue
			}
			extracted := s.extractTimeseriesRows(symbol, facts)
			for _, row := range extracted {
				select {
				case <-runCtx.Done():
					return
				case rows <- row:
				}
			}
			factor, ferr := s.buildFactorRow(runCtx, symbol, facts)
			if ferr != nil {
				failed.Add(1)
				continue
			}
			factorMu.Lock()
			factorRows = append(factorRows, factor)
			factorMu.Unlock()
			fetched.Add(1)
		}
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker()
	}

	go func() {
		defer close(jobs)
		for _, symbol := range unique {
			select {
			case <-runCtx.Done():
				return
			case jobs <- symbol:
			}
		}
	}()

	go func() {
		wg.Wait()
		close(rows)
	}()

	timeseriesInserted, timeseriesErr := s.bulkInsertRowsParallel(runCtx, rows, 10000, 4)
	cancel()
	wg.Wait()
	factorInserted, factorsErr := s.bulkInsertFactorRowsSliceParallel(ctx, factorRows, 10000, 4)
	ftRows := make([]factorTimeseriesRow, 0, len(factorRows))
	for _, f := range factorRows {
		ftRows = append(ftRows, factorTimeseriesRow{
			Symbol:            f.Symbol,
			Timestamp:         time.Now().UTC().Format(time.RFC3339),
			AsOfDate:          f.AsOfDate,
			SharesOutstanding: f.SharesOutstanding,
			Revenue:           f.Revenue,
			NetIncome:         f.NetIncome,
			Assets:            f.Assets,
			Liabilities:       f.Liabilities,
			Equity:            f.Equity,
			EPS:               f.EPS,
			BookValuePerShare: f.BookValuePerShare,
			Price:             f.Price,
			MarketCap:         f.MarketCap,
			PE:                f.PE,
			PB:                f.PB,
			ROE:               f.ROE,
			ROA:               f.ROA,
			DebtToEquity:      f.DebtToEquity,
			RevenueGrowth:     f.RevenueGrowth,
			EPSGrowth:         f.EPSGrowth,
			ProfitMargin:      f.ProfitMargin,
			AssetTurnover:     f.AssetTurnover,
			UpdateSource:      "sec_refresh",
			IngestedAt:        time.Now().UTC().Format(time.RFC3339),
		})
	}
	factorTsErr := s.insertFactorTimeseriesRows(ctx, ftRows)
	summary := UniverseLoadSummary{
		TotalSymbols: int64(len(unique)),
		Fetched:      fetched.Load(),
		Failed:       failed.Load(),
		RowsInserted: timeseriesInserted,
		FactorRows:   factorInserted,
	}
	if timeseriesErr != nil {
		return summary, timeseriesErr
	}
	if factorsErr != nil {
		return summary, factorsErr
	}
	if factorTsErr != nil {
		return summary, factorTsErr
	}
	return summary, nil
}

func (s *SECFinancialEngine) ScreenFactors(ctx context.Context, filter FactorScreenFilter) (map[string]any, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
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
		s.cfg.ClickHouseDatabase,
		s.cfg.FactorsTable,
		strings.Join(conditions, " AND "),
		limit,
	)

	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, params)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"count": rowsLen(rows),
		"data":  rows,
	}, nil
}

func (s *SECFinancialEngine) Close() error {
	if s.rateTicker != nil {
		s.rateTicker.Stop()
	}
	if s.kafkaWriter != nil {
		_ = s.kafkaWriter.Close()
	}
	if s.redisClient != nil {
		_ = s.redisClient.Close()
	}
	if s.store != nil {
		return s.store.Close()
	}
	return nil
}

func (s *SECFinancialEngine) statementFacts(facts secCompanyFacts, statement string, from, to time.Time) ([]map[string]any, string, string) {
	targets := map[string][]string{
		"bs": {"Assets", "Liabilities", "StockholdersEquity"},
		"ic": {"Revenues", "NetIncomeLoss", "OperatingIncomeLoss"},
		"cf": {"NetCashProvidedByUsedInOperatingActivities", "NetCashProvidedByUsedInInvestingActivities", "NetCashProvidedByUsedInFinancingActivities"},
	}
	concepts := targets[statement]
	if len(concepts) == 0 {
		return []map[string]any{}, "", ""
	}

	out := make([]map[string]any, 0, len(concepts))
	forms := []string{}
	ends := []string{}
	for _, concept := range concepts {
		f := s.pickLatestFactByConcepts(facts, []string{concept}, from, to)
		if f == nil {
			continue
		}
		forms = append(forms, f.Form)
		ends = append(ends, f.End)
		out = append(out, map[string]any{
			"concept": concept,
			"label":   f.Label,
			"unit":    f.Unit,
			"value":   f.Value,
			"form":    f.Form,
			"endDate": f.End,
		})
	}
	return out, mostRecentForm(forms...), latestDate(ends...)
}

func (s *SECFinancialEngine) valueByConcepts(facts secCompanyFacts, concepts []string) float64 {
	f := s.pickLatestFactByConcepts(facts, concepts, time.Time{}, time.Time{})
	if f == nil {
		return 0
	}
	return f.Value
}

func (s *SECFinancialEngine) pickLatestFactByConcepts(facts secCompanyFacts, concepts []string, from, to time.Time) *normalizedFact {
	best := (*normalizedFact)(nil)
	bestTS := time.Time{}
	for _, concept := range concepts {
		n := s.pickLatestFact(facts, concept, from, to)
		if n == nil {
			continue
		}
		t := parseDate(n.End)
		if best == nil || t.After(bestTS) {
			best = n
			bestTS = t
		}
	}
	return best
}

func (s *SECFinancialEngine) pickLatestFact(facts secCompanyFacts, concept string, from, to time.Time) *normalizedFact {
	for taxonomy, concepts := range facts.Facts {
		if taxonomy != "us-gaap" && taxonomy != "dei" {
			continue
		}
		container, ok := concepts[concept]
		if !ok {
			continue
		}
		type candidate struct {
			unit string
			item secFactItem
		}
		candidates := []candidate{}
		for unit, entries := range container.Units {
			for _, entry := range entries {
				if entry.Form != "" && entry.Form != "10-K" && entry.Form != "10-Q" {
					continue
				}
				if !withinRange(entry.End, from, to) {
					continue
				}
				candidates = append(candidates, candidate{unit: unit, item: entry})
			}
		}
		if len(candidates) == 0 {
			continue
		}
		sort.Slice(candidates, func(i, j int) bool {
			left := parseDate(candidates[i].item.End)
			right := parseDate(candidates[j].item.End)
			return left.After(right)
		})
		selected := candidates[0]
		value := toFloat(selected.item.Val)
		return &normalizedFact{
			Concept: concept,
			Label:   container.Label,
			Unit:    selected.unit,
			Form:    selected.item.Form,
			End:     selected.item.End,
			Filed:   selected.item.Filed,
			Value:   value,
		}
	}
	return nil
}

func (s *SECFinancialEngine) ttmByConcepts(facts secCompanyFacts, concepts []string) float64 {
	bestSum := 0.0
	bestCount := 0
	for _, concept := range concepts {
		sum, count := ttmByConcept(facts, concept)
		if count > bestCount {
			bestCount = count
			bestSum = sum
		}
	}
	if bestCount < 4 {
		return 0
	}
	return bestSum
}

func ttmByConcept(facts secCompanyFacts, concept string) (float64, int) {
	type point struct {
		end   string
		filed string
		value float64
	}
	bestByEnd := map[string]point{}

	for taxonomy, concepts := range facts.Facts {
		if taxonomy != "us-gaap" && taxonomy != "dei" {
			continue
		}
		container, ok := concepts[concept]
		if !ok {
			continue
		}
		for _, entries := range container.Units {
			for _, entry := range entries {
				form := strings.TrimSpace(entry.Form)
				if form == "" || !strings.HasPrefix(form, "10-Q") {
					continue
				}
				if parseDate(entry.End).IsZero() {
					continue
				}
				p := point{
					end:   entry.End,
					filed: entry.Filed,
					value: toFloat(entry.Val),
				}
				prev, exists := bestByEnd[p.end]
				if !exists || parseDate(p.filed).After(parseDate(prev.filed)) {
					bestByEnd[p.end] = p
				}
			}
		}
	}

	points := make([]point, 0, len(bestByEnd))
	for _, p := range bestByEnd {
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool {
		return parseDate(points[i].end).After(parseDate(points[j].end))
	})
	if len(points) < 4 {
		return 0, len(points)
	}

	sum := 0.0
	for i := 0; i < 4; i++ {
		sum += points[i].value
	}
	return sum, 4
}

func (s *SECFinancialEngine) resolveCIK(ctx context.Context, symbol string) (string, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return "", errors.New("symbol is required")
	}

	s.tickerMapMu.RLock()
	if cik, ok := s.tickerToCIK[symbol]; ok && cik != "" && time.Now().UTC().Before(s.tickerMapTTL) {
		s.tickerMapMu.RUnlock()
		return cik, nil
	}
	s.tickerMapMu.RUnlock()

	s.tickerMapMu.Lock()
	defer s.tickerMapMu.Unlock()
	if cik, ok := s.tickerToCIK[symbol]; ok && cik != "" && time.Now().UTC().Before(s.tickerMapTTL) {
		return cik, nil
	}

	// Cross-process cache to avoid repeated SEC ticker-map downloads.
	cacheKey := "sec:ticker_map:v1"
	if cachedRaw, ok := s.getCachedJSON(ctx, cacheKey); ok && cachedRaw != "" {
		cached := map[string]string{}
		if err := json.Unmarshal([]byte(cachedRaw), &cached); err == nil && len(cached) > 0 {
			s.tickerToCIK = cached
			s.tickerMapTTL = time.Now().UTC().Add(24 * time.Hour)
			if cik := s.tickerToCIK[symbol]; cik != "" {
				return cik, nil
			}
		}
	}

	var payload map[string]secTickerRecord
	if err := s.getJSON(ctx, "/files/company_tickers.json", nil, &payload); err != nil {
		return "", err
	}

	next := make(map[string]string, len(payload))
	for _, row := range payload {
		ticker := normalizeSymbol(row.Ticker)
		if ticker == "" {
			continue
		}
		next[ticker] = zeroPadCIK(row.CIK)
	}
	s.tickerToCIK = next
	s.tickerMapTTL = time.Now().UTC().Add(24 * time.Hour)
	if raw, err := json.Marshal(next); err == nil {
		s.setCachedJSON(ctx, cacheKey, string(raw), 24*time.Hour)
	}

	cik := s.tickerToCIK[symbol]
	if cik == "" {
		return "", fmt.Errorf("symbol %s not found in SEC ticker map", symbol)
	}
	return cik, nil
}

func (s *SECFinancialEngine) fetchSubmissions(ctx context.Context, cik string) (secSubmissions, error) {
	var out secSubmissions
	err := s.getJSON(ctx, fmt.Sprintf("/submissions/CIK%s.json", cik), nil, &out)
	return out, err
}

func (s *SECFinancialEngine) fetchCompanyFacts(ctx context.Context, cik string) (secCompanyFacts, error) {
	var out secCompanyFacts
	cacheKey := "sec:facts:v2:CIK" + strings.TrimSpace(cik)
	if cached, ok := s.getCachedJSON(ctx, cacheKey); ok && cached != "" {
		if err := json.Unmarshal([]byte(cached), &out); err == nil {
			return out, nil
		}
	}
	err := s.getJSON(ctx, fmt.Sprintf("/api/xbrl/companyfacts/CIK%s.json", cik), nil, &out)
	if err == nil {
		if raw, mErr := json.Marshal(out); mErr == nil {
			s.setCachedJSON(ctx, cacheKey, string(raw), s.cfg.FactsCacheTTL)
		}
	}
	return out, err
}

func (s *SECFinancialEngine) fetchInsiderTransactionsFromBulk(ctx context.Context, symbol string, fromTS, toTS time.Time) ([]map[string]any, error) {
	quarters := insiderDatasetQuarters(fromTS, toTS)
	out := make([]map[string]any, 0, 256)
	var lastErr error
	for _, q := range quarters {
		quarterToken := fmt.Sprintf("%dq%d", q.Year, q.Quarter)
		cacheKey := "sec:insider_dataset:v1:" + quarterToken
		var zipBytes []byte
		if cached, ok := s.getCachedBytes(ctx, cacheKey); ok && len(cached) > 0 {
			zipBytes = cached
		}
		if len(zipBytes) == 0 {
		url := fmt.Sprintf("https://www.sec.gov/files/structureddata/data/insider-transactions-data-sets/%dq%d_form345.zip", q.Year, q.Quarter)
			downloaded, err := s.fetchURLBytes(ctx, url, "application/zip,application/octet-stream,*/*")
			if err != nil {
				lastErr = err
				continue
			}
			zipBytes = downloaded
			// Quarterly datasets are immutable after release; cache for long reuse.
			s.setCachedBytes(ctx, cacheKey, zipBytes, 30*24*time.Hour)
		}
		rows, err := parseInsiderBulkZip(zipBytes, symbol, fromTS, toTS)
		if err != nil {
			lastErr = err
			continue
		}
		out = append(out, rows...)
	}
	if len(out) > 0 {
		return out, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return out, nil
}

func (s *SECFinancialEngine) fetchInsiderTransactionsFromForm4(ctx context.Context, symbol string, fromTS, toTS time.Time) ([]map[string]any, error) {
	cik, err := s.resolveCIK(ctx, symbol)
	if err != nil {
		return nil, err
	}
	sub, err := s.fetchSubmissions(ctx, cik)
	if err != nil {
		return nil, err
	}
	forms := sub.Filings.Recent.Form
	filedDates := sub.Filings.Recent.FilingDate
	accessions := sub.Filings.Recent.AccessionNumber
	docs := sub.Filings.Recent.PrimaryDocument
	n := minInt(len(forms), len(filedDates), len(accessions))
	if len(docs) < n {
		n = len(docs)
	}
	data := make([]map[string]any, 0, 64)
	cikNoZeros := strings.TrimLeft(cik, "0")
	if cikNoZeros == "" {
		cikNoZeros = "0"
	}
	maxForm4 := 60
	form4Seen := 0
	for i := 0; i < n; i++ {
		form := strings.ToUpper(strings.TrimSpace(forms[i]))
		if form != "4" && form != "4/A" {
			continue
		}
		filed := strings.TrimSpace(filedDates[i])
		if !withinRange(filed, fromTS, toTS) && (fromTS != (time.Time{}) || toTS != (time.Time{})) {
			continue
		}
		acc := strings.ReplaceAll(strings.TrimSpace(accessions[i]), "-", "")
		if acc == "" {
			continue
		}
		doc := strings.TrimSpace(docs[i])
		if doc == "" {
			doc = "form4.xml"
		}
		xmlURL := fmt.Sprintf("https://www.sec.gov/Archives/edgar/data/%s/%s/%s", cikNoZeros, acc, path.Base(doc))
		form4, ferr := s.fetchForm4XML(ctx, xmlURL)
		if ferr != nil {
			continue
		}
		ownerName := ""
		if len(form4.ReportingOwners) > 0 {
			ownerName = strings.TrimSpace(form4.ReportingOwners[0].ReportingOwnerID.Name)
		}
		for _, tx := range form4.NonDerivativeTable.Transactions {
			date := strings.TrimSpace(tx.TransactionDate.Value)
			if !withinRange(date, fromTS, toTS) && (fromTS != (time.Time{}) || toTS != (time.Time{})) {
				continue
			}
			shares, _ := strconv.ParseFloat(strings.TrimSpace(tx.TransactionAmounts.TransactionShares.Value), 64)
			price, _ := strconv.ParseFloat(strings.TrimSpace(tx.TransactionAmounts.TransactionPricePerShare.Value), 64)
			ad := strings.ToUpper(strings.TrimSpace(tx.TransactionAmounts.TransactionAcquiredDisposedCode.Value))
			tt := "Unknown"
			if ad == "A" {
				tt = "Buy"
			} else if ad == "D" {
				tt = "Sell"
			}
			own := strings.ToUpper(strings.TrimSpace(tx.OwnershipNature.DirectOrIndirectOwnership.Value))
			ownType := "Unknown"
			if own == "D" {
				ownType = "Direct"
			} else if own == "I" {
				ownType = "Indirect"
			}
			data = append(data, map[string]any{
				"symbol":          symbol,
				"insider":         ownerName,
				"transactionType": tt,
				"shares":          shares,
				"price":           price,
				"date":            date,
				"ownershipType":   ownType,
				"form":            form,
				"transactionCode": strings.TrimSpace(tx.TransactionCoding.TransactionCode),
				"securityTitle":   strings.TrimSpace(tx.SecurityTitle.Value),
				"filedDate":       filed,
				"source":          "sec_form4",
			})
		}
		form4Seen++
		if form4Seen >= maxForm4 {
			break
		}
	}
	return data, nil
}

func parseInsiderBulkZip(zipBytes []byte, symbol string, fromTS, toTS time.Time) ([]map[string]any, error) {
	reader, err := zip.NewReader(bytes.NewReader(zipBytes), int64(len(zipBytes)))
	if err != nil {
		return nil, err
	}
	files := map[string]*zip.File{}
	for _, f := range reader.File {
		files[strings.ToUpper(path.Base(f.Name))] = f
	}
	subFile := files["SUBMISSION.tsv"]
	ownerFile := files["REPORTINGOWNER.tsv"]
	txFile := files["NONDERIV_TRANS.tsv"]
	if subFile == nil || txFile == nil {
		return nil, errors.New("bulk insider zip missing required TSV files")
	}
	subRows, err := parseSecTSV(subFile)
	if err != nil {
		return nil, err
	}
	ownerRows := []map[string]string{}
	if ownerFile != nil {
		ownerRows, _ = parseSecTSV(ownerFile)
	}
	txRows, err := parseSecTSV(txFile)
	if err != nil {
		return nil, err
	}
	symbol = normalizeSymbol(symbol)
	subByAccession := make(map[string]secBulkSubmissionRow, len(subRows))
	for _, row := range subRows {
		acc := cleanAccession(firstNonEmpty(row["ACCESSION_NUMBER"], row["ACCESSION-NUMBER"]))
		if acc == "" {
			continue
		}
		subByAccession[acc] = secBulkSubmissionRow{
			Accession: acc,
			Symbol:    normalizeSymbol(firstNonEmpty(row["ISSUERTRADINGSYMBOL"], row["ISSUER_TRADING_SYMBOL"])),
			FiledDate: normalizeSecDate(firstNonEmpty(row["FILING_DATE"], row["FILED_DATE"])),
			FormType:  strings.ToUpper(strings.TrimSpace(firstNonEmpty(row["DOCUMENT_TYPE"], row["FORM_TYPE"]))),
		}
	}
	ownerByAccession := make(map[string]secBulkOwnerRow, len(ownerRows))
	for _, row := range ownerRows {
		acc := cleanAccession(firstNonEmpty(row["ACCESSION_NUMBER"], row["ACCESSION-NUMBER"]))
		if acc == "" {
			continue
		}
		if _, exists := ownerByAccession[acc]; exists {
			continue
		}
		ownerByAccession[acc] = secBulkOwnerRow{
			Accession: acc,
			Name:      strings.TrimSpace(firstNonEmpty(row["RPTOWNERNAME"], row["REPORTING_OWNER_NAME"])),
		}
	}
	out := make([]map[string]any, 0, len(txRows))
	for _, row := range txRows {
		acc := cleanAccession(firstNonEmpty(row["ACCESSION_NUMBER"], row["ACCESSION-NUMBER"]))
		if acc == "" {
			continue
		}
		sub := subByAccession[acc]
		if sub.Symbol == "" || sub.Symbol != symbol {
			continue
		}
		date := normalizeSecDate(firstNonEmpty(row["TRANS_DATE"], row["TRANSACTION_DATE"]))
		if !withinRange(date, fromTS, toTS) && (fromTS != (time.Time{}) || toTS != (time.Time{})) {
			continue
		}
		if sub.FormType != "" && sub.FormType != "4" && sub.FormType != "4/A" {
			continue
		}
		txCode := strings.ToUpper(strings.TrimSpace(firstNonEmpty(row["TRANS_CODE"], row["TRANSACTION_CODE"])))
		transactionType := mapTransactionCode(txCode)
		shares := parseFlexibleFloat(firstNonEmpty(row["TRANS_SHARES"], row["TRANSACTION_SHARES"]))
		price := parseFlexibleFloat(firstNonEmpty(row["TRANS_PRICEPERSHARE"], row["TRANS_PRICE_PER_SHARE"]))
		own := strings.ToUpper(strings.TrimSpace(firstNonEmpty(
			row["DIRECT_OR_INDIRECT_OWNERSHIP"],
			row["DIRECT_INDIRECT_OWNERSHIP"],
			row["OWNERSHIP_NATURE"],
		)))
		ownershipType := "Unknown"
		if own == "D" {
			ownershipType = "Direct"
		} else if own == "I" {
			ownershipType = "Indirect"
		}
		insider := ownerByAccession[acc].Name
		out = append(out, map[string]any{
			"symbol":          symbol,
			"insider":         insider,
			"transactionType": transactionType,
			"shares":          shares,
			"price":           price,
			"date":            date,
			"ownershipType":   ownershipType,
			"form":            sub.FormType,
			"transactionCode": txCode,
			"securityTitle":   strings.TrimSpace(firstNonEmpty(row["SECURITY_TITLE"], row["SECURITYTITLE"])),
			"filedDate":       sub.FiledDate,
			"accession":       acc,
			"source":          "sec_bulk",
		})
	}
	return out, nil
}

func parseSecTSV(zf *zip.File) ([]map[string]string, error) {
	rc, err := zf.Open()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	reader := csv.NewReader(rc)
	reader.Comma = '\t'
	reader.FieldsPerRecord = -1
	reader.LazyQuotes = true
	header, err := reader.Read()
	if err != nil {
		return nil, err
	}
	for i := range header {
		header[i] = strings.TrimSpace(strings.ToUpper(header[i]))
	}
	out := make([]map[string]string, 0, 1024)
	for {
		row, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		item := map[string]string{}
		for i := 0; i < len(header) && i < len(row); i++ {
			item[header[i]] = strings.TrimSpace(row[i])
		}
		out = append(out, item)
	}
	return out, nil
}

func (s *SECFinancialEngine) fetchURLBytes(ctx context.Context, fullURL, accept string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := waitForRateLimit(ctx, s.rateLimiter); err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", s.cfg.UserAgent)
		req.Header.Set("Accept", accept)
		resp, err := s.client.Do(req)
		if err != nil {
			lastErr = err
			if attempt < 2 {
				_ = sleepWithContext(ctx, time.Second)
			}
			continue
		}
		if resp.StatusCode >= 400 {
			msg, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("request failed status=%d url=%s body=%s", resp.StatusCode, fullURL, strings.TrimSpace(string(msg)))
			if attempt < 2 {
				_ = sleepWithContext(ctx, time.Second)
			}
			continue
		}
		raw, rErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rErr != nil {
			lastErr = rErr
			if attempt < 2 {
				_ = sleepWithContext(ctx, time.Second)
			}
			continue
		}
		return raw, nil
	}
	if lastErr == nil {
		lastErr = errors.New("request failed")
	}
	return nil, lastErr
}

func extractFilingEventsFromSubmissions(symbol, cik string, sub secSubmissions, fromTS, toTS time.Time, limit int) []secFilingEvent {
	forms := sub.Filings.Recent.Form
	filedDates := sub.Filings.Recent.FilingDate
	accessions := sub.Filings.Recent.AccessionNumber
	n := minInt(len(forms), len(filedDates), len(accessions))
	if n == 0 {
		return nil
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	allowed := map[string]struct{}{
		"10-K": {},
		"10-Q": {},
		"8-K":  {},
	}
	out := make([]secFilingEvent, 0, minInt(limit, n))
	for i := 0; i < n; i++ {
		form := strings.ToUpper(strings.TrimSpace(forms[i]))
		if _, ok := allowed[form]; !ok {
			continue
		}
		filed := strings.TrimSpace(filedDates[i])
		if !withinRange(filed, fromTS, toTS) && (fromTS != (time.Time{}) || toTS != (time.Time{})) {
			continue
		}
		acc := strings.TrimSpace(accessions[i])
		if acc == "" {
			continue
		}
		out = append(out, secFilingEvent{
			Symbol:    symbol,
			CIK:       cik,
			Form:      form,
			Filed:     filed,
			Accession: acc,
			Source:    "sec_submissions",
		})
		if len(out) >= limit {
			break
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Filed > out[j].Filed })
	return out
}

func (s *SECFinancialEngine) publishFilingEventsToKafka(ctx context.Context, events []secFilingEvent) error {
	writer, err := s.getKafkaWriter()
	if err != nil {
		return err
	}
	msgs := make([]kafka.Message, 0, len(events))
	for _, ev := range events {
		raw, mErr := json.Marshal(ev)
		if mErr != nil {
			return mErr
		}
		msgs = append(msgs, kafka.Message{
			Key:   []byte(ev.Symbol),
			Value: raw,
			Time:  time.Now().UTC(),
		})
	}
	if len(msgs) == 0 {
		return nil
	}
	return writer.WriteMessages(ctx, msgs...)
}

func (s *SECFinancialEngine) getKafkaWriter() (*kafka.Writer, error) {
	s.kafkaWriterMu.Lock()
	defer s.kafkaWriterMu.Unlock()
	if s.kafkaWriter != nil {
		return s.kafkaWriter, nil
	}
	brokers := splitAndTrimCSV(s.cfg.KafkaBrokers)
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers are not configured")
	}
	topic := strings.TrimSpace(s.cfg.FilingsTopic)
	if topic == "" {
		return nil, errors.New("kafka filings topic is not configured")
	}
	s.kafkaWriter = &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		BatchSize:    200,
		BatchTimeout: 200 * time.Millisecond,
		Async:        true,
	}
	return s.kafkaWriter, nil
}

func (s *SECFinancialEngine) fetchForm4XML(ctx context.Context, fullURL string) (secForm4, error) {
	var out secForm4
	raw, err := s.fetchURLBytes(ctx, fullURL, "application/xml,text/xml,*/*")
	if err != nil {
		return out, err
	}
	if err := xml.Unmarshal(raw, &out); err != nil {
		return out, err
	}
	return out, nil
}

func (s *SECFinancialEngine) ensureTimeseriesCached(ctx context.Context, symbol string, facts secCompanyFacts) error {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil
	}
	markerKey := "sec:facts_processed:v2:" + symbol
	if s.redisClient != nil {
		if _, err := s.redisClient.Get(ctx, markerKey).Result(); err == nil {
			return nil
		}
	}
	if err := s.storeTimeseriesFromFacts(ctx, symbol, facts); err != nil {
		return err
	}
	if s.redisClient != nil {
		ttl := s.cfg.FactsCacheTTL
		if ttl <= 0 {
			ttl = 12 * time.Hour
		}
		_ = s.redisClient.Set(ctx, markerKey, "1", ttl).Err()
	}
	return nil
}

func (s *SECFinancialEngine) getJSON(ctx context.Context, path string, params map[string]string, out any) error {
	base := strings.TrimRight(s.cfg.BaseURL, "/")
	u, err := url.Parse(base + path)
	if err != nil {
		return err
	}
	q := u.Query()
	for k, v := range params {
		if strings.TrimSpace(v) != "" {
			q.Set(k, v)
		}
	}
	u.RawQuery = q.Encode()
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if err := waitForRateLimit(ctx, s.rateLimiter); err != nil {
			return err
		}

		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("User-Agent", s.cfg.UserAgent)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Host", "data.sec.gov")

		resp, callErr := s.client.Do(req)
		if callErr != nil {
			lastErr = callErr
			if attempt < 2 {
				if sleepErr := sleepWithContext(ctx, time.Second); sleepErr != nil {
					return sleepErr
				}
				continue
			}
			return callErr
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode >= 500 {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("sec transient failure path=%s status=%d", path, resp.StatusCode)
			if attempt < 2 {
				if sleepErr := sleepWithContext(ctx, time.Second); sleepErr != nil {
					return sleepErr
				}
				continue
			}
			return lastErr
		}

		if resp.StatusCode >= 400 {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			return fmt.Errorf("sec request failed path=%s status=%d", path, resp.StatusCode)
		}

		decodeErr := json.NewDecoder(resp.Body).Decode(out)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return decodeErr
		}
		return nil
	}
	if lastErr != nil {
		return lastErr
	}
	return errors.New("sec request failed with unknown error")
}

func (s *SECFinancialEngine) persist(ctx context.Context, category, endpoint, symbol string, payload any) error {
	if s.initErr != nil {
		return s.initErr
	}
	if s.store == nil {
		return errors.New("sec store is not initialized")
	}
	payloadWithCurrency := payload
	if m, ok := payload.(map[string]any); ok {
		copied := make(map[string]any, len(m)+1)
		for k, v := range m {
			copied[k] = v
		}
		copied["exchange"] = secExchange
		copied["currency"] = secCurrency
		payloadWithCurrency = copied
	}
	raw, err := json.Marshal(payloadWithCurrency)
	if err != nil {
		return err
	}
	return s.store.Save(ctx, storage.MarketDataRecord{
		Provider: "sec",
		Category: category,
		Endpoint: endpoint,
		Symbol:   strings.ToUpper(symbol),
		Payload:  raw,
		Fetched:  time.Now().UTC(),
	})
}

func parseOptionalDateRange(from, to string) (time.Time, time.Time, error) {
	var fromTS, toTS time.Time
	if strings.TrimSpace(from) != "" {
		t, err := time.Parse("2006-01-02", from)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid from date (expected YYYY-MM-DD): %w", err)
		}
		fromTS = t
	}
	if strings.TrimSpace(to) != "" {
		t, err := time.Parse("2006-01-02", to)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("invalid to date (expected YYYY-MM-DD): %w", err)
		}
		toTS = t
	}
	return fromTS, toTS, nil
}

func parseDate(raw string) time.Time {
	t, _ := time.Parse("2006-01-02", raw)
	return t
}

func withinRange(rawDate string, from, to time.Time) bool {
	if strings.TrimSpace(rawDate) == "" {
		return false
	}
	ts := parseDate(rawDate)
	if ts.IsZero() {
		return false
	}
	if !from.IsZero() && ts.Before(from) {
		return false
	}
	if !to.IsZero() && ts.After(to) {
		return false
	}
	return true
}

func mostRecentForm(forms ...string) string {
	for _, f := range forms {
		if f == "10-Q" {
			return "10-Q"
		}
	}
	for _, f := range forms {
		if f == "10-K" {
			return "10-K"
		}
	}
	if len(forms) > 0 {
		return forms[0]
	}
	return ""
}

func latestDate(values ...string) string {
	best := ""
	bestTS := time.Time{}
	for _, v := range values {
		ts := parseDate(v)
		if ts.IsZero() {
			continue
		}
		if best == "" || ts.After(bestTS) {
			best = v
			bestTS = ts
		}
	}
	return best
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
func safeRatio(numerator, denominator float64) float64 {
	if denominator == 0 {
		return 0
	}
	return numerator / denominator
}

func firstOrEmpty(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func zeroPadCIK(cik int) string {
	return fmt.Sprintf("%010d", cik)
}

func toFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case int32:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	case string:
		f, _ := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f
	default:
		return 0
	}
}

func toFloatStrict(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		s := strings.TrimSpace(n)
		if s == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(s, 64)
		return f, err == nil
	default:
		return 0, false
	}
}

func deriveIPODate(sub secSubmissions) string {
	forms := sub.Filings.Recent.Form
	dates := sub.Filings.Recent.FilingDate
	n := len(forms)
	if len(dates) < n {
		n = len(dates)
	}
	if n == 0 {
		return ""
	}

	targetForms := map[string]struct{}{
		"S-1":   {},
		"S-1/A": {},
		"F-1":   {},
		"F-1/A": {},
		"424B4": {},
	}

	best := ""
	bestTS := time.Time{}
	for i := 0; i < n; i++ {
		form := strings.ToUpper(strings.TrimSpace(forms[i]))
		if _, ok := targetForms[form]; !ok {
			continue
		}
		d := strings.TrimSpace(dates[i])
		ts := parseDate(d)
		if ts.IsZero() {
			continue
		}
		if best == "" || ts.Before(bestTS) {
			best = d
			bestTS = ts
		}
	}
	return best
}

func buildLogoURL(siteURL string) string {
	siteURL = strings.TrimSpace(siteURL)
	if siteURL == "" {
		return ""
	}
	u, err := url.Parse(siteURL)
	if err != nil {
		return ""
	}
	host := strings.TrimSpace(strings.ToLower(u.Hostname()))
	host = strings.TrimPrefix(host, "www.")
	if host == "" {
		return ""
	}
	return "https://logo.clearbit.com/" + host
}

func buildLogoFallbackURL(siteURL string) string {
	siteURL = strings.TrimSpace(siteURL)
	if siteURL == "" {
		return ""
	}
	u, err := url.Parse(siteURL)
	if err != nil {
		return ""
	}
	host := strings.TrimSpace(strings.ToLower(u.Hostname()))
	host = strings.TrimPrefix(host, "www.")
	if host == "" {
		return ""
	}
	// Lightweight fallback if the primary logo provider rate-limits.
	return "https://www.google.com/s2/favicons?sz=128&domain=" + host
}

func (s *SECFinancialEngine) storeTimeseriesFromFacts(ctx context.Context, symbol string, facts secCompanyFacts) error {
	extracted := s.extractTimeseriesRows(symbol, facts)
	if len(extracted) == 0 {
		return nil
	}
	return s.bulkInsertTimeseriesSlice(ctx, extracted, 1000)
}

func (s *SECFinancialEngine) extractTimeseriesRows(symbol string, facts secCompanyFacts) []timeseriesRow {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil
	}
	dedup := map[string]timeseriesRow{}
	for taxonomy, concepts := range facts.Facts {
		if taxonomy != "us-gaap" && taxonomy != "dei" {
			continue
		}
		for concept, container := range concepts {
			for unit, items := range container.Units {
				for _, item := range items {
					if item.End == "" || item.Filed == "" {
						continue
					}
					if item.Form != "" && item.Form != "10-Q" && item.Form != "10-K" && item.Form != "10-Q/A" && item.Form != "10-K/A" {
						continue
					}
					value, ok := toFloatStrict(item.Val)
					if !ok {
						continue
					}
					key := symbol + "|" + concept + "|" + item.End
					candidate := timeseriesRow{
						Symbol:       symbol,
						Concept:      concept,
						Value:        value,
						FiscalYear:   item.FY,
						FiscalPeriod: item.FP,
						EndDate:      item.End,
						FiledDate:    item.Filed,
						Form:         item.Form,
						Taxonomy:     taxonomy,
						Unit:         unit,
						IngestedAt:   time.Now().UTC().Format(time.RFC3339),
					}
					if prev, exists := dedup[key]; exists {
						if parseDate(candidate.FiledDate).After(parseDate(prev.FiledDate)) {
							dedup[key] = candidate
						}
						continue
					}
					dedup[key] = candidate
				}
			}
		}
	}
	if len(dedup) == 0 {
		return nil
	}
	keys := make([]string, 0, len(dedup))
	for k := range dedup {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]timeseriesRow, 0, len(keys))
	for _, k := range keys {
		out = append(out, dedup[k])
	}
	return out
}

func (s *SECFinancialEngine) bulkInsertTimeseriesSlice(ctx context.Context, rows []timeseriesRow, batchSize int) error {
	if len(rows) == 0 {
		return nil
	}
	if batchSize <= 0 {
		batchSize = 1000
	}
	rowsCh := make(chan timeseriesRow, len(rows))
	for _, row := range rows {
		rowsCh <- row
	}
	close(rowsCh)
	_, err := s.bulkInsertRows(ctx, rowsCh, batchSize)
	return err
}

func (s *SECFinancialEngine) bulkInsertFactorRowsSlice(ctx context.Context, rows []factorRow, batchSize int) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = 1000
	}
	rowsCh := make(chan factorRow, len(rows))
	for _, row := range rows {
		rowsCh <- row
	}
	close(rowsCh)
	return s.bulkInsertFactorRows(ctx, rowsCh, batchSize)
}

func (s *SECFinancialEngine) bulkInsertFactorRowsSliceParallel(ctx context.Context, rows []factorRow, batchSize, workers int) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = 10000
	}
	if workers <= 0 {
		workers = 4
	}
	batches := make(chan []byte, workers*2)
	errCh := make(chan error, 1)
	var total atomic.Int64
	var wg sync.WaitGroup
	workerFn := func() {
		defer wg.Done()
		query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
		for batch := range batches {
			if err := s.clickhouseExec(ctx, query, batch); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			lines := int64(bytes.Count(batch, []byte{'\n'}))
			total.Add(lines)
		}
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go workerFn()
	}
	sendErr := func(err error) (int64, error) {
		close(batches)
		wg.Wait()
		return total.Load(), err
	}
	var buf bytes.Buffer
	count := 0
	for _, row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return sendErr(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
		count++
		if count >= batchSize {
			payload := make([]byte, buf.Len())
			copy(payload, buf.Bytes())
			select {
			case err := <-errCh:
				return sendErr(err)
			case batches <- payload:
			}
			buf.Reset()
			count = 0
		}
	}
	if count > 0 {
		payload := make([]byte, buf.Len())
		copy(payload, buf.Bytes())
		select {
		case err := <-errCh:
			return sendErr(err)
		case batches <- payload:
		}
	}
	close(batches)
	wg.Wait()
	select {
	case err := <-errCh:
		return total.Load(), err
	default:
		return total.Load(), nil
	}
}

func (s *SECFinancialEngine) bulkInsertRowsParallel(ctx context.Context, rows <-chan timeseriesRow, batchSize, workers int) (int64, error) {
	if batchSize <= 0 {
		batchSize = 10000
	}
	if workers <= 0 {
		workers = 4
	}
	batches := make(chan []byte, workers*2)
	errCh := make(chan error, 1)
	var total atomic.Int64
	var wg sync.WaitGroup
	workerFn := func() {
		defer wg.Done()
		query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.TimeseriesTable)
		for batch := range batches {
			if err := s.clickhouseExec(ctx, query, batch); err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			lines := int64(bytes.Count(batch, []byte{'\n'}))
			total.Add(lines)
		}
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go workerFn()
	}
	sendErr := func(err error) (int64, error) {
		close(batches)
		wg.Wait()
		return total.Load(), err
	}
	var buf bytes.Buffer
	count := 0
	for row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return sendErr(err)
		}
		buf.Write(raw)
		buf.WriteByte('\n')
		count++
		if count >= batchSize {
			payload := make([]byte, buf.Len())
			copy(payload, buf.Bytes())
			select {
			case err := <-errCh:
				return sendErr(err)
			case batches <- payload:
			}
			buf.Reset()
			count = 0
		}
	}
	if count > 0 {
		payload := make([]byte, buf.Len())
		copy(payload, buf.Bytes())
		select {
		case err := <-errCh:
			return sendErr(err)
		case batches <- payload:
		}
	}
	close(batches)
	wg.Wait()
	select {
	case err := <-errCh:
		return total.Load(), err
	default:
		return total.Load(), nil
	}
}

func (s *SECFinancialEngine) bulkInsertRows(ctx context.Context, rows <-chan timeseriesRow, batchSize int) (int64, error) {
	if batchSize <= 0 {
		batchSize = 5000
	}
	var (
		buffer bytes.Buffer
		count  int
		total  int64
	)
	flush := func() error {
		if count == 0 {
			return nil
		}
		query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.TimeseriesTable)
		if err := s.clickhouseExec(ctx, query, buffer.Bytes()); err != nil {
			return err
		}
		total += int64(count)
		buffer.Reset()
		count = 0
		return nil
	}
	for row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return total, err
		}
		buffer.Write(raw)
		buffer.WriteByte('\n')
		count++
		if count >= batchSize {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}

func (s *SECFinancialEngine) storeFactorSnapshot(ctx context.Context, symbol string, facts secCompanyFacts, metric map[string]any) error {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil
	}

	price, hasPrice, err := s.getLatestTradePriceFromRedis(ctx, symbol)
	if err != nil {
		return err
	}
	sharesOutstanding := toFloat(metric["sharesOutstanding"])
	epsTTM := toFloat(metric["epsTTM"])
	bookValuePerShare := toFloat(metric["bookValuePerShareAnnual"])
	revenueTTM := toFloat(metric["revenueTTM"])
	netIncomeTTM := toFloat(metric["netIncomeTTM"])
	totalAssets := toFloat(metric["totalAssets"])
	totalLiabilities := toFloat(metric["totalLiabilities"])
	totalEquity := toFloat(metric["totalEquity"])
	roe := toFloat(metric["roeTTM"])
	debtToEquity := toFloat(metric["debtToEquity"])

	revenueGrowth, _ := growthByConcepts(facts, []string{"Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"})
	epsGrowth, _ := growthByConcepts(facts, []string{"EarningsPerShareBasic", "EarningsPerShareDiluted"})
	asOfDate := latestFundamentalFiledDate(facts)
	if asOfDate == "" {
		asOfDate = time.Now().UTC().Format("2006-01-02")
	}

	marketCap := 0.0
	if hasPrice && sharesOutstanding > 0 {
		marketCap = price * sharesOutstanding
	}

	pe := 0.0
	if hasPrice && epsTTM > 0 {
		pe = price / epsTTM
	}
	pb := 0.0
	if hasPrice && bookValuePerShare > 0 {
		pb = price / bookValuePerShare
	}
	roa := safeRatio(netIncomeTTM, totalAssets)
	profitMargin := safeRatio(netIncomeTTM, revenueTTM)
	assetTurnover := safeRatio(revenueTTM, totalAssets)

	row := map[string]any{
		"symbol":               symbol,
		"as_of_date":           asOfDate,
		"shares_outstanding":   sharesOutstanding,
		"revenue":              revenueTTM,
		"net_income":           netIncomeTTM,
		"assets":               totalAssets,
		"liabilities":          totalLiabilities,
		"equity":               totalEquity,
		"eps":                  epsTTM,
		"book_value_per_share": bookValuePerShare,
		"price":                price,
		"market_cap":           marketCap,
		"pe":                   pe,
		"pb":                   pb,
		"roe":                  roe,
		"roa":                  roa,
		"debt_to_equity":       debtToEquity,
		"revenue_growth":       revenueGrowth,
		"eps_growth":           epsGrowth,
		"profit_margin":        profitMargin,
		"asset_turnover":       assetTurnover,
		"ingested_at":          time.Now().UTC().Format(time.RFC3339),
	}

	raw, err := json.Marshal(row)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
	if err := s.clickhouseExec(ctx, query, append(raw, '\n')); err != nil {
		return err
	}
	prevQuery := fmt.Sprintf(`SELECT
price,market_cap,pe,pb,roe,roa,debt_to_equity,revenue_growth,eps_growth,profit_margin,asset_turnover
FROM %s.%s
WHERE symbol = {symbol:String}
ORDER BY as_of_date DESC, ingested_at DESC
LIMIT 1,1
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
	prevRows, _ := s.clickhouseQueryJSONEachRow(ctx, prevQuery, map[string]string{"symbol": symbol})
	if len(prevRows) > 0 {
		deltas := buildFactorDeltasFromRow(symbol, asString(row["as_of_date"]), time.Now().UTC(), "sec_refresh", prevRows[0], row)
		if err := s.insertFactorDeltas(ctx, deltas); err != nil {
			return err
		}
	}
	ft := factorTimeseriesRow{
		Symbol:            symbol,
		Timestamp:         time.Now().UTC().Format(time.RFC3339),
		AsOfDate:          asString(row["as_of_date"]),
		SharesOutstanding: toFloat(row["shares_outstanding"]),
		Revenue:           toFloat(row["revenue"]),
		NetIncome:         toFloat(row["net_income"]),
		Assets:            toFloat(row["assets"]),
		Liabilities:       toFloat(row["liabilities"]),
		Equity:            toFloat(row["equity"]),
		EPS:               toFloat(row["eps"]),
		BookValuePerShare: toFloat(row["book_value_per_share"]),
		Price:             toFloat(row["price"]),
		MarketCap:         toFloat(row["market_cap"]),
		PE:                toFloat(row["pe"]),
		PB:                toFloat(row["pb"]),
		ROE:               toFloat(row["roe"]),
		ROA:               toFloat(row["roa"]),
		DebtToEquity:      toFloat(row["debt_to_equity"]),
		RevenueGrowth:     toFloat(row["revenue_growth"]),
		EPSGrowth:         toFloat(row["eps_growth"]),
		ProfitMargin:      toFloat(row["profit_margin"]),
		AssetTurnover:     toFloat(row["asset_turnover"]),
		UpdateSource:      "sec_refresh",
		IngestedAt:        time.Now().UTC().Format(time.RFC3339),
	}
	return s.insertFactorTimeseriesRows(ctx, []factorTimeseriesRow{ft})
}

// UpdateRealtimeFactorsFromTrade recalculates price-sensitive factor fields from incoming trade ticks.
func (s *SECFinancialEngine) UpdateRealtimeFactorsFromTrade(ctx context.Context, symbol string, price float64, eventTime int64) error {
	symbol = normalizeSymbol(symbol)
	if symbol == "" || price <= 0 {
		return nil
	}
	// Auto-publish filing events stream in the background trade path (throttled per symbol).
	_ = s.AutoPublishFilingEventsFromTrade(ctx, symbol)
	ts := time.UnixMilli(eventTime).UTC()
	if eventTime <= 0 {
		ts = time.Now().UTC()
	}
	allowed, allowErr := s.allowRealtimeFactorUpdate(ctx, symbol, ts, s.cfg.RealtimeFactorMinInterval)
	if allowErr != nil {
		return allowErr
	}
	if !allowed {
		return nil
	}
	query := fmt.Sprintf(`SELECT
as_of_date,shares_outstanding,revenue,net_income,assets,liabilities,equity,eps,book_value_per_share,
price,market_cap,pe,pb,roe,roa,debt_to_equity,revenue_growth,eps_growth,profit_margin,asset_turnover
FROM %s.%s
WHERE symbol = {symbol:String}
ORDER BY as_of_date DESC, ingested_at DESC
LIMIT 1
FORMAT JSONEachRow`, s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
	rows, err := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{"symbol": symbol})
	if err != nil || len(rows) == 0 {
		return nil
	}
	prev := rows[0]
	sharesOutstanding := toFloat(prev["shares_outstanding"])
	prevMarketCap := toFloat(prev["market_cap"])
	marketCap := prevMarketCap
	if sharesOutstanding > 0 {
		marketCap = sharesOutstanding * price
	}
	eps := toFloat(prev["eps"])
	bvps := toFloat(prev["book_value_per_share"])
	pe := 0.0
	if eps > 0 {
		pe = price / eps
	}
	pb := 0.0
	if bvps > 0 {
		pb = price / bvps
	}
	asOfDate := strings.TrimSpace(asString(prev["as_of_date"]))
	if asOfDate == "" {
		asOfDate = ts.Format("2006-01-02")
	}
	row := factorRow{
		Symbol:            symbol,
		AsOfDate:          asOfDate,
		SharesOutstanding: sharesOutstanding,
		Revenue:           toFloat(prev["revenue"]),
		NetIncome:         toFloat(prev["net_income"]),
		Assets:            toFloat(prev["assets"]),
		Liabilities:       toFloat(prev["liabilities"]),
		Equity:            toFloat(prev["equity"]),
		EPS:               eps,
		BookValuePerShare: bvps,
		Price:             price,
		MarketCap:         marketCap,
		PE:                pe,
		PB:                pb,
		ROE:               toFloat(prev["roe"]),
		ROA:               toFloat(prev["roa"]),
		DebtToEquity:      toFloat(prev["debt_to_equity"]),
		RevenueGrowth:     toFloat(prev["revenue_growth"]),
		EPSGrowth:         toFloat(prev["eps_growth"]),
		ProfitMargin:      toFloat(prev["profit_margin"]),
		AssetTurnover:     toFloat(prev["asset_turnover"]),
		IngestedAt:        time.Now().UTC().Format(time.RFC3339),
	}
	raw, mErr := json.Marshal(row)
	if mErr != nil {
		return mErr
	}
	insertFactorsQuery := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
	if err := s.clickhouseExec(ctx, insertFactorsQuery, append(raw, '\n')); err != nil {
		return err
	}
	deltas := buildFactorDeltasFromFactor(symbol, asOfDate, ts, "trade_recalc", prev, row)
	if err := s.insertFactorDeltas(ctx, deltas); err != nil {
		return err
	}
	tsRow := factorTimeseriesRow{
		Symbol:            row.Symbol,
		Timestamp:         ts.Format(time.RFC3339),
		AsOfDate:          row.AsOfDate,
		SharesOutstanding: row.SharesOutstanding,
		Revenue:           row.Revenue,
		NetIncome:         row.NetIncome,
		Assets:            row.Assets,
		Liabilities:       row.Liabilities,
		Equity:            row.Equity,
		EPS:               row.EPS,
		BookValuePerShare: row.BookValuePerShare,
		Price:             row.Price,
		MarketCap:         row.MarketCap,
		PE:                row.PE,
		PB:                row.PB,
		ROE:               row.ROE,
		ROA:               row.ROA,
		DebtToEquity:      row.DebtToEquity,
		RevenueGrowth:     row.RevenueGrowth,
		EPSGrowth:         row.EPSGrowth,
		ProfitMargin:      row.ProfitMargin,
		AssetTurnover:     row.AssetTurnover,
		UpdateSource:      "trade_recalc",
		IngestedAt:        time.Now().UTC().Format(time.RFC3339),
	}
	return s.insertFactorTimeseriesRows(ctx, []factorTimeseriesRow{tsRow})
}

func (s *SECFinancialEngine) buildFactorRow(ctx context.Context, symbol string, facts secCompanyFacts) (factorRow, error) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return factorRow{}, nil
	}

	metric := s.computeMetricFromFacts(facts)
	asOfDate := latestFundamentalFiledDate(facts)
	if asOfDate == "" {
		asOfDate = time.Now().UTC().Format("2006-01-02")
	}
	price, hasPrice, err := s.getPriceAsOfDateFromClickHouse(ctx, symbol, asOfDate)
	if err != nil {
		return factorRow{}, err
	}
	if !hasPrice {
		latestPrice, ok, latestErr := s.getLatestTradePriceFromRedis(ctx, symbol)
		if latestErr != nil {
			return factorRow{}, latestErr
		}
		if ok {
			price = latestPrice
			hasPrice = true
		}
	}
	sharesOutstanding := toFloat(metric["sharesOutstanding"])
	epsTTM := toFloat(metric["epsTTM"])
	bookValuePerShare := toFloat(metric["bookValuePerShareAnnual"])
	revenueTTM := toFloat(metric["revenueTTM"])
	netIncomeTTM := toFloat(metric["netIncomeTTM"])
	totalAssets := toFloat(metric["totalAssets"])
	totalLiabilities := toFloat(metric["totalLiabilities"])
	totalEquity := toFloat(metric["totalEquity"])
	roe := toFloat(metric["roeTTM"])
	debtToEquity := toFloat(metric["debtToEquity"])

	revenueGrowth, _ := growthByConcepts(facts, []string{"Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"})
	epsGrowth, _ := growthByConcepts(facts, []string{"EarningsPerShareBasic", "EarningsPerShareDiluted"})

	marketCap := 0.0
	if hasPrice && sharesOutstanding > 0 {
		marketCap = price * sharesOutstanding
	}

	pe := 0.0
	if hasPrice && epsTTM > 0 {
		pe = price / epsTTM
	}
	pb := 0.0
	if hasPrice && bookValuePerShare > 0 {
		pb = price / bookValuePerShare
	}
	roa := safeRatio(netIncomeTTM, totalAssets)
	profitMargin := safeRatio(netIncomeTTM, revenueTTM)
	assetTurnover := safeRatio(revenueTTM, totalAssets)

	return factorRow{
		Symbol:            symbol,
		AsOfDate:          asOfDate,
		SharesOutstanding: sharesOutstanding,
		Revenue:           revenueTTM,
		NetIncome:         netIncomeTTM,
		Assets:            totalAssets,
		Liabilities:       totalLiabilities,
		Equity:            totalEquity,
		EPS:               epsTTM,
		BookValuePerShare: bookValuePerShare,
		Price:             price,
		MarketCap:         marketCap,
		PE:                pe,
		PB:                pb,
		ROE:               roe,
		ROA:               roa,
		DebtToEquity:      debtToEquity,
		RevenueGrowth:     revenueGrowth,
		EPSGrowth:         epsGrowth,
		ProfitMargin:      profitMargin,
		AssetTurnover:     assetTurnover,
		IngestedAt:        time.Now().UTC().Format(time.RFC3339),
	}, nil
}

func (s *SECFinancialEngine) computeMetricFromFacts(facts secCompanyFacts) map[string]any {
	revenue := s.valueByConcepts(facts, []string{"Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"})
	netIncome := s.valueByConcepts(facts, []string{"NetIncomeLoss", "ProfitLoss"})
	assets := s.valueByConcepts(facts, []string{"Assets"})
	liabilities := s.valueByConcepts(facts, []string{"Liabilities"})
	equity := s.valueByConcepts(facts, []string{"StockholdersEquity", "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"})
	shares := s.valueByConcepts(facts, []string{"EntityCommonStockSharesOutstanding", "WeightedAverageNumberOfSharesOutstandingBasic"})
	eps := s.valueByConcepts(facts, []string{"EarningsPerShareBasic", "EarningsPerShareDiluted"})
	revenueTTM := s.ttmByConcepts(facts, []string{"Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"})
	netIncomeTTM := s.ttmByConcepts(facts, []string{"NetIncomeLoss", "ProfitLoss"})
	epsTTM := s.ttmByConcepts(facts, []string{"EarningsPerShareBasic", "EarningsPerShareDiluted"})
	if revenueTTM == 0 {
		revenueTTM = revenue
	}
	if netIncomeTTM == 0 {
		netIncomeTTM = netIncome
	}
	if epsTTM == 0 {
		epsTTM = eps
	}
	if equity == 0 && assets > 0 && liabilities > 0 {
		equity = assets - liabilities
	}
	roe := safeRatio(netIncomeTTM, equity)
	debtToEquity := safeRatio(liabilities, equity)
	bookValuePerShare := safeRatio(equity, shares)

	return map[string]any{
		"revenueTTM":             revenueTTM,
		"netIncomeTTM":           netIncomeTTM,
		"totalAssets":            assets,
		"totalLiabilities":       liabilities,
		"totalEquity":            equity,
		"roeTTM":                 roe,
		"roeTTMPercent":          roe * 100.0,
		"debtToEquity":           debtToEquity,
		"epsTTM":                 epsTTM,
		"revenueLatest":          revenue,
		"netIncomeLatest":        netIncome,
		"epsLatest":              eps,
		"bookValuePerShareAnnual": bookValuePerShare,
		"sharesOutstanding":       shares,
	}
}

func (s *SECFinancialEngine) bulkInsertFactorRows(ctx context.Context, rows <-chan factorRow, batchSize int) (int64, error) {
	if batchSize <= 0 {
		batchSize = 1000
	}
	var (
		buffer bytes.Buffer
		count  int
		total  int64
	)
	flush := func() error {
		if count == 0 {
			return nil
		}
		query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.FactorsTable)
		if err := s.clickhouseExec(ctx, query, buffer.Bytes()); err != nil {
			return err
		}
		total += int64(count)
		buffer.Reset()
		count = 0
		return nil
	}

	for row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return total, err
		}
		buffer.Write(raw)
		buffer.WriteByte('\n')
		count++
		if count >= batchSize {
			if err := flush(); err != nil {
				return total, err
			}
		}
	}
	if err := flush(); err != nil {
		return total, err
	}
	return total, nil
}

func (s *SECFinancialEngine) insertFactorTimeseriesRows(ctx context.Context, rows []factorTimeseriesRow) error {
	if len(rows) == 0 {
		return nil
	}
	var b strings.Builder
	for _, row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, s.cfg.FactorTimeseriesTable)
	return s.clickhouseExec(ctx, query, []byte(b.String()))
}

func (s *SECFinancialEngine) insertFactorDeltas(ctx context.Context, rows []factorDeltaRow) error {
	if len(rows) == 0 {
		return nil
	}
	var b strings.Builder
	for _, row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			return err
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	query := fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", s.cfg.ClickHouseDatabase, defaultFactorDeltasTable)
	return s.clickhouseExec(ctx, query, []byte(b.String()))
}

func buildFactorDeltasFromFactor(symbol, asOfDate string, ts time.Time, source string, prev map[string]any, next factorRow) []factorDeltaRow {
	nextMap := map[string]float64{
		"price":          next.Price,
		"market_cap":     next.MarketCap,
		"pe":             next.PE,
		"pb":             next.PB,
		"roe":            next.ROE,
		"roa":            next.ROA,
		"debt_to_equity": next.DebtToEquity,
		"revenue_growth": next.RevenueGrowth,
		"eps_growth":     next.EPSGrowth,
		"profit_margin":  next.ProfitMargin,
		"asset_turnover": next.AssetTurnover,
	}
	return buildFactorDeltas(symbol, asOfDate, ts, source, prev, nextMap)
}

func buildFactorDeltasFromRow(symbol, asOfDate string, ts time.Time, source string, prev map[string]any, next map[string]any) []factorDeltaRow {
	nextMap := map[string]float64{
		"price":          toFloat(next["price"]),
		"market_cap":     toFloat(next["market_cap"]),
		"pe":             toFloat(next["pe"]),
		"pb":             toFloat(next["pb"]),
		"roe":            toFloat(next["roe"]),
		"roa":            toFloat(next["roa"]),
		"debt_to_equity": toFloat(next["debt_to_equity"]),
		"revenue_growth": toFloat(next["revenue_growth"]),
		"eps_growth":     toFloat(next["eps_growth"]),
		"profit_margin":  toFloat(next["profit_margin"]),
		"asset_turnover": toFloat(next["asset_turnover"]),
	}
	return buildFactorDeltas(symbol, asOfDate, ts, source, prev, nextMap)
}

func buildFactorDeltas(symbol, asOfDate string, ts time.Time, source string, prev map[string]any, next map[string]float64) []factorDeltaRow {
	out := make([]factorDeltaRow, 0, len(next))
	for field, newValue := range next {
		oldValue := toFloat(prev[field])
		if almostEqualFloat(oldValue, newValue) {
			continue
		}
		out = append(out, factorDeltaRow{
			Symbol:       symbol,
			Timestamp:    ts.UTC().Format(time.RFC3339),
			AsOfDate:     asOfDate,
			Field:        field,
			OldValue:     oldValue,
			NewValue:     newValue,
			UpdateSource: source,
			IngestedAt:   time.Now().UTC().Format(time.RFC3339),
		})
	}
	return out
}

func growthByConcepts(facts secCompanyFacts, concepts []string) (float64, bool) {
	bestGrowth := 0.0
	bestOK := false
	for _, concept := range concepts {
		g, ok := growthByConcept(facts, concept)
		if ok {
			bestGrowth = g
			bestOK = true
			break
		}
	}
	return bestGrowth, bestOK
}

func growthByConcept(facts secCompanyFacts, concept string) (float64, bool) {
	type point struct {
		end   string
		filed string
		value float64
		fy    int
		fp    string
		form  string
	}
	bestByPeriod := map[string]point{}

	for taxonomy, concepts := range facts.Facts {
		if taxonomy != "us-gaap" && taxonomy != "dei" {
			continue
		}
		container, ok := concepts[concept]
		if !ok {
			continue
		}
		for _, entries := range container.Units {
			for _, entry := range entries {
				form := strings.TrimSpace(entry.Form)
				if form == "" || (!strings.HasPrefix(form, "10-Q") && !strings.HasPrefix(form, "10-K")) {
					continue
				}
				if parseDate(entry.End).IsZero() {
					continue
				}
				v, ok := toFloatStrict(entry.Val)
				if !ok {
					continue
				}
				p := point{
					end:   entry.End,
					filed: entry.Filed,
					value: v,
					fy:    entry.FY,
					fp:    strings.TrimSpace(strings.ToUpper(entry.FP)),
					form:  form,
				}
				periodKey := fmt.Sprintf("%d|%s", p.fy, p.fp)
				prev, exists := bestByPeriod[periodKey]
				if !exists || parseDate(p.filed).After(parseDate(prev.filed)) {
					bestByPeriod[periodKey] = p
				}
			}
		}
	}

	points := make([]point, 0, len(bestByPeriod))
	for _, p := range bestByPeriod {
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool {
		return parseDate(points[i].end).After(parseDate(points[j].end))
	})
	if len(points) < 2 {
		return 0, false
	}
	current := points[0]
	var previous *point
	// YoY preference: same fiscal period in previous fiscal year.
	if current.fy > 0 && current.fp != "" {
		key := fmt.Sprintf("%d|%s", current.fy-1, current.fp)
		if p, ok := bestByPeriod[key]; ok {
			previous = &p
		}
	}
	// Fallback to most recent prior period if YoY peer is unavailable.
	if previous == nil {
		for i := 1; i < len(points); i++ {
			if parseDate(points[i].end).Before(parseDate(current.end)) {
				previous = &points[i]
				break
			}
		}
	}
	if previous == nil || previous.value <= 0 {
		return 0, false
	}
	return (current.value - previous.value) / previous.value, true
}

func latestFundamentalFiledDate(facts secCompanyFacts) string {
	target := []string{
		"Revenues",
		"RevenueFromContractWithCustomerExcludingAssessedTax",
		"NetIncomeLoss",
		"ProfitLoss",
		"Assets",
		"Liabilities",
		"StockholdersEquity",
		"StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
		"EarningsPerShareBasic",
		"EarningsPerShareDiluted",
	}
	best := ""
	bestTS := time.Time{}
	for _, concept := range target {
		f := pickLatestFactAcrossTaxonomies(facts, concept)
		if f == nil {
			continue
		}
		ts := parseDate(f.Filed)
		if ts.IsZero() {
			continue
		}
		if best == "" || ts.After(bestTS) {
			best = f.Filed
			bestTS = ts
		}
	}
	return best
}

func pickLatestFactAcrossTaxonomies(facts secCompanyFacts, concept string) *normalizedFact {
	best := (*normalizedFact)(nil)
	bestTS := time.Time{}
	for taxonomy, concepts := range facts.Facts {
		if taxonomy != "us-gaap" && taxonomy != "dei" {
			continue
		}
		container, ok := concepts[concept]
		if !ok {
			continue
		}
		for unit, entries := range container.Units {
			for _, entry := range entries {
				form := strings.TrimSpace(entry.Form)
				if form != "" && !strings.HasPrefix(form, "10-Q") && !strings.HasPrefix(form, "10-K") {
					continue
				}
				filedTS := parseDate(entry.Filed)
				if filedTS.IsZero() {
					continue
				}
				n := &normalizedFact{
					Concept: concept,
					Label:   container.Label,
					Unit:    unit,
					Form:    entry.Form,
					End:     entry.End,
					Filed:   entry.Filed,
					Value:   toFloat(entry.Val),
				}
				if best == nil || filedTS.After(bestTS) {
					best = n
					bestTS = filedTS
				}
			}
		}
	}
	return best
}

func (s *SECFinancialEngine) getPriceAsOfDateFromClickHouse(ctx context.Context, symbol, asOfDate string) (float64, bool, error) {
	symbol = normalizeSymbol(symbol)
	asOfTS, err := time.Parse("2006-01-02", strings.TrimSpace(asOfDate))
	if err != nil || symbol == "" {
		return 0, false, nil
	}
	cutoff := asOfTS.Add(24*time.Hour - time.Millisecond).UnixMilli()
	candidates := symbolLookupCandidates(symbol)
	for _, candidate := range candidates {
		query := fmt.Sprintf(
			"SELECT price FROM %s.%s WHERE symbol = {symbol:String} AND event_type = 't' AND event_time <= {cutoff:Int64} ORDER BY event_time DESC LIMIT 1 FORMAT JSONEachRow",
			s.cfg.ClickHouseTicksDB,
			s.cfg.ClickHouseTicksTable,
		)
		rows, qErr := s.clickhouseQueryJSONEachRow(ctx, query, map[string]string{
			"symbol": candidate,
			"cutoff": strconv.FormatInt(cutoff, 10),
		})
		if qErr != nil {
			continue
		}
		if len(rows) == 0 {
			continue
		}
		price, ok := asFloat(rows[0]["price"])
		if ok && price > 0 {
			return price, true, nil
		}
	}
	return 0, false, nil
}

func (s *SECFinancialEngine) clickhouseExec(ctx context.Context, query string, body []byte) error {
	endpoint := strings.TrimRight(s.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return errors.New("clickhouse endpoint is not configured")
	}
	client := s.chClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	var (
		requestBody []byte
		isGzipped   bool
	)
	if len(body) > 0 {
		compressed, cErr := gzipCompress(body)
		if cErr == nil {
			requestBody = compressed
			isGzipped = true
		} else {
			requestBody = body
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(requestBody))
	if err != nil {
		return err
	}
	if isGzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	q := req.URL.Query()
	q.Set("query", query)
	req.URL.RawQuery = q.Encode()
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		msg, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("clickhouse request failed status=%d query=%s body=%s", resp.StatusCode, query, strings.TrimSpace(string(msg)))
	}
	if err := s.mirrorClickHouseInsertToPostgres(ctx, query, body); err != nil {
		return err
	}
	return nil
}

func (s *SECFinancialEngine) mirrorClickHouseInsertToPostgres(ctx context.Context, query string, body []byte) error {
	if s.pgStore == nil || len(body) == 0 {
		return nil
	}
	table := insertTableName(query)
	if table == "" {
		return nil
	}
	switch table {
	case strings.ToLower(s.cfg.TimeseriesTable):
		return s.insertSECRowsIntoPostgres(ctx, "fundamentals_timeseries", body)
	case strings.ToLower(s.cfg.FactorsTable):
		return s.insertSECRowsIntoPostgres(ctx, "fundamental_factors", body)
	case strings.ToLower(s.cfg.FactorTimeseriesTable):
		return s.insertSECRowsIntoPostgres(ctx, "factor_timeseries", body)
	case strings.ToLower(defaultFactorDeltasTable):
		return s.insertSECRowsIntoPostgres(ctx, "factor_deltas", body)
	default:
		return nil
	}
}

func insertTableName(query string) string {
	raw := strings.TrimSpace(query)
	upper := strings.ToUpper(raw)
	pos := strings.Index(upper, "INSERT INTO")
	if pos < 0 {
		return ""
	}
	rest := strings.TrimSpace(raw[pos+len("INSERT INTO"):])
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return ""
	}
	ref := strings.Trim(fields[0], "`\"")
	if idx := strings.Index(ref, "("); idx >= 0 {
		ref = ref[:idx]
	}
	if dot := strings.LastIndex(ref, "."); dot >= 0 {
		ref = ref[dot+1:]
	}
	return strings.ToLower(strings.TrimSpace(ref))
}

func (s *SECFinancialEngine) insertSECRowsIntoPostgres(ctx context.Context, table string, body []byte) error {
	scanner := bufio.NewScanner(bytes.NewReader(body))
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 10*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		row := map[string]any{}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return err
		}
		if err := s.insertSECPostgresRow(ctx, table, row); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (s *SECFinancialEngine) insertSECPostgresRow(ctx context.Context, table string, row map[string]any) error {
	switch table {
	case "fundamentals_timeseries":
		const q = `INSERT INTO fundamentals_timeseries
		(symbol, concept, value, fiscal_year, fiscal_period, end_date, filed_date, form, taxonomy, unit, ingested_at)
		VALUES ($1, $2, $3, $4, $5, $6::date, $7::date, $8, $9, $10, $11::timestamptz)`
		return s.pgStore.Exec(ctx, q,
			pgTextOrNil(row["symbol"]),
			pgTextOrNil(row["concept"]),
			toFloat(row["value"]),
			pgIntOrNil(row["fiscal_year"]),
			pgTextOrNil(row["fiscal_period"]),
			pgTextOrNil(row["end_date"]),
			pgTextOrNil(row["filed_date"]),
			pgTextOrNil(row["form"]),
			pgTextOrNil(row["taxonomy"]),
			pgTextOrNil(row["unit"]),
			pgTextOrNil(row["ingested_at"]),
		)
	case "fundamental_factors":
		const q = `INSERT INTO fundamental_factors
		(symbol, as_of_date, shares_outstanding, revenue, net_income, assets, liabilities, equity, eps, book_value_per_share, price, market_cap, pe, pb, roe, roa, debt_to_equity, revenue_growth, eps_growth, profit_margin, asset_turnover, ingested_at)
		VALUES ($1, $2::date, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22::timestamptz)
		ON CONFLICT (symbol, as_of_date) DO UPDATE SET
			shares_outstanding = EXCLUDED.shares_outstanding,
			revenue = EXCLUDED.revenue,
			net_income = EXCLUDED.net_income,
			assets = EXCLUDED.assets,
			liabilities = EXCLUDED.liabilities,
			equity = EXCLUDED.equity,
			eps = EXCLUDED.eps,
			book_value_per_share = EXCLUDED.book_value_per_share,
			price = EXCLUDED.price,
			market_cap = EXCLUDED.market_cap,
			pe = EXCLUDED.pe,
			pb = EXCLUDED.pb,
			roe = EXCLUDED.roe,
			roa = EXCLUDED.roa,
			debt_to_equity = EXCLUDED.debt_to_equity,
			revenue_growth = EXCLUDED.revenue_growth,
			eps_growth = EXCLUDED.eps_growth,
			profit_margin = EXCLUDED.profit_margin,
			asset_turnover = EXCLUDED.asset_turnover,
			ingested_at = EXCLUDED.ingested_at`
		return s.pgStore.Exec(ctx, q,
			pgTextOrNil(row["symbol"]),
			pgTextOrNil(row["as_of_date"]),
			pgFloatOrNil(row["shares_outstanding"]),
			pgFloatOrNil(row["revenue"]),
			pgFloatOrNil(row["net_income"]),
			pgFloatOrNil(row["assets"]),
			pgFloatOrNil(row["liabilities"]),
			pgFloatOrNil(row["equity"]),
			pgFloatOrNil(row["eps"]),
			pgFloatOrNil(row["book_value_per_share"]),
			pgFloatOrNil(row["price"]),
			pgFloatOrNil(row["market_cap"]),
			pgFloatOrNil(row["pe"]),
			pgFloatOrNil(row["pb"]),
			pgFloatOrNil(row["roe"]),
			pgFloatOrNil(row["roa"]),
			pgFloatOrNil(row["debt_to_equity"]),
			pgFloatOrNil(row["revenue_growth"]),
			pgFloatOrNil(row["eps_growth"]),
			pgFloatOrNil(row["profit_margin"]),
			pgFloatOrNil(row["asset_turnover"]),
			pgTextOrNil(row["ingested_at"]),
		)
	case "factor_timeseries":
		const q = `INSERT INTO factor_timeseries
		(symbol, ts, as_of_date, shares_outstanding, revenue, net_income, assets, liabilities, equity, eps, book_value_per_share, price, market_cap, pe, pb, roe, roa, debt_to_equity, revenue_growth, eps_growth, profit_margin, asset_turnover, update_source, ingested_at)
		VALUES ($1, $2::timestamptz, $3::date, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24::timestamptz)`
		return s.pgStore.Exec(ctx, q,
			pgTextOrNil(row["symbol"]),
			pgTextOrNil(row["ts"]),
			pgTextOrNil(row["as_of_date"]),
			pgFloatOrNil(row["shares_outstanding"]),
			pgFloatOrNil(row["revenue"]),
			pgFloatOrNil(row["net_income"]),
			pgFloatOrNil(row["assets"]),
			pgFloatOrNil(row["liabilities"]),
			pgFloatOrNil(row["equity"]),
			pgFloatOrNil(row["eps"]),
			pgFloatOrNil(row["book_value_per_share"]),
			pgFloatOrNil(row["price"]),
			pgFloatOrNil(row["market_cap"]),
			pgFloatOrNil(row["pe"]),
			pgFloatOrNil(row["pb"]),
			pgFloatOrNil(row["roe"]),
			pgFloatOrNil(row["roa"]),
			pgFloatOrNil(row["debt_to_equity"]),
			pgFloatOrNil(row["revenue_growth"]),
			pgFloatOrNil(row["eps_growth"]),
			pgFloatOrNil(row["profit_margin"]),
			pgFloatOrNil(row["asset_turnover"]),
			pgTextOrNil(row["update_source"]),
			pgTextOrNil(row["ingested_at"]),
		)
	case "factor_deltas":
		const q = `INSERT INTO factor_deltas
		(symbol, ts, as_of_date, field, old_value, new_value, update_source, ingested_at)
		VALUES ($1, $2::timestamptz, $3::date, $4, $5, $6, $7, $8::timestamptz)`
		return s.pgStore.Exec(ctx, q,
			pgTextOrNil(row["symbol"]),
			pgTextOrNil(row["ts"]),
			pgTextOrNil(row["as_of_date"]),
			pgTextOrNil(row["field"]),
			pgFloatOrNil(row["old_value"]),
			pgFloatOrNil(row["new_value"]),
			pgTextOrNil(row["update_source"]),
			pgTextOrNil(row["ingested_at"]),
		)
	default:
		return nil
	}
}

func pgTextOrNil(v any) any {
	s := strings.TrimSpace(asString(v))
	if s == "" || strings.EqualFold(s, "<nil>") {
		return nil
	}
	return s
}

func pgFloatOrNil(v any) any {
	if f, ok := asFloat(v); ok {
		return f
	}
	return nil
}

func pgIntOrNil(v any) any {
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i)
		}
	}
	s := strings.TrimSpace(asString(v))
	if s == "" || strings.EqualFold(s, "<nil>") {
		return nil
	}
	i, err := strconv.Atoi(s)
	if err != nil {
		return nil
	}
	return i
}

func (s *SECFinancialEngine) clickhouseQueryJSONEachRow(ctx context.Context, query string, params map[string]string) ([]map[string]any, error) {
	endpoint := strings.TrimRight(s.cfg.ClickHouseEndpoint, "/")
	if endpoint == "" {
		return nil, errors.New("clickhouse endpoint is not configured")
	}
	client := s.chClient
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

func waitForRateLimit(ctx context.Context, ch <-chan time.Time) error {
	if ch == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *SECFinancialEngine) getLatestTradePriceFromRedis(ctx context.Context, symbol string) (float64, bool, error) {
	if s.redisClient == nil {
		return 0, false, nil
	}
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return 0, false, nil
	}

	streams := []string{}
	primary := strings.TrimSpace(s.cfg.TradeStreamKey)
	if primary != "" {
		streams = append(streams, primary)
	}
	// Backward compatibility for legacy deployments and provider-specific websocket keys.
	streams = append(
		streams,
		"market.price.latest",
		"market.price",
		"market.trades.latest",
		"market.alpaca.latest_price",
		"market.latest_price",
	)
	seen := map[string]struct{}{}
	for _, stream := range streams {
		stream = strings.TrimSpace(stream)
		if stream == "" {
			continue
		}
		if _, ok := seen[stream]; ok {
			continue
		}
		seen[stream] = struct{}{}
		for _, candidate := range symbolLookupCandidates(symbol) {
			raw, err := s.redisClient.HGet(ctx, stream, candidate).Result()
			if err != nil {
				if errors.Is(err, redis.Nil) {
					continue
				}
				return 0, false, err
			}
			if strings.TrimSpace(raw) == "" {
				continue
			}
			// Fast path: if value is directly numeric (HSET market.price AAPL 191.22).
			if direct, pErr := strconv.ParseFloat(strings.TrimSpace(raw), 64); pErr == nil && direct > 0 {
				return direct, true, nil
			}

			payload := map[string]any{}
			if err := json.Unmarshal([]byte(raw), &payload); err != nil {
				return 0, false, err
			}
			eventType := strings.TrimSpace(strings.ToLower(asString(payload["event_type"])))
			if eventType != "" && eventType != "t" {
				continue
			}
			price, ok := asFloat(payload["price"])
			if ok && price > 0 {
				return price, true, nil
			}
		}
	}
	return 0, false, nil
}

func (s *SECFinancialEngine) getCachedJSON(ctx context.Context, key string) (string, bool) {
	if s.redisClient == nil || strings.TrimSpace(key) == "" {
		return "", false
	}
	rawBytes, err := s.redisClient.Get(ctx, key).Bytes()
	if err != nil {
		return "", false
	}
	if len(rawBytes) == 0 {
		return "", false
	}
	if decoded, derr := gzipDecompress(rawBytes); derr == nil {
		return decoded, strings.TrimSpace(decoded) != ""
	}
	raw := string(rawBytes)
	return raw, strings.TrimSpace(raw) != ""
}

func (s *SECFinancialEngine) setCachedJSON(ctx context.Context, key, raw string, ttl time.Duration) {
	if s.redisClient == nil || strings.TrimSpace(key) == "" || strings.TrimSpace(raw) == "" {
		return
	}
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	compressed, err := gzipCompress([]byte(raw))
	if err != nil {
		_ = s.redisClient.Set(ctx, key, raw, ttl).Err()
		return
	}
	_ = s.redisClient.Set(ctx, key, compressed, ttl).Err()
}

func (s *SECFinancialEngine) getCachedBytes(ctx context.Context, key string) ([]byte, bool) {
	if s.redisClient == nil || strings.TrimSpace(key) == "" {
		return nil, false
	}
	raw, err := s.redisClient.Get(ctx, key).Bytes()
	if err != nil || len(raw) == 0 {
		return nil, false
	}
	if decoded, derr := gzipDecompressBytes(raw); derr == nil && len(decoded) > 0 {
		return decoded, true
	}
	return raw, true
}

func (s *SECFinancialEngine) setCachedBytes(ctx context.Context, key string, data []byte, ttl time.Duration) {
	if s.redisClient == nil || strings.TrimSpace(key) == "" || len(data) == 0 {
		return
	}
	if ttl <= 0 {
		ttl = 12 * time.Hour
	}
	compressed, err := gzipCompress(data)
	if err != nil {
		_ = s.redisClient.Set(ctx, key, data, ttl).Err()
		return
	}
	_ = s.redisClient.Set(ctx, key, compressed, ttl).Err()
}

func asString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case int32:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	case []byte:
		f, err := strconv.ParseFloat(strings.TrimSpace(string(n)), 64)
		return f, err == nil
	default:
		f, err := strconv.ParseFloat(strings.TrimSpace(fmt.Sprintf("%v", v)), 64)
		return f, err == nil
	}
}

func formatFloatParam(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func rowsLen(rows []map[string]any) int {
	return len(rows)
}

func safeAt(values []string, idx int) string {
	if idx < 0 || idx >= len(values) {
		return ""
	}
	return values[idx]
}

type yearQuarter struct {
	Year    int
	Quarter int
}

func insiderDatasetQuarters(fromTS, toTS time.Time) []yearQuarter {
	now := time.Now().UTC()
	if toTS.IsZero() || toTS.After(now) {
		toTS = now
	}
	if fromTS.IsZero() {
		fromTS = toTS.AddDate(0, -6, 0)
	}
	if fromTS.After(toTS) {
		fromTS, toTS = toTS, fromTS
	}
	start := time.Date(fromTS.Year(), quarterStartMonth(fromTS), 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(toTS.Year(), quarterStartMonth(toTS), 1, 0, 0, 0, 0, time.UTC)
	out := make([]yearQuarter, 0, 8)
	for d := start; !d.After(end); d = d.AddDate(0, 3, 0) {
		out = append(out, yearQuarter{Year: d.Year(), Quarter: quarterNumber(d)})
	}
	// SEC often publishes with some delay; include previous quarter for resiliency.
	if len(out) > 0 {
		first := out[0]
		prev := previousQuarter(first)
		out = append([]yearQuarter{prev}, out...)
	}
	// Keep work bounded for large ranges.
	if len(out) > 12 {
		out = out[len(out)-12:]
	}
	return out
}

func quarterStartMonth(t time.Time) time.Month {
	switch {
	case t.Month() <= 3:
		return 1
	case t.Month() <= 6:
		return 4
	case t.Month() <= 9:
		return 7
	default:
		return 10
	}
}

func quarterNumber(t time.Time) int {
	switch {
	case t.Month() <= 3:
		return 1
	case t.Month() <= 6:
		return 2
	case t.Month() <= 9:
		return 3
	default:
		return 4
	}
}

func previousQuarter(q yearQuarter) yearQuarter {
	if q.Quarter > 1 {
		return yearQuarter{Year: q.Year, Quarter: q.Quarter - 1}
	}
	return yearQuarter{Year: q.Year - 1, Quarter: 4}
}

func cleanAccession(v string) string {
	return strings.ReplaceAll(strings.TrimSpace(v), "-", "")
}

func normalizeSecDate(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if t, err := time.Parse("2006-01-02", raw); err == nil {
		return t.Format("2006-01-02")
	}
	if t, err := time.Parse("02-Jan-2006", raw); err == nil {
		return t.Format("2006-01-02")
	}
	if t, err := time.Parse("02-JAN-2006", strings.ToUpper(raw)); err == nil {
		return t.Format("2006-01-02")
	}
	return raw
}

func mapTransactionCode(code string) string {
	code = strings.ToUpper(strings.TrimSpace(code))
	switch code {
	case "P":
		return "Buy"
	case "S":
		return "Sell"
	default:
		return "Unknown"
	}
}

func parseFlexibleFloat(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	raw = strings.ReplaceAll(raw, ",", "")
	f, _ := strconv.ParseFloat(raw, 64)
	return f
}

func minInt(values ...int) int {
	if len(values) == 0 {
		return 0
	}
	m := values[0]
	for i := 1; i < len(values); i++ {
		if values[i] < m {
			m = values[i]
		}
	}
	return m
}

func almostEqualFloat(a, b float64) bool {
	const eps = 1e-9
	if a > b {
		return a-b <= eps
	}
	return b-a <= eps
}

func uniqueSymbols(symbols []string) []string {
	set := make(map[string]struct{}, len(symbols))
	for _, symbol := range symbols {
		normalized := normalizeSymbol(symbol)
		if normalized == "" {
			continue
		}
		set[normalized] = struct{}{}
	}
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for symbol := range set {
		out = append(out, symbol)
	}
	sort.Strings(out)
	return out
}

func normalizeSymbol(symbol string) string {
	s := strings.ToUpper(strings.TrimSpace(symbol))
	s = strings.ReplaceAll(s, ".", "-")
	return s
}

func symbolLookupCandidates(symbol string) []string {
	normalized := normalizeSymbol(symbol)
	candidates := []string{normalized}
	if strings.Contains(normalized, "-") {
		alt := strings.ReplaceAll(normalized, "-", ".")
		if alt != normalized {
			candidates = append(candidates, alt)
		}
	}
	return candidates
}

func splitAndTrimCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		v := strings.TrimSpace(p)
		if v == "" {
			continue
		}
		out = append(out, v)
	}
	return out
}

func (s *SECFinancialEngine) allowRealtimeFactorUpdate(ctx context.Context, symbol string, now time.Time, minInterval time.Duration) (bool, error) {
	if minInterval <= 0 {
		minInterval = 5 * time.Second
	}
	if s.redisClient != nil {
		key := "sec:factor_update:v1:" + normalizeSymbol(symbol)
		ok, err := s.redisClient.SetNX(ctx, key, now.UnixMilli(), minInterval).Result()
		if err != nil {
			return false, err
		}
		return ok, nil
	}

	s.realtimeFactorMu.Lock()
	defer s.realtimeFactorMu.Unlock()
	last, exists := s.lastRealtimeFactorPush[symbol]
	if exists && now.Sub(last) < minInterval {
		return false, nil
	}
	s.lastRealtimeFactorPush[symbol] = now
	return true, nil
}

func (s *SECFinancialEngine) allowRealtimeFilingPublish(ctx context.Context, symbol string, now time.Time, minInterval time.Duration) (bool, error) {
	if minInterval <= 0 {
		minInterval = 24 * time.Hour
	}
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return false, nil
	}
	if s.redisClient != nil {
		key := "sec:filings_publish:v1:" + symbol
		ok, err := s.redisClient.SetNX(ctx, key, now.UnixMilli(), minInterval).Result()
		if err != nil {
			return false, err
		}
		return ok, nil
	}
	s.realtimeFilingMu.Lock()
	defer s.realtimeFilingMu.Unlock()
	last, exists := s.lastRealtimeFilingPush[symbol]
	if exists && now.Sub(last) < minInterval {
		return false, nil
	}
	s.lastRealtimeFilingPush[symbol] = now
	return true, nil
}

func (s *SECFinancialEngine) clearRealtimeFilingPublishGate(ctx context.Context, symbol string) {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return
	}
	if s.redisClient != nil {
		_ = s.redisClient.Del(ctx, "sec:filings_publish:v1:"+symbol).Err()
		return
	}
	s.realtimeFilingMu.Lock()
	defer s.realtimeFilingMu.Unlock()
	delete(s.lastRealtimeFilingPush, symbol)
}

func gzipCompress(data []byte) ([]byte, error) {
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	if _, err := zw.Write(data); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func gzipDecompress(data []byte) (string, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	defer zr.Close()
	decoded, err := io.ReadAll(zr)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

func gzipDecompressBytes(data []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	return io.ReadAll(zr)
}





