package secengine

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"marketlens/data/storage"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type SECFinancialEngineConfig struct {
	BaseURL              string
	UserAgent            string
	RedisAddr            string
	RedisTTL             time.Duration
	TradeStreamKey       string
	PostgresDSN          string
	ClickHouseEndpoint   string
	ClickHouseDatabase   string
	ClickHouseRestTable  string
	ClickHouseTicksDB    string
	ClickHouseTicksTable string
	TimeseriesTable      string
	FactorsTable         string
	FactsCacheTTL        time.Duration
}

const defaultFundamentalsTimeseriesTable = "fundamentals_timeseries"
const defaultFundamentalFactorsTable = "fundamental_factors"

type SECFinancialEngine struct {
	cfg          SECFinancialEngineConfig
	client       *http.Client
	redisClient  *redis.Client
	chClient     *http.Client
	rateTicker   *time.Ticker
	rateLimiter  <-chan time.Time
	store        storage.RecordStore
	initErr      error
	tickerMapMu  sync.RWMutex
	tickerToCIK  map[string]string
	tickerMapTTL time.Time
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
			Form       []string `json:"form"`
			FilingDate []string `json:"filingDate"`
		} `json:"recent"`
	} `json:"filings"`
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
		cfg.PostgresDSN = "postgres://marketlens:marketlens@localhost:5432/finnhub_market?sslmode=disable"
	}
	if cfg.TradeStreamKey == "" {
		cfg.TradeStreamKey = "market.finnhub.latest_price"
	}
	if cfg.ClickHouseEndpoint == "" {
		cfg.ClickHouseEndpoint = "http://localhost:8123"
	}
	if cfg.ClickHouseDatabase == "" {
		cfg.ClickHouseDatabase = "finnhub_market"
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
	// Keep SEC engine aligned with shared ClickHouse bootstrap table naming
	// unless explicitly overridden by config/env.
	if strings.TrimSpace(cfg.TimeseriesTable) == "" {
		cfg.TimeseriesTable = defaultFundamentalsTimeseriesTable
	}
	if strings.TrimSpace(cfg.FactorsTable) == "" {
		cfg.FactorsTable = defaultFundamentalFactorsTable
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
			if err := chStore.Setup(context.Background()); err != nil {
				initErr = fmt.Errorf("sec clickhouse setup failed: %w", err)
			} else {
				composed = storage.NewCompositeStore(redisStore, pgStore, chStore)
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
		initErr:     initErr,
		tickerToCIK: map[string]string{},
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
		"ipoDate":              deriveIPODate(sub),
		"cik":                  cik,
	}
	if perr := s.persist(ctx, "fundamentals", "/company/profile2", symbol, profile); perr != nil {
		return nil, perr
	}
	return profile, nil
}

func (s *SECFinancialEngine) FetchStockMetric(ctx context.Context, symbol string) (map[string]any, error) {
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

	metric := s.computeMetricFromFacts(facts)
	if err := s.storeFactorSnapshot(ctx, symbol, facts, metric); err != nil {
		return nil, err
	}
	payload := map[string]any{
		"schema_version": 1,
		"source":         "sec",
		"provider":       "sec",
		"currency":       "USD",
		"ingest_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"symbol":         symbol,
		"metric":         metric,
	}
	if perr := s.persist(ctx, "fundamentals", "/stock/metric", symbol, payload); perr != nil {
		return nil, perr
	}
	return payload, nil
}

func (s *SECFinancialEngine) FetchBasicFinancials(ctx context.Context, symbol string) (map[string]any, error) {
	rawMetric, err := s.FetchStockMetric(ctx, symbol)
	if err != nil {
		return nil, err
	}
	metric, _ := rawMetric["metric"].(map[string]any)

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
		"source":         "sec",
		"provider":       "sec",
		"currency":       "USD",
		"ingest_time":    time.Now().UTC().Format(time.RFC3339Nano),
		"symbol":         symbol,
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
	if perr := s.persist(ctx, "fundamentals", "/company/basic-financials", strings.ToUpper(symbol), payload); perr != nil {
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

	timeseriesInserted, timeseriesErr := s.bulkInsertRows(runCtx, rows, 5000)
	cancel()
	wg.Wait()
	factorInserted, factorsErr := s.bulkInsertFactorRowsSlice(ctx, factorRows, 1000)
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
	raw, err := json.Marshal(payload)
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
		"as_of_date":           time.Now().UTC().Format("2006-01-02"),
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
	return s.clickhouseExec(ctx, query, append(raw, '\n'))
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
	return nil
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

	stream := strings.TrimSpace(s.cfg.TradeStreamKey)
	if stream == "" {
		return 0, false, nil
	}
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
