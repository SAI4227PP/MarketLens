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
	Strategy string
	Horizon  string
	Exchange string
	Currency string
	Sector   string
	LongN    int
	ShortN   int
	Persist  bool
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
	table, anchor, asOfExpr, rankCol, peRankCol := resolveAlphaSource(cfg.Horizon)
	params := map[string]string{}
	whereParts := []string{fmt.Sprintf("r.%s = (SELECT max(%s) FROM %s.%s)", anchor, anchor, a.cfg.ClickHouseDatabase, table)}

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

	primaryOrderLong, primaryOrderShort, factor := resolveStrategyOrder(cfg.Strategy, rankCol, peRankCol)
	whereClause := strings.Join(whereParts, " AND ")
	longRows, err := a.querySide(ctx, table, asOfExpr, whereClause, params, cfg.LongN, "LONG", primaryOrderLong, factor)
	if err != nil {
		return nil, err
	}
	shortRows, err := a.querySide(ctx, table, asOfExpr, whereClause, params, cfg.ShortN, "SHORT", primaryOrderShort, factor)
	if err != nil {
		return nil, err
	}

	signals := make([]map[string]any, 0, len(longRows)+len(shortRows))
	signals = append(signals, longRows...)
	signals = append(signals, shortRows...)

	inserted := 0
	if cfg.Persist && len(signals) > 0 {
		if err := a.persistSignals(ctx, signals); err != nil {
			return nil, err
		}
		inserted = len(signals)
	}

	return map[string]any{
		"source":    "clickhouse",
		"strategy":  cfg.Strategy,
		"horizon":   cfg.Horizon,
		"exchange":  cfg.Exchange,
		"currency":  cfg.Currency,
		"sector":    cfg.Sector,
		"count":     len(signals),
		"longCount": len(longRows),
		"shortCount": len(shortRows),
		"persisted": cfg.Persist,
		"inserted":  inserted,
		"rows":      signals,
	}, nil
}

func (a *AlphaEngine) querySide(
	ctx context.Context,
	table, asOfExpr, whereClause string,
	params map[string]string,
	limit int,
	signal, orderExpr, factor string,
) ([]map[string]any, error) {
	if limit <= 0 {
		return nil, nil
	}
	qp := cloneStringMap(params)
	qp["limit"] = strconv.Itoa(limit)
	qp["signal"] = signal
	qp["strategy"] = factor
	query := fmt.Sprintf(`SELECT
%s AS as_of,
toString(r.date) AS trade_date,
r.exchange AS exchange,
r.currency AS currency,
r.symbol AS symbol,
{strategy:String} AS factor,
{signal:String} AS signal,
if(r.%s <= 1, 1.0, greatest(0.01, 1.0 - ((toFloat64(r.%s) - 1.0) / 1000.0))) AS confidence,
r.score AS score,
if('%s' = 'intraday', 'intraday', if('%s' = 'daily', 'daily', 'sector')) AS horizon
FROM %s.%s AS r
WHERE %s
ORDER BY %s
LIMIT {limit:UInt32}
FORMAT JSONEachRow`, asOfExpr, rankConfidenceCol(orderExpr), rankConfidenceCol(orderExpr), tableHorizon(table), tableHorizon(table), a.cfg.ClickHouseDatabase, table, whereClause, orderExpr)
	return a.queryClient.QueryJSONEachRow(ctx, query, qp, limit)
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
	cfg.Strategy = strings.ToLower(strings.TrimSpace(cfg.Strategy))
	if cfg.Strategy == "" {
		cfg.Strategy = "momentum"
	}
	switch cfg.Strategy {
	case "momentum", "quality", "value":
	default:
		return AlphaSignalRequest{}, fmt.Errorf("invalid strategy: %s", cfg.Strategy)
	}
	cfg.Horizon = strings.ToLower(strings.TrimSpace(cfg.Horizon))
	if cfg.Horizon == "" {
		cfg.Horizon = "intraday"
	}
	switch cfg.Horizon {
	case "intraday", "daily", "sector":
	default:
		return AlphaSignalRequest{}, fmt.Errorf("invalid horizon: %s", cfg.Horizon)
	}
	cfg.Exchange = strings.ToUpper(strings.TrimSpace(cfg.Exchange))
	cfg.Currency = strings.ToUpper(strings.TrimSpace(cfg.Currency))
	cfg.Sector = strings.TrimSpace(cfg.Sector)
	if cfg.Horizon == "sector" && cfg.Sector == "" {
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

func resolveStrategyOrder(strategy, rankCol, peRankCol string) (string, string, string) {
	switch strategy {
	case "quality":
		return fmt.Sprintf("%s ASC, score DESC, symbol ASC", rankCol), fmt.Sprintf("%s DESC, score ASC, symbol ASC", rankCol), "quality"
	case "value":
		return fmt.Sprintf("%s ASC, score DESC, symbol ASC", peRankCol), fmt.Sprintf("%s DESC, score ASC, symbol ASC", peRankCol), "value"
	default:
		return "score DESC, symbol ASC", "score ASC, symbol ASC", "momentum"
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

func rankConfidenceCol(orderExpr string) string {
	if strings.HasPrefix(orderExpr, "sector_roe_rank") {
		return "sector_roe_rank"
	}
	if strings.HasPrefix(orderExpr, "pe_rank") {
		return "pe_rank"
	}
	if strings.HasPrefix(orderExpr, "sector_pe_rank") {
		return "sector_pe_rank"
	}
	if strings.HasPrefix(orderExpr, "roe_rank") {
		return "roe_rank"
	}
	return "roe_rank"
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
