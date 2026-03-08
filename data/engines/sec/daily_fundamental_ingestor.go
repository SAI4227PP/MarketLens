package secengine

import (
	"context"
	"errors"
	"sort"
)

type DailyFundamentalIngestor struct {
	engine *SECFinancialEngine
}

type IngestSummary struct {
	TotalSymbols      int64 `json:"totalSymbols"`
	Succeeded         int64 `json:"succeeded"`
	Failed            int64 `json:"failed"`
	RowsInserted      int64 `json:"rowsInserted"`
	FactorRowsInserted int64 `json:"factorRowsInserted"`
}

func NewDailyFundamentalIngestor(engine *SECFinancialEngine) *DailyFundamentalIngestor {
	return &DailyFundamentalIngestor{engine: engine}
}

func (d *DailyFundamentalIngestor) Run(ctx context.Context, workers int, limit int) (IngestSummary, error) {
	if d.engine == nil {
		return IngestSummary{}, errors.New("sec engine is nil")
	}
	if workers <= 0 {
		workers = 20
	}

	symbols, err := d.engine.fetchTickerUniverse(ctx, limit)
	if err != nil {
		return IngestSummary{}, err
	}
	summary, loadErr := d.engine.LoadUniverseFundamentals(ctx, symbols, workers)

	return IngestSummary{
		TotalSymbols:       summary.TotalSymbols,
		Succeeded:          summary.Fetched,
		Failed:             summary.Failed,
		RowsInserted:       summary.RowsInserted,
		FactorRowsInserted: summary.FactorRows,
	}, loadErr
}

func (d *DailyFundamentalIngestor) ingestOne(ctx context.Context, symbol string) error {
	symbol = normalizeSymbol(symbol)
	if symbol == "" {
		return nil
	}
	if _, err := d.engine.FetchCompanyProfile(ctx, symbol); err != nil {
		return err
	}
	if _, err := d.engine.FetchFinancialsReported(ctx, symbol, "", ""); err != nil {
		return err
	}
	if _, err := d.engine.FetchStockMetric(ctx, symbol); err != nil {
		return err
	}
	if _, err := d.engine.FetchBasicFinancials(ctx, symbol); err != nil {
		return err
	}
	return nil
}

func (s *SECFinancialEngine) fetchTickerUniverse(ctx context.Context, limit int) ([]string, error) {
	var payload map[string]secTickerRecord
	if err := s.getJSON(ctx, "/files/company_tickers.json", nil, &payload); err != nil {
		return nil, err
	}

	out := make([]string, 0, len(payload))
	for _, row := range payload {
		ticker := normalizeSymbol(row.Ticker)
		if ticker == "" {
			continue
		}
		out = append(out, ticker)
	}
	sort.Strings(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
