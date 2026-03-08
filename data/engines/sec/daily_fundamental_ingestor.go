package secengine

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
)

type DailyFundamentalIngestor struct {
	engine *SECFinancialEngine
}

type IngestSummary struct {
	TotalSymbols int64 `json:"totalSymbols"`
	Succeeded    int64 `json:"succeeded"`
	Failed       int64 `json:"failed"`
}

func NewDailyFundamentalIngestor(engine *SECFinancialEngine) *DailyFundamentalIngestor {
	return &DailyFundamentalIngestor{engine: engine}
}

func (d *DailyFundamentalIngestor) Run(ctx context.Context, workers int, limit int) (IngestSummary, error) {
	if d.engine == nil {
		return IngestSummary{}, errors.New("sec engine is nil")
	}
	if workers <= 0 {
		workers = 8
	}

	symbols, err := d.engine.fetchTickerUniverse(ctx, limit)
	if err != nil {
		return IngestSummary{}, err
	}

	var okCount atomic.Int64
	var failCount atomic.Int64
	jobs := make(chan string, workers*2)
	var wg sync.WaitGroup

	workerFn := func() {
		defer wg.Done()
		for symbol := range jobs {
			if ctx.Err() != nil {
				return
			}
			if err := d.ingestOne(ctx, symbol); err != nil {
				failCount.Add(1)
			} else {
				okCount.Add(1)
			}
		}
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go workerFn()
	}

	for _, symbol := range symbols {
		if ctx.Err() != nil {
			break
		}
		jobs <- symbol
	}
	close(jobs)
	wg.Wait()

	return IngestSummary{
		TotalSymbols: int64(len(symbols)),
		Succeeded:    okCount.Load(),
		Failed:       failCount.Load(),
	}, ctx.Err()
}

func (d *DailyFundamentalIngestor) ingestOne(ctx context.Context, symbol string) error {
	symbol = strings.ToUpper(strings.TrimSpace(symbol))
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
		ticker := strings.ToUpper(strings.TrimSpace(row.Ticker))
		if ticker == "" {
			continue
		}
		out = append(out, ticker)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}
