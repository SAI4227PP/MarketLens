package connectors

import (
	"context"
	"math/rand"
	"time"
)

type FinnhubConnector struct {
	seq     int64
	rng     *rand.Rand
	symbols []string
	symIdx  int
}

func NewFinnhubConnector(seed int64, universeCfg UniverseConfig) *FinnhubConnector {
	return &FinnhubConnector{
		rng:     rand.New(rand.NewSource(seed)),
		symbols: ResolveUniverse(universeCfg, defaultFinnhubUniverse()),
	}
}

func NewFinnhubConnectorDefault(seed int64) *FinnhubConnector {
	return NewFinnhubConnector(seed, UniverseConfig{SymbolMode: "all"})
}

func (f *FinnhubConnector) Name() string { return "finnhub" }

func (f *FinnhubConnector) Next(ctx context.Context) (MarketEvent, error) {
	select {
	case <-ctx.Done():
		return MarketEvent{}, ctx.Err()
	default:
	}

	f.seq++
	symbol := f.symbols[f.symIdx%len(f.symbols)]
	f.symIdx++
	mid := 300.0 + f.rng.Float64()*3.0
	spread := 0.03 + f.rng.Float64()*0.02
	now := time.Now().UTC().UnixMilli()

	return MarketEvent{
		Symbol:     symbol,
		Source:     f.Name(),
		EventTime:  now,
		IngestTime: now,
		Sequence:   f.seq,
		Price:      mid,
		Size:       50 + f.rng.Float64()*450,
		Bid:        mid - spread/2,
		Ask:        mid + spread/2,
		Quality:    "live",
	}, nil
}

func (f *FinnhubConnector) Close() error { return nil }
