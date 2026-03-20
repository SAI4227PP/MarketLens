package streaming

import (
	"context"
	"marketlens/data/connectors"
	"marketlens/data/storage"
	"strings"
)

type ClickHouseStream struct {
	store *storage.ClickHouseRecordStore
	table string
}

func NewClickHouseStream(endpoint, database, table string) *ClickHouseStream {
	return NewClickHouseStreamWithAuth(endpoint, database, table, "", "")
}

func NewClickHouseStreamWithAuth(endpoint, database, table, username, password string) *ClickHouseStream {
	s := storage.NewClickHouseRecordStoreWithAuth(endpoint, database, "rest_data", username, password)
	return &ClickHouseStream{
		store: s,
		table: table,
	}
}

func (c *ClickHouseStream) Setup(ctx context.Context) error {
	if c.store == nil {
		return nil
	}
	if err := c.store.Setup(ctx); err != nil {
		return err
	}
	if strings.TrimSpace(c.table) == "" || strings.EqualFold(strings.TrimSpace(c.table), "auto") {
		return nil
	}
	return c.store.EnsureTickTable(ctx, c.table)
}

func (c *ClickHouseStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if c.store == nil {
		return nil
	}
	instrumentID := strings.TrimSpace(evt.InstrumentID)
	if instrumentID == "" {
		instrumentID = strings.ToUpper(strings.TrimSpace(evt.Symbol))
	}
	exchange := strings.ToUpper(strings.TrimSpace(evt.Exchange))
	if exchange == "" {
		exchange = defaultExchangeForClickHouseSource(evt.Source)
	}
	return c.store.SaveTick(ctx, c.table, storage.ClickHouseTick{
		InstrumentID: instrumentID,
		Symbol:     evt.Symbol,
		Exchange:   exchange,
		Source:     evt.Source,
		Currency:   evt.Currency,
		EventType:  evt.EventType,
		EventTime:  evt.EventTime,
		IngestTime: evt.IngestTime,
		Sequence:   evt.Sequence,
		Price:      evt.Price,
		Size:       evt.Size,
		Bid:        evt.Bid,
		Ask:        evt.Ask,
		BidSize:    evt.BidSize,
		AskSize:    evt.AskSize,
		Quality:    evt.Quality,
	})
}

func defaultExchangeForClickHouseSource(source string) string {
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "nse":
		return "NSE"
	case "alpaca", "nasdaq", "sec", "economic":
		return "NASDAQ"
	default:
		return ""
	}
}

func (c *ClickHouseStream) Close() error {
	if c.store == nil {
		return nil
	}
	return c.store.Close()
}
