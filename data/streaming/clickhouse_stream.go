package streaming

import (
	"context"
	"marketlens/data/connectors"
	"marketlens/data/storage"
)

type ClickHouseStream struct {
	store *storage.ClickHouseRecordStore
	table string
}

func NewClickHouseStream(endpoint, database, table string) *ClickHouseStream {
	s := storage.NewClickHouseRecordStore(endpoint, database, "rest_data")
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
	return c.store.EnsureTickTable(ctx, c.table)
}

func (c *ClickHouseStream) Publish(ctx context.Context, evt connectors.MarketEvent) error {
	if c.store == nil {
		return nil
	}
	return c.store.SaveTick(ctx, c.table, storage.ClickHouseTick{
		Symbol:     evt.Symbol,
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
		Quality:    evt.Quality,
	})
}

func (c *ClickHouseStream) Close() error {
	if c.store == nil {
		return nil
	}
	return c.store.Close()
}
