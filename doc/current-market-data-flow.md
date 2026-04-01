# Current Market Data Flow (ASCII)

## Primary Realtime Path (Alpaca + NSE)

```text
+--------------------+
| Alpaca WebSocket   |
| (trades, quotes)   |
+---------+----------+
          |
          v
+------------------------------+
| AlpacaConnector              |
| - parses t/q/control         |
| - enriches InstrumentID/meta |
| - emits synthetic snapshots  |
+---------+--------------------+
          |
          v
+-----------------------------------------------+
| KafkaStream (connector-direct canonical write) |
| Topics: market.<source>.{trades|quotes|snapshots|
|         meta|raw|invalid|indices*}             |
+-------------------+---------------------------+
                    |
                    v
+-------------------------------------------------+
| KafkaMarketProcessor                            |
| Consumes: trades, quotes, bars, meta, snapshots,|
|           indices, calendar_announcements,      |
|           calendar_actions                      |
+--------+------------------------+--------------+
         |                        |
         v                        v
+----------------+       +-------------------------------+
| CandleBuilder  |       | RedisStream                   |
| Engine         |       | - latest hashes (LTP/BBO/all) |
| - 1s / 1m OHLC |       | - market pub/sub updates      |
| - final candles|       | - candle pub/sub updates      |
+-------+--------+       +---------------+---------------+
        |                                |
        | PublishLastCandle /            |
        | PublishFinalCandle             |
        +--------------->+---------------+
                         |
                         v
      +------------------------------------------------------------+
      | Redis candle storage + candle pub/sub stream               |
      | - hashes: :candle:<interval>                               |
      |           :candle_final:<interval>                         |
      | - channels: :candles:updates:<source>:<kind>:<interval>    |
      +----------------------+-------------------------------------+
                             |
                             v
                   +-------------------------------+
                   | WS API /v1/ws/market/stream  |
                   | source = Redis snapshot +     |
                   | Redis pub/sub updates         |
                   +---------------+---------------+
                                   |
                                   v
                          +------------------+
                          | Frontend WS hook |
                          | useMarketStream  |
                          +------------------+
```

```text
+---------------------+
| NSE REST Poller     |
| (index + per-symbol)|
+----------+----------+
           |
           v
+------------------------------+
| NSEConnector                 |
| - emits derived trades (t)   |
| - price > 0, size = 0        |
| - no bid/ask in trade path   |
| - emits heatmap indices feed |
+----------+-------------------+
           |
           v
      KafkaStream
           |
           v
  KafkaMarketProcessor -> Redis -> WS
```

## Redis Keys and Channels

- Base key: `market.price.latest` (or configured override)
- Latest state hashes:
  - `market.price.latest` (canonical latest payload by symbol)
  - `market.price.latest:ltp` (LTP by symbol)
  - `market.price.latest:bbo` (bid/ask by symbol)
- Candle hashes:
  - `market.price.latest:candle:<interval>`
  - `market.price.latest:candle_final:<interval>`
- Pub/Sub channels:
  - `market.price.latest:updates` (tick updates)
  - `market.price.latest:candles:updates:<source>:last:<interval>` (live candle updates)
  - `market.price.latest:candles:updates:<source>:final:<interval>` (final candle updates)

## WS Modes

Endpoint: `/v1/ws/market/stream`

- Tick stream (default):
  - `?provider=alpaca&stream=ticks`
- Candle stream:
  - `?provider=alpaca&stream=candles&interval=1m`
  - optional: `include_final=1`
- Calendar stream:
  - single channel: `?provider=nse&stream=calendar&calendar_channel=calendar_actions`
  - both channels: `?provider=nse&stream=calendar&calendar_channel=calendar_announcements&calendar_channel=calendar_actions`
  - `calendar_channel` options: `calendar_announcements`, `calendar_actions`, `calendar_events`
- Common options:
  - `snapshot=1|0`
  - `snapshot_limit=<n>`

WS payload types:
- Ticks:
  - initial: `snapshot` (bucketed data: `trades`, `quotes`, `snapshots`)
  - live: `trade_update`, `quote_update`, `snapshot_update`
- Candles: `snapshot`, `candle_update`
- Calendar: `snapshot`, `calendar_insert`, `calendar_update`, `calendar_delete`

Tick field rules:
- Trade: `price`, `size` (no `bid`, `ask`, `bid_size`, `ask_size`)
- Quote: `bid`, `ask`, optional `bid_size`, `ask_size` (no `price`, `size`)
- Snapshot: `price`, `bid`, `ask`, optional `bid_size`, `ask_size` (no `size`)

NSE trade note:
- NSE derived trades are published as trade updates with `size = 0`.

NSE indices note:
- NSE index heatmap payloads are published to `market.nse.indices` (Avro `indices` schema).
- Current processor path validates/decode-counts them and fans out heatmap views to Redis.

NSE calendar note:
- NSE calendar events are published to:
  - `market.nse.calendar_announcements`
  - `market.nse.calendar_actions`
- KafkaMarketProcessor consumes both calendar channels and writes Redis downstream calendar cache:
  - `market.price.latest:calendar:nse:calendar_announcements`
  - `market.price.latest:calendar:nse:calendar_actions`
- Redis calendar pub/sub channels:
  - `market.price.latest:calendar:nse:calendar_announcements:updates`
  - `market.price.latest:calendar:nse:calendar_actions:updates`

## Notes

- Alpaca canonical Kafka publish is connector-direct in runtime wiring.
- Ingestor still publishes `raw` and `invalid` events.
- WebSocket API stream to frontend is Redis-backed (no MarketStateEngine path).
- Frontend overview charts are currently driven by screener/API data, not directly by Redis candles.
- `*` `indices` is currently used by NSE heatmap feed and is not part of generic Alpaca event flow.

## Storage Side Paths

```text
KafkaMarketProcessor
   |--> ClickHouseStream (ticks)
   |
   +--> PostgresStream (canonical market-data model persistence)
```

Postgres canonical market-data model:
- live_snapshot: latest state per instrument (instrument_id unique)
- intraday_candles: one row per (instrument_id, interval, candle_start)
- daily_candles: one row per (instrument_id, trade_date)
