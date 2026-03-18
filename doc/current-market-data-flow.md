# Current Market Data Flow (ASCII)

## Primary Realtime Path (Alpaca)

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
| Topics: market.alpaca.{trades|quotes|snapshots|
|         meta|raw|invalid}                      |
+-------------------+---------------------------+
                    |
                    v
+-------------------------------------------------+
| KafkaMarketProcessor                            |
| Consumes: trades, quotes, bars, meta, snapshots |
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
- Common options:
  - `snapshot=1|0`
  - `snapshot_limit=<n>`

WS payload types:
- Ticks:
  - initial: `snapshot` (bucketed data: `trades`, `quotes`, `snapshots`)
  - live: `trade_update`, `quote_update`, `snapshot_update`
- Candles: `snapshot`, `candle_update`

Tick field rules:
- Trade: `price`, `size` (no `bid`, `ask`, `bid_size`, `ask_size`)
- Quote: `bid`, `ask`, optional `bid_size`, `ask_size` (no `price`, `size`)
- Snapshot: `price`, `bid`, `ask`, optional `bid_size`, `ask_size` (no `size`)

## Notes

- Alpaca canonical Kafka publish is connector-direct in runtime wiring.
- Ingestor still publishes `raw` and `invalid` events.
- WebSocket API stream to frontend is Redis-backed (no MarketStateEngine path).
- Frontend overview charts are currently driven by screener/API data, not directly by Redis candles.

## Storage Side Paths

```text
KafkaMarketProcessor
   |--> ClickHouseStream (ticks)
   |
   +--> PostgresStream (bars/candles persistence path)
```
