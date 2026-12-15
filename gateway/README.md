# Flint gateway (Go)

The Go half of Flint: everything that talks to the C++20 matching engine over
its binary protocol ([`docs/PROTOCOL.md`](../docs/PROTOCOL.md)).

```
 browsers ──WS/HTTP──▶ flint-gateway ──┐
                                       │  binary protocol over TCP
 flint-bots (9 sessions) ──────────────┼──▶ flint-engine (C++20)
 flint-loadgen (K sessions) ───────────┘
```

| Piece | What it does |
|---|---|
| `internal/wire` | Encoders/decoders for every v1 message. Append-style encoders and `[]byte` decoders, zero allocations on the hot path (~7 ns encode, ~10 ns decode); a buffered frame reader (~2.3 GB/s); golden byte-offset tests built from the spec tables; `FuzzDecode`. |
| `internal/client` | One engine session: dial, `Hello` handshake, typed callbacks with zero-allocation dispatch, and a write path that coalesces frames from concurrent senders into one syscall. `Session` reconnects with jittered exponential backoff. |
| `internal/hist` | Log-linear (HDR-style) histogram: exact below 256, 128 sub-buckets per power of two above (<0.8% error), ~6 ns per record, exact merge. |
| `internal/market` | L2 book rebuilt from absolute `BookLevel`s, top-N diffing, 1-s OHLCV ring. |
| `internal/gateway` | State, WebSocket fan-out, visitor order routing, REST, metrics. |
| `internal/bots`, `internal/loadgen` | Order-flow generators behind the two commands below. |
| `internal/enginesim` | A small reference model of the engine speaking the same protocol. It is a **test double**: gateway, bots and loadgen are tested end to end against it without the C++ build. |
| `internal/conformance` | Protocol semantics from the client side of the wire. Runs against `enginesim` by default and against the real engine with `FLINT_ENGINE_BIN=../engine/build/flint-engine`. |
| `cmd/flint-gateway` | The public process: UI, `/ws`, `/api/*`, `/metrics`, `/healthz`; `-healthcheck` probes `/healthz` for container health checks. |
| `cmd/flint-bots` | Market makers quoting 10 levels around a random-walk fair value with jumps, requoting via Modify/Cancel; takers sending IOC/market bursts. Each bot is its own session with `CANCEL_ON_DISCONNECT`; RTT p50/p99/p99.9 logged every 10 s. |
| `cmd/flint-loadgen` | K pipelined connections, NewOrder/Cancel mix, unlimited (window-bound) or open-loop fixed rate; RTT percentiles plus the engine's own per-input latency. Numbers: [`LOADGEN.txt`](LOADGEN.txt). |
| `cmd/flint-enginesim` | Runs `internal/enginesim` on a TCP port, for UI work without the C++ engine. |
| `web/` | Trading-terminal UI: vanilla JS + canvas, no build step, no CDN, embedded with `go:embed`. |

## Run it

```sh
make build                                   # -> bin/
../engine/build/flint-engine --port 9130 --symbols 3 --max-price 262144 --journal /tmp/flint.journal &
bin/flint-gateway --engine 127.0.0.1:9130 --http 127.0.0.1:8830 &   # open http://127.0.0.1:8830
bin/flint-bots --engine 127.0.0.1:9130 --rate 1500 &
bin/flint-loadgen --engine 127.0.0.1:9130 --conns 4 --duration 10s
```

`--engine` and `--http` default to `$FLINT_ENGINE_ADDR` and `$FLINT_HTTP_ADDR`.
No C++ toolchain? `bin/flint-enginesim --port 9130` stands in for the engine.

`make lint test` runs `go vet`, `gofmt` and every test with `-race`;
`make fuzz` and `make bench` do what they say.

## Numbers

From [`LOADGEN.txt`](LOADGEN.txt): one 44-core Linux box, TCP loopback,
engine journaling to tmpfs, gateway and bots connected at the same time.

| Run | Throughput | Client RTT p50 / p99 / p99.9 | Engine per input p50 / p99 |
|---|---|---|---|
| 4 connections, unlimited (256 in flight each) | ~2.0 M req/s | 305 / 680 / 819 µs (queueing) | 75 / 399 ns |
| 4 connections, open loop at 100 k req/s | 100 k req/s | 125 / 241 / 289 µs | 107 / 439 ns |

Round trips are dominated by the kernel and thread wake-ups on both ends, not
by matching. `flint-engine --busy-poll` trims them.

## Design notes

- **One lock, no I/O under it.** Engine callbacks, HTTP handlers and the
  10 Hz flush share gateway state under one mutex. Sends to the engine append
  to the session's write buffer; sends to browsers are non-blocking channel
  pushes, and a browser whose queue overflows is disconnected instead of
  slowing everyone else.
- **Deltas against what was sent.** The gateway keeps, per symbol and side,
  the top-20 window it last broadcast. Each flush diffs the live book against
  it, so every level appears at most once per delta, levels leaving the window
  are sent as qty 0, and a new browser's snapshot is exactly the base later
  deltas apply to.
- **Public-internet hygiene.** Per-IP token bucket on the API, caps on
  WebSockets (total and per IP), strict JSON (one object, known fields, 1 KiB),
  quantity cap, ±10% price band around the market, max open orders per
  visitor, orders cancelled when their WebSocket closes (and the gateway's own
  session uses `CANCEL_ON_DISCONNECT`), server timeouts, CSP and friends,
  panics logged but answered with a bare 500. Behind a reverse proxy set
  `--real-ip-header` (honoured only for loopback/private peers).
- **Latency measurement.** Bots and loadgen stamp each request in a ring
  indexed by client tag and claim it on the first response, so measuring
  costs no allocation and no lock on the hot path. In open-loop mode loadgen
  measures from the *scheduled* send time, so client-side stalls are charged
  rather than hidden (no coordinated omission).

## WebSocket feed (`GET /ws`)

All prices are integer **ticks** and all quantities integer **lots**; the
`symbols` list gives the tick size and decimals for display. Order ids are
64-bit, so they travel as decimal strings. Timestamps are Unix milliseconds
(`ts`) or Unix seconds (candle time).

On connect the server sends one `snapshot`. It sends a fresh `snapshot`
again whenever the engine session is re-established; clients must reset all
market state on every snapshot.

```jsonc
{"t":"snapshot",
 "engine":{"connected":true},
 "symbols":[{"id":1,"name":"ACME","tick":0.01,"dp":2,"mid":12000}, ...],
 "books":{"1":{"bids":[[12000,150,3], ...],   // [price, qty, orders], best first, ≤20
              "asks":[[12001,80,1], ...]}, ...},
 "trades":[{"sym":1,"p":12000,"q":5,"side":"B","ts":1765800000123}, ...], // oldest first, ≤50 per symbol; side = aggressor
 "candles":{"1":[[1765800000,12000,12004,11998,12001,340], ...]},          // [t_sec, o, h, l, c, volume], oldest first, ≤900
 "stats":{...} | null,                                                      // latest engine stats, see below
 "statsHist":[{...}, ...],                                                  // ≤120 most recent, oldest first
 "you":{"id":"9f3c…","orders":[order, ...],"fills":[fill, ...]},
 "limits":{"maxQty":10000,"maxOpen":10,"band":0.1,"rate":5}}
```

Then, at most 10 times a second, a `delta` with only what changed since the
previous message (levels are coalesced, so each level appears at most once):

```jsonc
{"t":"delta",
 "books":{"1":{"bids":[[12000,170,4]],"asks":[[12003,0,0]]}},  // absolute; qty 0 = level left the top-20 window
 "trades":[{"sym":1,"p":12001,"q":2,"side":"S","ts":1765800000456}],
 "candles":{"1":[[1765800001,12001,12001,12001,12001,2]]},     // updated or new candles, replace by t_sec
 "stats":{...}}                                                // present only when a new one arrived
```

`stats` = `{"ts":ms,"msgsTotal":n,"tradesTotal":n,"resting":n,"msgsSec":n,
"p50":ns,"p99":ns,"p999":ns,"max":ns,"sessions":n}` — engine matching-thread
latency per input over the last second.

Engine connectivity: `{"t":"engine","connected":false}`.

Private events for the visitor that owns the socket arrive immediately (not
batched): `{"t":"order","ev":"new|ack|reject|fill|cancelled","order":order,
"fill":fill,"reason":"..."}` where `fill` is present only for `ev:"fill"`
and `reason` only for `reject`/`cancelled`.

```jsonc
order = {"ref":"17","id":"4211","sym":1,"side":"B","type":"limit","price":12000,
         "qty":10,"leaves":10,"status":"pending|open|filled|cancelled|rejected","ts":ms}
fill  = {"ref":"17","id":"4211","sym":1,"side":"B","price":12000,"qty":4,"liq":"maker|taker","ts":ms}
```

`ref` is the gateway-assigned reference (known before the engine acks);
`id` is the engine order id (empty until acked).

## REST

Both endpoints need the `X-Flint-Visitor: <you.id>` header of a live
WebSocket; orders die with the socket (the gateway cancels them on close).

- `POST /api/order` `{"sym":1,"side":"B","type":"limit","price":12000,"qty":10}`
  (`type` `limit` → GTC, `market` → IOC; `price` ignored for market)
  → `202 {"ok":true,"ref":"17"}`
- `POST /api/cancel` `{"id":"4211"}` → `202 {"ok":true}`

Errors: `4xx {"ok":false,"error":"human readable"}`: `400` invalid order, `403` unknown visitor, `404` no such open order, `409` too many open orders, `429` rate limited, `503` engine unavailable.
