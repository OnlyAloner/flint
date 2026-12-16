# Flint

A low-latency exchange core: a **C++20 matching engine** with a write-ahead
input journal, a **Go gateway** that streams its binary market data to the
browser, synthetic market makers and takers, and a live trading terminal.

**Live demo: [flint.onlyalonery.uz](https://flint.onlyalonery.uz)** — an agent-based market
(market makers with inventory risk, an uninformed crowd with clustered order
flow, informed traders around a hidden value with news jumps, whales working
big parent orders as slices, icebergs and walls) trades three
instruments at ~3 M messages per second; you can place orders too
(simulated, no real money). How the agents work: [`docs/DESIGN.md` §7](docs/DESIGN.md).

![Flint terminal](docs/img/ui-desktop.png)

- **11.7 M inputs/s** on one core through the full engine (decode → validate →
  match → encode every output), **p50 34 ns / p99 279 ns** per input.
- Price-time priority, limit/market, GTC/IOC/FOK, cancel, modify (keeps
  priority on size-down), cancel-on-disconnect.
- Zero allocation and zero locks on the hot path: pooled orders with
  generation-tagged ids, intrusive FIFO levels, a 64-ary price bitmap for O(1)
  best-price recovery, SPSC rings between the I/O and matching threads.
- **Crash-safe by construction**: inputs are journaled (CRC32C, group commit)
  *before* any of their outputs become visible; snapshots bound the replay;
  restart rebuilds the exact book, ids and queue positions.
- Tested against a naive reference model on 1 M random commands, plus
  determinism, journal-corruption, ASan/UBSan and TSan runs in CI.

Design and trade-offs: [`docs/DESIGN.md`](docs/DESIGN.md) ·
wire protocol: [`docs/PROTOCOL.md`](docs/PROTOCOL.md) ·
gateway and WebSocket feed: [`gateway/README.md`](gateway/README.md)

## Architecture

```
 bots / loadgen ──TCP──┐                                    ┌── WebSocket ──> browser terminal
                       ▼                                    │
   ┌────────────┐ SPSC ┌─────────────────┐ SPSC ┌────────────┐ TCP ┌──────────────┐
   │ I/O thread │────> │ matching thread  │────> │ I/O thread │───> │ Go gateway   │
   │  epoll     │      │ Engine + books   │      │  fan-out   │     │ L2, candles, │
   └────────────┘      └───────┬─────────┘      └────────────┘     │ REST, metrics│
                               │ journal first, then publish        └──────────────┘
                               ▼
                         input journal (CRC32C)
```

| Directory | What |
|---|---|
| `engine/include/flint` | header-only core: `OrderBook`, `Engine`, `PriceBitmap`, `SpscRing`, `Histogram`, wire structs |
| `engine/src` | journal, epoll server (two threads), `main` |
| `engine/tests` | GoogleTest: unit, differential, determinism, journal recovery |
| `engine/bench` | Google Benchmark micro-benchmarks and an end-to-end replay benchmark |
| `gateway/` | Go: wire codec, engine client, gateway, bots, loadgen, web UI |

## Performance

Intel Xeon E5-2696 v4 (Broadwell, 2016, 2.2 GHz base), GCC 15, `-O3 -march=x86-64-v3`.

**Matching engine, one core** (`engine/build/flint-bench 10000000`): synthetic
flow around a drifting mid — 57 % new orders (8 % marketable), 35 % cancels
(many of them stale ids, like real cancel races), 8 sessions.

| | |
|---|---|
| throughput | **11.7 M inputs/s** (5.5 M trades, 33 M output frames) |
| latency per input | p50 **34 ns** · p90 123 ns · p99 **279 ns** · p99.9 527 ns |

**Micro-benchmarks** (`flint-microbench`):

| operation | time |
|---|---|
| add resting order + cancel it | 24.5 ns per pair |
| rest N makers, sweep with one IOC | ~11–12 ns per order (N = 1…256) |
| best price after the top level empties, next level 250 k ticks away | 1.7 ns |
| SPSC ring push + pop | 2.4 ns |

**Live demo**: one bot process (210 market makers with 20 quote levels each,
8 crowd traders, 6 informed traders, 3 whales; ~7 cores) pushes **~3 M msg/s**
through the engine over TCP, with conflated market data;
matching p50 ~165 ns, p99 ~0.7–0.9 µs per input, with background snapshots
every ~20 s. At low rates the per-input numbers are higher (hundreds of ns at
p50): without `--busy-poll` the threads park between messages and every input
starts with cold caches.

**Over TCP** (gateway `flint-loadgen`, loopback, round trip NewOrder → Ack):
see [`gateway/LOADGEN.txt`](gateway/LOADGEN.txt).

## Run it

With Docker:

```sh
docker compose up --build          # engine + gateway + bots
open http://localhost:8830
```

From source (GCC ≥ 13 or Clang ≥ 17, CMake, Ninja, GoogleTest, Go ≥ 1.22):

```sh
cd engine
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFLINT_ARCH=native
ninja -C build && ./build/flint-tests
./build/flint-bench                                   # engine benchmark
./build/flint-engine --journal /tmp/flint.journal -v  # listens on 127.0.0.1:9130

cd ../gateway
make build
./bin/flint-gateway                                   # http://127.0.0.1:8830
./bin/flint-bots
./bin/flint-loadgen -h
```

Kill the engine at any point and start it again with the same `--journal`:
the book comes back exactly as it was.

## Engine options

```
--bind ADDR            listen address (127.0.0.1)
--port N               TCP port (9130)
--symbols N            number of instruments (3)
--max-price N          price ticks per book, <= 262144
--orders-per-book N    order pool size per book (524288)
--journal FILE         input journal; replayed on start
--durability MODE      none | write | fsync   (write)
--snapshot-mb N        snapshot + rotate the journal past N MiB (256)
--busy-poll            never sleep (lowest latency, burns 2 cores)
--cpu-match N / --cpu-io N   pin threads
--verbose              per-second stats on stderr
```

## License

MIT
