# Flint — design notes

Flint is a small exchange: a C++20 matching engine, a Go gateway that turns
its binary stream into WebSocket market data, synthetic traders, and a
browser terminal. This document explains the decisions that matter for
latency and correctness and the trade-offs behind them.

```
 bots (Go) ──TCP──┐                                   ┌──WS──> browsers
 loadgen  ──TCP──┐│                                   │
                 ▼▼                                   │
           ┌───────────┐  SPSC   ┌──────────────┐ SPSC ┌───────────┐  TCP  ┌────────────┐
 sockets ─>│ I/O thread │──────> │ matching thr. │────> │ I/O thread │─────> │ Go gateway │
           │  (epoll)   │  in_   │ Engine+books  │ out_ │  fan-out   │       │ L2, candles│
           └───────────┘         └──────┬───────┘      └───────────┘       └────────────┘
                                        │ write-ahead
                                        ▼
                                   input journal
```

## 1. Single-threaded matching

All engine state is owned by one thread. There are no locks, atomics or
shared pointers in the book, and a command runs from start to finish without
being interleaved with another. Matching is inherently sequential (price-time
priority is a total order), so extra threads would only add coordination.
Scaling out is by **symbol sharding**: books are independent, so N engines can
each own a subset of symbols behind the same gateway.

The engine core (`Engine`, `OrderBook`) has no sockets, threads or clocks; the
caller passes the timestamp. That makes it a pure function of its input
sequence, which is what the tests and the journal rely on.

## 2. Order book layout

| Structure | Choice | Why |
|---|---|---|
| Orders | pre-allocated pool, free list (LIFO) | no allocation on the hot path; recently freed slot is still in cache |
| Order id | `(generation << 32) \| slot` | O(1) lookup with no hash map; a stale id fails the generation check instead of hitting a reused slot |
| Price level | array indexed by tick, intrusive doubly linked FIFO of pool indices | O(1) add / cancel / pop-front; 32-bit links halve the pointer footprint |
| Best price | cached `best_bid`/`best_ask` + three-level 64-ary bitmap | after the top level empties, the next one is found in ≤ 6 word ops (`countr_zero` / `countl_zero`) however far it is — no linear scan of empty ticks |
| Events | `Listener` template parameter | static dispatch, inlined; no virtual calls per fill |
| Market data | levels touched by one command are marked dirty and published once, after the command | a sweep through 5 levels gives 5 updates, not one per fill |

A dense tick array assumes a bounded price range per instrument
(`--max-price`, ≤ 262 144 ticks). That is true for listed instruments with
daily price bands; for unbounded ranges the array would become a sliding
window around the mid or a sparse map.

Cancel-on-disconnect walks the book (O(resting orders)) instead of keeping a
per-session index: disconnects are rare, and the index would cost on every
add and fill.

## 3. Threads and queues

Two threads talk through two bounded single-producer/single-consumer rings:

- each side keeps a *cached* copy of the other side's index and only reloads
  the shared atomic when the cache says full/empty, so in steady state a push
  touches no cache line owned by the other core;
- head and tail are on separate cache lines; acquire/release only, no CAS.

Back-pressure is explicit. If the inbound ring is full the I/O thread stops
parsing (bytes stay in the socket buffer, TCP pushes back on the client). If
the outbound ring is full the matching thread waits. A client that does not
read its data is disconnected once its write buffer passes 64 MiB, so one slow
consumer cannot stall everybody else.

Idle behaviour: both threads spin for 200 µs after the last activity, then
park (condition variable / `epoll_wait` + `eventfd`). The wake-up uses a
Dekker-style handshake (sleep flag + `seq_cst` fence on both sides), with a
timeout as a safety net. `--busy-poll` never parks — the lowest latency, two
cores at 100 %. `--cpu-match` / `--cpu-io` pin the threads.

**Fan-out.** Market data is the bulk of the output and identical for every
subscriber, so consecutive frames are gathered into one batch and appended
to each subscriber's buffer with a single copy (private frames to a
subscriber flush the batch first, keeping each connection in engine order).
Session lookups on the hot path are a flat `session → Conn*` vector, not a
hash map. Together this took the I/O thread from 100 % to ~60 % at 2.7 M
inputs/s.

**Conflation.** Each `BookLevel` carries the absolute state of a level, so a
consumer only needs the latest one. By default the book holds level updates
back for the whole batch (up to 256 inputs) and publishes each touched level
once, with its final state; trades and every private message still go out
one by one. Without it, at ~3 M inputs/s the feed was ~7 M level updates/s,
more than the Go consumers could read, and the engine disconnected them as
slow consumers. `--no-conflate` restores one update per level per input.

## 4. Durability: journal first, then publish

The journal stores **inputs**, not state. Because the engine is
deterministic, replaying the inputs reproduces the same book, the same order
ids, the same queue positions and the same sequence numbers
(`Journal.ReplayRebuildsIdenticalBook`).

Per batch of up to 256 inputs the matching thread:

1. appends each input to the journal buffer and applies it to the engine,
   *staging* the outputs in the outbound ring (written but not visible);
2. writes the journal buffer (`write(2)`, plus `fdatasync` in `fsync` mode);
3. publishes all staged outputs with one release store.

No client can see an ack or a fill for an input that is not in the journal.
`--durability write` survives a crash of the process (data is in the page
cache); `fsync` also survives a power loss, at the price of one disk flush
per batch — group commit keeps that cost shared across everything that
arrived during the previous flush.

Records carry a CRC32C (hardware `crc32` instruction). Recovery stops at the
first torn or corrupt record and truncates the file there. Sessions from the
previous run are closed by appending synthetic `Disconnect` inputs, so
cancel-on-disconnect still applies and the journal remains the complete
history.

**Segments and background snapshots.** The journal is a sequence of segment
files named by their base sequence number. When the current segment passes
`--snapshot-mb`, the matching thread (between batches, engine quiescent)
rotates to a new segment starting at sequence S and calls `fork()` — the
Redis BGSAVE approach. The child holds a copy-on-write image of the engine at
exactly S: it serializes counters, open sessions and, per book, the
generation of every pool slot, the free-list order and the resting orders in
queue order (everything that influences *future* outputs, so future order ids
come out the same); writes the file to `.tmp`, fsyncs, renames, fsyncs the
directory; deletes the segments the snapshot covers; exits. The parent reaps
it from its once-a-second housekeeping.

The matching thread only pays for `fork()` — copying page tables for
~150 MB of pools, rings and level arrays, ~10 ms on this machine — and for the
first write to each page while the child runs. The synchronous version this
replaced stalled matching for ~100 ms per snapshot (serialization 37 ms,
truncating a 256 MiB journal 29 ms, writing 10 ms); at 450 k msg/s that was
1 % of wall time.

Recovery: load the snapshot, replay every remaining segment in order, skip
records the snapshot already covers (a crash after rotation but before the
child finished leaves them), refuse to start on any hole in the sequence or
a corrupt record anywhere but the tail of the last segment. Checked by
`Snapshot.SnapshotPlusTailEqualsLive` and by `kill -9` of the engine at
random moments under load, snapshots every few seconds.

glibc keeps `malloc` usable in the child of a multi-threaded process; the
child touches nothing else another thread might have locked.

Not done yet: replication — the natural next step is to stream the journal
to a hot standby that applies the same inputs and can take over.

## 5. Protocol

Fixed-size little-endian frames with naturally aligned fields
(`docs/PROTOCOL.md`); every offset is pinned by a `static_assert` in C++ and a
golden test in Go. Book updates carry absolute level state, so a consumer
heals from a lost update on the next one for the same level, and a new
subscriber gets a snapshot that is produced on the matching thread —
consistent with the live stream by construction, no sequence-number stitching.

## 6. Testing

- **Differential test**: 1 M random commands (limit/market, GTC/IOC/FOK,
  cancel, modify, mass cancel) run through the book and through a deliberately
  naive `std::map` + `std::list` model; trades, cancels and the full L2 book
  must agree after every command.
- **Determinism**: same input → byte-identical output stream.
- **Journal and snapshots**: round trip, torn tail, corrupted byte, replay
  equals live state, snapshot + tail equals live state, config mismatch refused.
- Bitmap against `std::set`, histogram accuracy, SPSC with two threads
  (10 M items, also under ThreadSanitizer); whole suite under ASan + UBSan.
- Go side: codec golden tests and fuzzing, gateway and histogram tests.

## 7. The synthetic market (gateway/internal/bots)

The demo traffic is a small agent-based market rather than a random number
generator, so the book and the tape show the stylized facts of real markets.

- **Hidden value.** Each symbol has a latent fundamental value: a log random
  walk with GARCH(1,1) volatility (calm and busy regimes lasting tens of
  seconds), Student-t shocks and a ~0.4 % news jump every few minutes. Tests
  check volatility clustering (autocorrelated |returns|, uncorrelated returns)
  and fat tails (excess kurtosis).
- **Informed traders** see the value (with noise) and send marketable limits
  when the market is off by more than their threshold, never paying past the
  value. They are the only link between value and price: after news the
  price walks to the new level over seconds as they sweep stale quotes.
- **Market makers** do not see the value. Each quotes a 20-level ladder
  around the microprice, skews it against inventory (long → lower quotes,
  smaller bids, IOC unwind at the limit), leans with recent trade flow and
  widens with realized volatility and after fills (adverse selection).
  Parameters differ per maker. Spare message budget goes into size updates
  that keep queue priority — most exchange messages are exactly that.
- **The crowd** (uninformed): Hawkes self-exciting arrivals modulated by a
  slow activity regime and by volatility; Pareto order sizes; aggressive
  orders are marketable limits a few ticks through, rarely market orders;
  passive orders are placed at a power-law distance from the touch (μ ≈ 0.6,
  Bouchaud et al.), which gives the hump-shaped depth profile, and cancelled
  after a random lifetime; some participants chase the last second, some fade
  it.
- **Whales** work parent orders many times the book's depth over a minute or
  two, then rest for a few minutes. A campaign is sized from the observed
  volume (8–25 % participation), has a deadline and a limit price 15–50 bp
  from arrival it will not pay past, and one of three styles: a *slicer*
  (POV child IOCs, sometimes an opening block that sweeps several levels,
  catching up on a time schedule when behind), an *iceberg* (a clip the size
  of the touch, pegged to the best price and refreshed on every fill) or a
  *wall* (one big resting order a few bp behind the touch, trailing the market
  only when it runs away — never backing off when approached). Makers absorb
  the one-sided flow and skew the price along; after the campaign informed
  traders pull it back, except for half of the whale's slippage, which is
  folded into the hidden value as permanent impact. Whales are not
  informed: they pick a side at random, tilted to buy below the starting
  price and sell above it.
- **One shared market-data session** rebuilds L2 and publishes a view every
  2 ms. Realized volatility is measured on the mid sampled every 0.5 s: at
  tick frequency the bid-ask bounce of a wide spread looks like volatility,
  makers widen, the bounce grows — a feedback loop the first version had.

All agents run in one process (one hidden value per symbol); 60 makers,
8 crowd traders and 6 informed traders produce ~770 k msg/s.

**Making the bots cheap.** The first version gave every agent its own TCP
session, a reader goroutine, a flusher goroutine that woke up for every
frame, and an event channel that woke the agent for every engine message:
~8 cores for 770 k msg/s, and the profile was all `write(2)`, `futex` and
the Go scheduler, not trading logic. Now:

- agents are stepped by a few workers on a common 2 ms tick (one timer per
  worker, not per agent);
- engine events land in a per-agent inbox under a mutex — no goroutine is
  woken; the agent drains it at its next step;
- the agents of a worker share one engine session; the agent index lives in
  the top bits of every client tag, so acks, fills and cancels are routed
  back; everything queued during a tick leaves in one `write(2)`;
- reads are coalesced: an agent acts every 2 ms anyway, so the reader waits
  1 ms when its buffer runs dry and then takes many frames per `read(2)`.

Same flow, **~2.5 cores instead of ~8**, and the engine itself drops from
2.3 to 1.2 cores (18 sessions instead of 76, far fewer, larger packets).
Round trips grow to ~1 ms, which is what a tick-driven trader would see.

## 8. Numbers

See the README for the current table and the exact commands. Measured on an
Intel Xeon E5-2696 v4 (Broadwell, 2016, 2.2 GHz) — a modern desktop core is
roughly 1.5–2× faster per thread.
