# Flint wire protocol (v1)

Binary, little-endian, over TCP. Every frame is self-delimiting and every field
is naturally aligned, so both sides can decode with plain loads (no packing
pragmas, no varints).

## Frame header (8 bytes, every message)

| off | type | field      | notes                                   |
|----:|------|------------|-----------------------------------------|
| 0   | u16  | length     | total frame size in bytes, header incl. |
| 2   | u8   | msg_type   | see tables below                        |
| 3   | u8   | version    | `1`                                     |
| 4   | u32  | reserved   | `0`                                     |

A receiver that sees an unknown `msg_type` skips `length` bytes. A frame with
`length < 8`, `length > 512` or a wrong size for a known type is a protocol
error: the engine closes the connection.

## Enums

- `side`: `0` = BUY, `1` = SELL
- `ord_type`: `0` = LIMIT, `1` = MARKET (price ignored, always IOC)
- `tif`: `0` = GTC (rest the remainder), `1` = IOC (cancel the remainder),
  `2` = FOK (fill completely or not at all)
- prices are signed integer **ticks** (`1 ≤ price < max_price_ticks`),
  quantities are unsigned integer lots (`1 ≤ qty ≤ 1e9`).
- symbols are numbered `1..symbol_count`.

## Client → engine

### 0x01 Hello (16 bytes)
| off | type | field |
|----:|------|-------|
| 8   | u32  | flags |
| 12  | u32  | reserved |

`flags`: bit0 `MARKET_DATA` (receive Trade/BookLevel + an initial snapshot),
bit1 `STATS` (receive Stats once per second), bit2 `CANCEL_ON_DISCONNECT`
(engine cancels all resting orders of this session when the TCP connection
drops). A session may trade without sending Hello; Hello may be sent once.

### 0x10 NewOrder (40 bytes)
| off | type | field |
|----:|------|-------|
| 8   | u64  | client_tag (opaque, echoed back) |
| 16  | i64  | price |
| 24  | u64  | qty |
| 32  | u32  | symbol |
| 36  | u8   | side |
| 37  | u8   | ord_type |
| 38  | u8   | tif |
| 39  | u8   | reserved |

### 0x11 Cancel (32 bytes)
| off | type | field |
|----:|------|-------|
| 8   | u64  | client_tag |
| 16  | u64  | order_id |
| 24  | u32  | symbol |
| 28  | u32  | reserved |

### 0x12 Modify (48 bytes)
| off | type | field |
|----:|------|-------|
| 8   | u64  | client_tag |
| 16  | u64  | order_id |
| 24  | i64  | new_price |
| 32  | u64  | new_qty (new *remaining* quantity, ≥ 1) |
| 40  | u32  | symbol |
| 44  | u32  | reserved |

Same price and smaller qty keeps time priority. Any other change moves the
order to the back of the queue at the new price; if the new price crosses the
spread the order trades as an aggressor first. The order id never changes.

## Engine → client

Every outbound message starts with the 8-byte header followed by:

| off | type | field  | notes |
|----:|------|--------|-------|
| 8   | u64  | in_seq | sequence number of the input that produced this event (= journal position) |
| 16  | u64  | ts_ns  | engine wall clock, ns since Unix epoch |

### 0x40 HelloAck (40 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u32  | session_id |
| 28  | u32  | flags (echo) |
| 32  | u32  | symbol_count |
| 36  | u32  | max_price_ticks |

### 0x20 Ack (64 bytes) — order accepted (sent before any fills)
| off | type | field |
|----:|------|-------|
| 24  | u64  | client_tag |
| 32  | u64  | order_id |
| 40  | i64  | price |
| 48  | u64  | qty |
| 56  | u32  | symbol |
| 60  | u8   | side |
| 61  | u8   | ord_type |
| 62  | u8   | tif |
| 63  | u8   | reserved |

### 0x21 Reject (40 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u64  | client_tag |
| 32  | u32  | symbol |
| 36  | u32  | reason |

Reasons: `1` unknown symbol, `2` bad price, `3` bad qty, `4` unknown order,
`5` not owner, `6` bad field value, `7` book full.

### 0x22 Fill (72 bytes) — private, to the order owner
| off | type | field |
|----:|------|-------|
| 24  | u64  | client_tag (of the order being filled) |
| 32  | u64  | order_id |
| 40  | i64  | price |
| 48  | u64  | qty |
| 56  | u64  | leaves (remaining qty after this fill) |
| 64  | u32  | symbol |
| 68  | u8   | side |
| 69  | u8   | liquidity: `0` maker, `1` taker |
| 70  | u16  | reserved |

### 0x23 Cancelled (56 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u64  | client_tag (of the order) |
| 32  | u64  | order_id |
| 40  | u64  | cancelled_qty |
| 48  | u32  | symbol |
| 52  | u32  | reason: `0` user, `1` IOC/market remainder, `2` FOK not fillable, `3` disconnect |

### 0x24 Modified (64 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u64  | client_tag (of the Modify request) |
| 32  | u64  | order_id |
| 40  | i64  | price |
| 48  | u64  | qty (remaining after any immediate fills) |
| 56  | u32  | symbol |
| 60  | u8   | priority_kept (`1`/`0`) |
| 61  | u8×3 | reserved |

## Market data (sessions with `MARKET_DATA`)

### 0x30 Trade (64 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u32  | symbol |
| 28  | u8   | aggressor_side |
| 29  | u8×3 | reserved |
| 32  | i64  | price |
| 40  | u64  | qty |
| 48  | u64  | maker_order_id |
| 56  | u64  | taker_order_id |

### 0x31 BookLevel (56 bytes) — absolute state of one price level
| off | type | field |
|----:|------|-------|
| 24  | u32  | symbol |
| 28  | u8   | side |
| 29  | u8×3 | reserved |
| 32  | i64  | price |
| 40  | u64  | total_qty (`0` = level removed) |
| 48  | u32  | order_count |
| 52  | u32  | reserved |

Updates are conflated: by default the engine publishes each touched level
once per batch of inputs (up to 256), with its final state, after the
batch's trades; with `--no-conflate`, once per input. Levels carry absolute
values, so conflation loses only intermediate states, and a lost update is
healed by the next one for the same level. Trades are never conflated.

### 0x34 SnapshotEnd (32 bytes)
| off | type | field |
|----:|------|-------|
| 24  | u32  | symbol_count |
| 28  | u32  | reserved |

After Hello with `MARKET_DATA` the engine sends one BookLevel per non-empty
level of every symbol, then SnapshotEnd, then the live stream. Snapshot and
stream are produced by the matching thread, so there is no gap between them.

### 0x32 Stats (80 bytes, once per second, sessions with `STATS`)
| off | type | field |
|----:|------|-------|
| 24  | u64  | msgs_total |
| 32  | u64  | trades_total |
| 40  | u64  | resting_orders |
| 48  | u64  | msgs_last_sec |
| 56  | u32  | p50_ns   (matching-thread time per input, last second) |
| 60  | u32  | p99_ns |
| 64  | u32  | p999_ns |
| 68  | u32  | max_ns |
| 72  | u32  | sessions |
| 76  | u32  | reserved |
