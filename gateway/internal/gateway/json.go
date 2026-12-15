package gateway

import (
	"strconv"

	"github.com/OnlyAloner/flint/gateway/internal/market"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// JSON shapes of the WebSocket feed; see README.md "WebSocket feed".

type symbolJSON struct {
	ID   uint32  `json:"id"`
	Name string  `json:"name"`
	Tick float64 `json:"tick"`
	DP   int     `json:"dp"`
	Mid  int64   `json:"mid"`
}

// levelJSON is [price, qty, orders].
type levelJSON [3]int64

type bookJSON struct {
	Bids []levelJSON `json:"bids"`
	Asks []levelJSON `json:"asks"`
}

type bookDeltaJSON struct {
	Bids []levelJSON `json:"bids,omitempty"`
	Asks []levelJSON `json:"asks,omitempty"`
}

type tradeJSON struct {
	Sym  uint32 `json:"sym"`
	P    int64  `json:"p"`
	Q    uint64 `json:"q"`
	Side string `json:"side"`
	TS   int64  `json:"ts"`
}

// candleJSON is [t_sec, open, high, low, close, volume].
type candleJSON [6]int64

type statsJSON struct {
	TS          int64  `json:"ts"`
	MsgsTotal   uint64 `json:"msgsTotal"`
	TradesTotal uint64 `json:"tradesTotal"`
	Resting     uint64 `json:"resting"`
	MsgsSec     uint64 `json:"msgsSec"`
	P50         uint32 `json:"p50"`
	P99         uint32 `json:"p99"`
	P999        uint32 `json:"p999"`
	Max         uint32 `json:"max"`
	Sessions    uint32 `json:"sessions"`
}

type orderJSON struct {
	Ref    string `json:"ref"`
	ID     string `json:"id"`
	Sym    uint32 `json:"sym"`
	Side   string `json:"side"`
	Type   string `json:"type"`
	Price  int64  `json:"price"`
	Qty    uint64 `json:"qty"`
	Leaves uint64 `json:"leaves"`
	Status string `json:"status"`
	TS     int64  `json:"ts"`
}

type fillJSON struct {
	Ref   string `json:"ref"`
	ID    string `json:"id"`
	Sym   uint32 `json:"sym"`
	Side  string `json:"side"`
	Price int64  `json:"price"`
	Qty   uint64 `json:"qty"`
	Liq   string `json:"liq"`
	TS    int64  `json:"ts"`
	// Coalesced fills: a sweep through thousands of resting orders reaches
	// the browser as one event with the count and the volume-weighted price.
	N   int     `json:"n,omitempty"`
	Avg float64 `json:"avg,omitempty"`
}

type youJSON struct {
	ID     string      `json:"id"`
	Orders []orderJSON `json:"orders"`
	Fills  []fillJSON  `json:"fills"`
}

type limitsJSON struct {
	MaxQty  uint64  `json:"maxQty"`
	MaxOpen int     `json:"maxOpen"`
	Band    float64 `json:"band"`
	Rate    float64 `json:"rate"`
}

type engineJSON struct {
	Connected bool `json:"connected"`
}

// snapshotJSON is everything but "t" and "you", which are per client.
type snapshotJSON struct {
	Engine    engineJSON              `json:"engine"`
	Symbols   []symbolJSON            `json:"symbols"`
	Books     map[uint32]bookJSON     `json:"books"`
	Trades    []tradeJSON             `json:"trades"`
	Candles   map[uint32][]candleJSON `json:"candles"`
	Stats     *statsJSON              `json:"stats"`
	StatsHist []statsJSON             `json:"statsHist"`
	Limits    limitsJSON              `json:"limits"`
}

type deltaJSON struct {
	T       string                    `json:"t"`
	Books   map[uint32]*bookDeltaJSON `json:"books,omitempty"`
	Trades  []tradeJSON               `json:"trades,omitempty"`
	Candles map[uint32][]candleJSON   `json:"candles,omitempty"`
	Stats   *statsJSON                `json:"stats,omitempty"`
}

type engineEventJSON struct {
	T         string `json:"t"`
	Connected bool   `json:"connected"`
}

type orderEventJSON struct {
	T      string    `json:"t"`
	Ev     string    `json:"ev"`
	Order  orderJSON `json:"order"`
	Fill   *fillJSON `json:"fill,omitempty"`
	Reason string    `json:"reason,omitempty"`
}

func sideStr(s wire.Side) string {
	if s == wire.Buy {
		return "B"
	}
	return "S"
}

func levelsJSON(dst []levelJSON, ls []market.Level) []levelJSON {
	for _, l := range ls {
		dst = append(dst, levelJSON{l.Price, int64(l.Qty), int64(l.Orders)})
	}
	return dst
}

func toCandleJSON(c market.Candle) candleJSON {
	return candleJSON{c.T, c.O, c.H, c.L, c.C, int64(c.Volume)}
}

func toStatsJSON(m *wire.Stats) statsJSON {
	return statsJSON{
		TS:          int64(m.TsNs / 1e6),
		MsgsTotal:   m.MsgsTotal,
		TradesTotal: m.TradesTotal,
		Resting:     m.RestingOrders,
		MsgsSec:     m.MsgsLastSec,
		P50:         m.P50Ns,
		P99:         m.P99Ns,
		P999:        m.P999Ns,
		Max:         m.MaxNs,
		Sessions:    m.Sessions,
	}
}

func idStr(id uint64) string {
	if id == 0 {
		return ""
	}
	return strconv.FormatUint(id, 10)
}
