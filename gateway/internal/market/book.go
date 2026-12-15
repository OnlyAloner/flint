// Package market holds the gateway's view of public market data: L2 books
// rebuilt from absolute BookLevel updates, and 1-second OHLCV candles.
// Types are not safe for concurrent use; the gateway guards them with a lock.
package market

import (
	"slices"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Level is one aggregated price level.
type Level struct {
	Price  int64
	Qty    uint64
	Orders uint32
}

// Book is an L2 order book. Each side is a slice sorted best-first, which
// keeps top-N reads allocation-free and is fast for the tens to hundreds of
// levels a demo book holds.
type Book struct {
	bids []Level // descending price
	asks []Level // ascending price
}

func (b *Book) side(s wire.Side) *[]Level {
	if s == wire.Buy {
		return &b.bids
	}
	return &b.asks
}

func search(levels []Level, s wire.Side, price int64) (int, bool) {
	return slices.BinarySearchFunc(levels, price, func(l Level, p int64) int {
		if s == wire.Buy {
			return compare(p, l.Price)
		}
		return compare(l.Price, p)
	})
}

func compare(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// Apply sets the absolute state of one level; qty 0 removes it.
func (b *Book) Apply(s wire.Side, price int64, qty uint64, orders uint32) {
	lv := b.side(s)
	i, found := search(*lv, s, price)
	switch {
	case qty == 0 && found:
		*lv = slices.Delete(*lv, i, i+1)
	case qty == 0:
	case found:
		(*lv)[i] = Level{price, qty, orders}
	default:
		*lv = slices.Insert(*lv, i, Level{price, qty, orders})
	}
}

// Top returns up to n best levels of a side. The slice aliases the book and
// is valid until the next Apply; copy it to keep it.
func (b *Book) Top(s wire.Side, n int) []Level {
	lv := *b.side(s)
	return lv[:min(n, len(lv))]
}

// Best returns the best price of a side.
func (b *Book) Best(s wire.Side) (int64, bool) {
	lv := *b.side(s)
	if len(lv) == 0 {
		return 0, false
	}
	return lv[0].Price, true
}

// Depth returns the number of levels on a side.
func (b *Book) Depth(s wire.Side) int { return len(*b.side(s)) }

// Mid returns the midpoint of the best bid and ask, if both exist.
func (b *Book) Mid() (int64, bool) {
	bid, ok1 := b.Best(wire.Buy)
	ask, ok2 := b.Best(wire.Sell)
	if !ok1 || !ok2 {
		return 0, false
	}
	return (bid + ask) / 2, true
}

// Reset empties the book.
func (b *Book) Reset() {
	b.bids = b.bids[:0]
	b.asks = b.asks[:0]
}

// DiffLevels compares two best-first windows of the same side and appends to
// dst one entry per level that changed: the new state, or Qty 0 for a level
// that left the window. It is how the gateway turns "top 20 now" into a
// coalesced delta against "top 20 last sent".
func DiffLevels(dst []Level, prev, cur []Level) []Level {
	for _, p := range prev {
		if !slices.ContainsFunc(cur, func(c Level) bool { return c.Price == p.Price }) {
			dst = append(dst, Level{Price: p.Price})
		}
	}
	for _, c := range cur {
		i := slices.IndexFunc(prev, func(p Level) bool { return p.Price == c.Price })
		if i < 0 || prev[i] != c {
			dst = append(dst, c)
		}
	}
	return dst
}
