package market

import (
	"slices"
	"testing"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

func TestBookApplyKeepsSidesSorted(t *testing.T) {
	var b Book
	for _, p := range []int64{100, 103, 101, 99, 102} {
		b.Apply(wire.Buy, p, uint64(p), 1)
		b.Apply(wire.Sell, p+10, uint64(p), 2)
	}
	if got := prices(b.Top(wire.Buy, 10)); !slices.Equal(got, []int64{103, 102, 101, 100, 99}) {
		t.Fatalf("bids %v", got)
	}
	if got := prices(b.Top(wire.Sell, 3)); !slices.Equal(got, []int64{109, 110, 111}) {
		t.Fatalf("asks %v", got)
	}
	b.Apply(wire.Buy, 101, 7, 3) // update in place
	b.Apply(wire.Buy, 103, 0, 0) // remove best
	b.Apply(wire.Buy, 50, 0, 0)  // remove unknown: no-op
	if got := b.Top(wire.Buy, 2); !slices.Equal(got, []Level{{102, 102, 1}, {101, 7, 3}}) {
		t.Fatalf("after updates %v", got)
	}
	if mid, ok := b.Mid(); !ok || mid != (102+109)/2 {
		t.Fatalf("mid %d %v", mid, ok)
	}
	b.Reset()
	if _, ok := b.Mid(); ok || b.Depth(wire.Sell) != 0 {
		t.Fatal("reset")
	}
}

func prices(l []Level) []int64 {
	out := make([]int64, len(l))
	for i, x := range l {
		out[i] = x.Price
	}
	return out
}

func TestDiffLevels(t *testing.T) {
	prev := []Level{{105, 10, 1}, {104, 5, 1}, {103, 1, 1}}
	cur := []Level{{106, 2, 1}, {105, 10, 1}, {104, 6, 2}}
	got := DiffLevels(nil, prev, cur)
	want := []Level{{103, 0, 0}, {106, 2, 1}, {104, 6, 2}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if d := DiffLevels(nil, cur, cur); len(d) != 0 {
		t.Fatalf("no-change diff %v", d)
	}
}

func TestCandles(t *testing.T) {
	c := NewCandles(3)
	if _, ok := c.Extend(1); ok {
		t.Fatal("extend on empty series")
	}
	c.AddTrade(10, 100, 1)
	c.AddTrade(10, 104, 2)
	c.AddTrade(10, 98, 1)
	c.AddTrade(9, 101, 1) // late trade folds into the newest bar
	if b, _ := c.Last(); b != (Candle{T: 10, O: 100, H: 104, L: 98, C: 101, Volume: 5}) {
		t.Fatalf("bar %+v", b)
	}
	c.AddTrade(11, 105, 1)
	if b, _ := c.Last(); b.O != 101 || b.L != 101 || b.H != 105 {
		t.Fatalf("next bar should open at previous close: %+v", b)
	}
	if b, ok := c.Extend(12); !ok || b != (Candle{T: 12, O: 105, H: 105, L: 105, C: 105}) {
		t.Fatalf("flat bar %+v", b)
	}
	c.Extend(13) // evicts T=10
	if c.Len() != 3 || c.At(0).T != 11 || c.At(2).T != 13 {
		t.Fatalf("ring: len=%d first=%d last=%d", c.Len(), c.At(0).T, c.At(2).T)
	}
}
