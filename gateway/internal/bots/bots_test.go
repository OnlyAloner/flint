package bots

import (
	"context"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/enginesim"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

func TestSwarmTradesAtTargetRate(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	eng := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144})
	go eng.Serve(ln)
	defer eng.Close()

	var mu sync.Mutex
	var reports []Report
	ctx, cancel := context.WithTimeout(context.Background(), 2200*time.Millisecond)
	defer cancel()
	err = Run(ctx, Config{
		Addr:            ln.Addr().String(),
		Symbols:         []Symbol{{1, 12000}, {2, 4550}, {3, 98000}},
		MaxPrice:        262144,
		Rate:            800,
		MakersPerSymbol: 2,
		Takers:          2,
		Levels:          5,
		ReportEvery:     time.Second,
		Seed:            42,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, func(r Report) {
		mu.Lock()
		reports = append(reports, r)
		mu.Unlock()
	})
	if err != context.DeadlineExceeded {
		t.Fatalf("Run: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(reports) < 2 {
		t.Fatalf("%d reports", len(reports))
	}
	r := reports[1] // the first second includes connection setup
	rate := float64(r.Sent) / r.Elapsed.Seconds()
	if rate < 600 || rate > 1000 {
		t.Errorf("sent %.0f msg/s, want ~800", rate)
	}
	if r.Fills == 0 {
		t.Error("no fills: takers never crossed the makers")
	}
	if r.RTT.Count() == 0 {
		t.Error("no latency samples")
	}
	if r.Rejects > r.Sent/20 {
		t.Errorf("%d rejects of %d messages", r.Rejects, r.Sent)
	}
}

func TestFairStaysInBand(t *testing.T) {
	f := NewFair(12000, 262144)
	r := rand.New(rand.NewPCG(1, 1))
	for range 200_000 {
		f.step(r, 0.002, 0.01) // far more volatile than the demo
		if v := f.Get(); v < 6000 || v > 18000 {
			t.Fatalf("fair escaped band: %d", v)
		}
	}
}

func TestMakerTargetsNeverCross(t *testing.T) {
	m := newMaker(&base{}, 1, NewFair(4550, 262144), 6, 100, 7)
	for _, fair := range []int64{2, 50, 4550, 98000} {
		for lvl := range 6 {
			bid, ask := m.target(wire.Buy, lvl, fair), m.target(wire.Sell, lvl, fair)
			if bid >= fair || ask <= fair || bid < 1 && fair > 1 {
				t.Fatalf("fair %d lvl %d: bid %d ask %d", fair, lvl, bid, ask)
			}
		}
	}
}
