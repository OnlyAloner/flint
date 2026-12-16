package bots

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"strings"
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
		Addr:              ln.Addr().String(),
		Symbols:           []Symbol{{1, 12000}, {2, 4550}, {3, 98000}},
		MaxPrice:          262144,
		Rate:              800,
		MakersPerSymbol:   2,
		Takers:            2,
		InformedPerSymbol: 1,
		Levels:            5,
		ReportEvery:       time.Second,
		Seed:              42,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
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

func TestValueStaysInBandAndClustersVolatility(t *testing.T) {
	v := NewValue(12000, 262144, DefaultValueParams)
	r := rand.New(rand.NewPCG(1, 1))
	var rets []float64
	prev := 12000.0
	for range 500_000 { // ~14 hours of 100 ms steps
		v.step(r, DefaultValueParams)
		x := float64(v.Get())
		if x < 12000*0.59 || x > 12000*1.41 {
			t.Fatalf("value escaped band: %v", x)
		}
		rets = append(rets, math.Log(x/prev))
		prev = x
	}
	// Volatility clustering: |r_t| and |r_t+1| are positively correlated,
	// while the returns themselves are not.
	if c := autocorr(rets, true); c < 0.05 {
		t.Errorf("abs-return autocorrelation %.3f, want clustering", c)
	}
	if c := autocorr(rets, false); math.Abs(c) > 0.05 {
		t.Errorf("return autocorrelation %.3f, want ~0", c)
	}
	// Fat tails: excess kurtosis well above a normal's 0.
	if k := kurtosis(rets); k < 3 {
		t.Errorf("excess kurtosis %.2f, want fat tails", k)
	}
}

func autocorr(x []float64, abs bool) float64 {
	y := make([]float64, len(x))
	var mean float64
	for i, v := range x {
		if abs {
			v = math.Abs(v)
		}
		y[i] = v
		mean += v
	}
	mean /= float64(len(y))
	var num, den float64
	for i := range y {
		d := y[i] - mean
		den += d * d
		if i > 0 {
			num += d * (y[i-1] - mean)
		}
	}
	return num / den
}

func kurtosis(x []float64) float64 {
	var m, m2, m4 float64
	for _, v := range x {
		m += v
	}
	m /= float64(len(x))
	for _, v := range x {
		d := (v - m) * (v - m)
		m2 += d
		m4 += d * d
	}
	n := float64(len(x))
	m2, m4 = m2/n, m4/n
	return m4/(m2*m2) - 3
}

func TestMakerPlanNeverCrossesAndSkewsWithInventory(t *testing.T) {
	feed := NewFeed("unused:0", []uint32{1}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	m := newMaker(&base{}, 1, feed, 4550, 8, 100, 7)
	bids, asks := make([]quote, 8), make([]quote, 8)
	for _, v := range []View{
		{Ready: true, Bid: 4549, Ask: 4551, BidQty: 100, AskQty: 100, VolBps: 3},
		{Ready: true, Bid: 4549, Ask: 4551, BidQty: 5, AskQty: 900, VolBps: 40, Flow: 1},
		{Ready: true, Bid: 2, Ask: 3, BidQty: 1, AskQty: 1},
		{}, // cold start: quotes around the configured mid
	} {
		m.plan(&v, bids, asks)
		for i := range 8 {
			if bids[i].price >= asks[0].price || (v.Ask > 0 && bids[i].price >= v.Ask) || (v.Bid > 0 && asks[i].price <= v.Bid) {
				t.Fatalf("view %+v lvl %d: bid %d ask %d", v, i, bids[i].price, asks[i].price)
			}
			if i > 0 && ((bids[i].qty > 0 && bids[i].price >= bids[i-1].price) || asks[i].price <= asks[i-1].price) {
				t.Fatalf("ladder not monotonic at %d: %v %v", i, bids, asks)
			}
		}
	}
	calm := View{Ready: true, Bid: 4549, Ask: 4551, BidQty: 100, AskQty: 100, VolBps: 2}
	m.plan(&calm, bids, asks)
	flatBid, flatAsk := bids[0].price, asks[0].price
	m.inv = m.p.maxInv // long to the limit: lower quotes, stop buying
	m.plan(&calm, bids, asks)
	if bids[0].price > flatBid || asks[0].price > flatAsk || bids[0].qty != 0 {
		t.Fatalf("long inventory: bid %v (was %d) ask %v (was %d)", bids[0], flatBid, asks[0], flatAsk)
	}
}

func TestPoissonTerminatesOnBadInput(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for _, m := range []float64{math.NaN(), math.Inf(1), -1, 0, 1e-9, 3, 29.9, 31, 1e6} {
		if k := poisson(r, m); k < 0 {
			t.Fatalf("poisson(%v) = %d", m, k)
		}
	}
}

// syncBuf collects log output from several goroutines.
type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestWhalesWorkParentOrders(t *testing.T) {
	for _, style := range []whaleStyle{whaleSlicer, whaleIceberg, whaleWall} {
		t.Run(style.String(), func(t *testing.T) {
			t.Parallel()
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			eng := enginesim.New(enginesim.Config{Symbols: 3, MaxPrice: 262144})
			go eng.Serve(ln)
			defer eng.Close()

			var logs syncBuf
			var mu sync.Mutex
			var whaleQty, campaigns, sent, rejects uint64
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			_ = Run(ctx, Config{
				Addr:              ln.Addr().String(),
				Symbols:           []Symbol{{1, 12000}, {2, 4550}, {3, 98000}},
				MaxPrice:          262144,
				Rate:              3000,
				MakersPerSymbol:   3,
				Takers:            2,
				InformedPerSymbol: 1,
				WhalesPerSymbol:   1,
				WhaleIdle:         1500 * time.Millisecond,
				Levels:            5,
				ReportEvery:       time.Second,
				Seed:              7,
				Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
				whaleStyles:       []whaleStyle{style},
			}, func(r Report) {
				mu.Lock()
				whaleQty += r.WhaleQty
				campaigns += r.WhaleCampaigns
				sent += r.Sent
				rejects += r.Rejects
				mu.Unlock()
			})
			mu.Lock()
			defer mu.Unlock()
			out := logs.String()
			if campaigns == 0 || !strings.Contains(out, "whale: done") {
				t.Fatalf("no whale campaign finished; log:\n%s", out)
			}
			if whaleQty == 0 {
				t.Fatalf("whales filled nothing; log:\n%s", out)
			}
			for _, l := range strings.Split(out, "\n") {
				if strings.Contains(l, "whale: done") {
					t.Log(l)
					var filled, of uint64
					if i := strings.Index(l, "filled="); i >= 0 {
						fmt.Sscanf(l[i:], "filled=%d of=%d", &filled, &of)
					}
					if of == 0 || filled > of {
						t.Errorf("bad fill accounting: %s", l)
					}
				}
			}
			if !strings.Contains(out, "style="+style.String()) {
				t.Fatalf("no %v campaign", style)
			}
			if rejects > sent/20 {
				t.Errorf("%d rejects of %d messages", rejects, sent)
			}
		})
	}
}

func TestWhaleChildrenRespectTheLimit(t *testing.T) {
	feed := NewFeed("unused:0", []uint32{1}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w := newWhale(&base{}, 1, feed, NewValue(4550, 262144, DefaultValueParams), 4550, time.Minute,
		slog.New(slog.NewTextHandler(io.Discard, nil)), 1)
	now := time.Now()
	for _, side := range []wire.Side{wire.Buy, wire.Sell} {
		w.c = &campaign{side: side, total: 1000, start: now, deadline: now.Add(time.Minute), limit: 4560}
		if side == wire.Sell {
			w.c.limit = 4540
		}
		for _, px := range []int64{1, 4530, 4540, 4550, 4560, 4570, 1 << 20} {
			got := w.clampLimit(px)
			if (side == wire.Buy && (got > 4560 || got > px)) || (side == wire.Sell && (got < 4540 || got < px)) || got < 1 {
				t.Fatalf("%v clamp(%d) = %d", side, px, got)
			}
		}
	}
	// Far behind schedule: everything left over the time share is due now.
	w.c = &campaign{side: wire.Buy, total: 1000, start: now.Add(-30 * time.Second), deadline: now.Add(30 * time.Second)}
	if b := w.behind(now, &View{}); b < 390 || b > 410 {
		t.Fatalf("behind = %d, want ~400 (80%% of half the parent)", b)
	}
}

func TestValueNudge(t *testing.T) {
	p := DefaultValueParams
	p.Sigma, p.JumpProb = 1e-12, 0
	v := NewValue(10000, 262144, p)
	r := rand.New(rand.NewPCG(1, 1))
	v.Nudge(0.002)
	v.Nudge(math.NaN())
	v.step(r, p)
	if got := v.Get(); got < 10019 || got > 10021 {
		t.Fatalf("after a +20 bp nudge value = %d, want ~10020", got)
	}
	v.step(r, p)
	if got := v.Get(); got < 10019 || got > 10021 {
		t.Fatalf("a nudge applied twice: %d", got)
	}
}
