// Command flint-loadgen measures engine throughput and order round-trip
// latency with K pipelined connections.
//
//	flint-loadgen --conns 4 --duration 10s              # as fast as the window allows
//	flint-loadgen --conns 4 --duration 10s --rate 200000 # open loop at a fixed rate
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"syscall"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/cli"
	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/loadgen"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

func main() {
	var (
		engine   = flag.String("engine", cli.Env("FLINT_ENGINE_ADDR", "127.0.0.1:9130"), "engine address (env FLINT_ENGINE_ADDR)")
		conns    = flag.Int("conns", 4, "connections")
		duration = flag.Duration("duration", 10*time.Second, "test length")
		warmup   = flag.Duration("warmup", time.Second, "initial period excluded from latency stats")
		rate     = flag.Float64("rate", 0, "total requests/s (0 = unlimited, bounded by --window)")
		window   = flag.Int("window", 256, "max in-flight requests per connection")
		cancel   = flag.Float64("cancel-ratio", 0.45, "share of requests that are cancels")
		seed     = flag.Uint64("seed", 1, "random seed")
	)
	flag.Parse()

	mode := "unlimited rate"
	if *rate > 0 {
		mode = fmt.Sprintf("open loop at %.0f req/s", *rate)
	}
	fmt.Printf("flint-loadgen: %d connections, %s, window %d/conn, %s (+%s warmup excluded from RTT), cancel ratio %.2f\n",
		*conns, mode, *window, *duration, *warmup, *cancel)
	fmt.Printf("host: %s/%s, %d CPUs, %s\n\n", runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version())
	fmt.Printf("%4s %12s %12s %10s   %s\n", "sec", "sent/s", "resp/s", "fills/s", "engine per-input latency (p50 / p99 / p99.9 / max)")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	res, err := loadgen.Run(ctx, loadgen.Config{
		Addr: *engine, Conns: *conns, Duration: *duration + *warmup, Warmup: *warmup, Rate: *rate,
		Window: *window, CancelRatio: *cancel, Seed: *seed,
		Symbols: []loadgen.Symbol{{ID: 1, Mid: 12000}, {ID: 2, Mid: 4550}, {ID: 3, Mid: 98000}},
		OnSecond: func(s loadgen.Second) {
			eng := "-"
			if s.EngineStatsReceived {
				e := s.Engine
				eng = fmt.Sprintf("%s / %s / %s / %s", hist.Fmt(uint64(e.P50Ns)), hist.Fmt(uint64(e.P99Ns)),
					hist.Fmt(uint64(e.P999Ns)), hist.Fmt(uint64(e.MaxNs)))
			}
			fmt.Printf("%4d %12d %12d %10d   %s\n", s.T, s.Sent, s.Recv, s.Fills, eng)
		},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}

	secs := res.Elapsed.Seconds()
	fmt.Printf("\nthroughput: %d requests in %.1fs = %.0f req/s (%d responses, %d acks, %d cancels, %d rejects, %d fills)\n",
		res.Sent, secs, float64(res.Sent)/secs, res.Responses, res.Acks, res.Cancels, res.Rejects, res.Fills)
	h := res.RTT
	fmt.Printf("round trip, request -> Ack/Cancelled/Reject over TCP loopback (%d samples):\n", h.Count())
	fmt.Printf("  min %s  p50 %s  p90 %s  p99 %s  p99.9 %s  p99.99 %s  max %s\n",
		hist.Fmt(h.Min()), hist.Fmt(h.Quantile(0.5)), hist.Fmt(h.Quantile(0.9)), hist.Fmt(h.Quantile(0.99)),
		hist.Fmt(h.Quantile(0.999)), hist.Fmt(h.Quantile(0.9999)), hist.Fmt(h.Max()))
	if res.CoordinatedOmitted {
		fmt.Println("  (open loop: measured from each request's scheduled send time, so stalls are not hidden)")
	} else {
		fmt.Printf("  (closed loop with %d requests in flight per connection: RTT includes queueing behind them)\n", *window)
	}
	printEngine(res.Engine)
}

// printEngine summarises the engine's own per-second Stats for busy seconds.
func printEngine(stats []wire.Stats) {
	var busy []wire.Stats
	// The first sample covers the second before the run started.
	for _, s := range stats[min(1, len(stats)):] {
		if s.MsgsLastSec > 1000 {
			busy = append(busy, s)
		}
	}
	if len(busy) == 0 {
		return
	}
	med := func(f func(wire.Stats) uint32) string {
		v := make([]uint32, len(busy))
		for i, s := range busy {
			v[i] = f(s)
		}
		slices.Sort(v)
		return hist.Fmt(uint64(v[len(v)/2]))
	}
	var peak uint64
	var worst uint32
	for _, s := range busy {
		peak = max(peak, s.MsgsLastSec)
		worst = max(worst, s.MaxNs)
	}
	fmt.Printf("engine matching thread, per input (median of %d busy seconds): p50 %s  p99 %s  p99.9 %s; worst max %s; peak %d inputs/s\n",
		len(busy), med(func(s wire.Stats) uint32 { return s.P50Ns }), med(func(s wire.Stats) uint32 { return s.P99Ns }),
		med(func(s wire.Stats) uint32 { return s.P999Ns }), hist.Fmt(uint64(worst)), peak)
}
