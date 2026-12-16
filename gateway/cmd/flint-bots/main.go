// Command flint-bots drives the live demo with an agent-based market: market
// makers, an uninformed crowd and informed traders around a hidden
// fundamental value (see package bots), each agent on its own engine
// session. Round-trip latency percentiles are logged every --report interval.
package main

import (
	"context"
	"flag"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/bots"
	"github.com/OnlyAloner/flint/gateway/internal/cli"
)

func main() {
	var (
		engine   = flag.String("engine", cli.Env("FLINT_ENGINE_ADDR", "127.0.0.1:9130"), "engine address (env FLINT_ENGINE_ADDR)")
		rate     = flag.Float64("rate", 1500, "total messages per second across all bots")
		share    = flag.Float64("taker-share", 0.25, "fraction of the rate given to the crowd and informed traders (the rest is market-maker quoting)")
		makers   = flag.Int("makers", 3, "market makers per symbol")
		takers   = flag.Int("takers", 3, "uninformed crowd sessions (each trades every symbol)")
		informed = flag.Int("informed", 2, "informed traders per symbol (they see the hidden value)")
		whales   = flag.Int("whales", 1, "whales per symbol (parent orders of many times the book over minutes)")
		whaleGap = flag.Duration("whale-idle", 2*time.Minute, "mean pause between a whale's campaigns")
		levels   = flag.Int("levels", 10, "quote levels per side per maker")
		maxPrice = flag.Int64("max-price", 262144, "engine max price (ticks)")
		report   = flag.Duration("report", 10*time.Second, "latency report interval")
		seed     = flag.Uint64("seed", uint64(time.Now().UnixNano()), "random seed")
		logLevel = flag.String("log-level", "info", "debug | info | warn | error")
		workers  = flag.Int("workers", 0, "goroutines driving the agents (0 = GOMAXPROCS/2)")
		pprofAt  = flag.String("pprof", "", "serve net/http/pprof on this address (e.g. 127.0.0.1:6060)")
	)
	flag.Parse()
	if *pprofAt != "" {
		go func() { _ = http.ListenAndServe(*pprofAt, nil) }()
	}
	log := cli.Logger(*logLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg := bots.Config{
		Addr: *engine,
		Symbols: []bots.Symbol{
			{ID: 1, Mid: 12000}, // ACME 120.00
			{ID: 2, Mid: 4550},  // INIT  45.50
			{ID: 3, Mid: 98000}, // ZETA 980.00
		},
		MaxPrice:          *maxPrice,
		Rate:              *rate,
		TakerShare:        *share,
		MakersPerSymbol:   *makers,
		Takers:            *takers,
		InformedPerSymbol: *informed,
		WhalesPerSymbol:   *whales,
		WhaleIdle:         *whaleGap,
		Workers:           *workers,
		Levels:            *levels,
		ReportEvery:       *report,
		Seed:              *seed,
		Logger:            log,
	}
	log.Info("flint-bots starting", "engine", *engine, "rate", *rate, "makers", *makers*len(cfg.Symbols), "crowd", *takers, "informed", *informed*len(cfg.Symbols), "whales", *whales*len(cfg.Symbols))
	_ = bots.Run(ctx, cfg, nil)
}
