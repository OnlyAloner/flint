// Package bots generates synthetic but plausible order flow for the live
// demo. Every bot is its own engine session with CANCEL_ON_DISCONNECT:
// market makers quote several levels around a per-symbol fair value that
// follows a random walk with jumps, and takers hit them with IOC/market
// bursts. Each bot measures request → Ack/Modified/Reject round trips.
package bots

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Symbol is an engine symbol and its starting fair value in ticks.
type Symbol struct {
	ID  uint32
	Mid int64
}

// Config configures a bot swarm.
type Config struct {
	Addr            string
	Symbols         []Symbol
	MaxPrice        int64
	Rate            float64 // total messages per second across all bots
	TakerShare      float64 // fraction of Rate given to takers (default 0.25)
	MakersPerSymbol int
	Takers          int
	Levels          int           // quote levels per side per maker
	ReportEvery     time.Duration // latency log period
	Seed            uint64
	Logger          *slog.Logger
}

// Report is one latency/throughput sample, as logged every ReportEvery.
type Report struct {
	Sent, Fills, Rejects uint64
	RejectsBy            [8]uint64 // by wire.RejectReason
	Elapsed              time.Duration
	RTT                  *hist.Histogram
}

func (r Report) String() string {
	secs := r.Elapsed.Seconds()
	rej := fmt.Sprint(r.Rejects)
	if r.Rejects > 0 {
		var parts []string
		for reason, n := range r.RejectsBy {
			if n > 0 {
				parts = append(parts, fmt.Sprintf("%v: %d", wire.RejectReason(reason), n))
			}
		}
		rej += " (" + strings.Join(parts, ", ") + ")"
	}
	return fmt.Sprintf("sent %.0f msg/s, fills %.0f/s, rejects %s | rtt p50=%s p99=%s p99.9=%s max=%s (n=%d)",
		float64(r.Sent)/secs, float64(r.Fills)/secs, rej,
		hist.Fmt(r.RTT.Quantile(0.5)), hist.Fmt(r.RTT.Quantile(0.99)),
		hist.Fmt(r.RTT.Quantile(0.999)), hist.Fmt(r.RTT.Max()), r.RTT.Count())
}

// Run starts the swarm and blocks until ctx ends. onReport, if non-nil, is
// called with each periodic sample (it is also logged).
func Run(ctx context.Context, cfg Config, onReport func(Report)) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.ReportEvery <= 0 {
		cfg.ReportEvery = 10 * time.Second
	}
	nMakers := cfg.MakersPerSymbol * len(cfg.Symbols)
	if nMakers+cfg.Takers == 0 {
		return fmt.Errorf("bots: nothing to run")
	}
	// Makers carry most of the flow (quotes and requotes), takers the rest.
	share := cfg.TakerShare
	if share <= 0 || share >= 1 {
		share = 0.25
	}
	makerRate, takerRate := cfg.Rate*(1-share), cfg.Rate*share
	if cfg.Takers == 0 {
		makerRate = cfg.Rate
	}
	if nMakers == 0 {
		takerRate = cfg.Rate
	}

	fairs := make([]*Fair, len(cfg.Symbols))
	ids := make([]uint32, len(cfg.Symbols))
	for i, s := range cfg.Symbols {
		fairs[i] = NewFair(s.Mid, cfg.MaxPrice)
		ids[i] = s.ID
	}

	var wg sync.WaitGroup
	var all []*base
	start := func(b *base, loop func(context.Context)) {
		all = append(all, b)
		wg.Go(func() { b.run(ctx) })
		wg.Go(func() { loop(ctx) })
	}
	wg.Go(func() { walk(ctx, fairs, cfg.Seed, 50*time.Millisecond) })
	for i, s := range cfg.Symbols {
		for k := range cfg.MakersPerSymbol {
			b := newBase(fmt.Sprintf("mm-%d-%d", s.ID, k), cfg.Addr, cfg.Logger)
			m := newMaker(b, s.ID, fairs[i], cfg.Levels, makerRate/float64(nMakers), cfg.Seed+uint64(100*i+k))
			start(b, m.loop)
		}
	}
	for k := range cfg.Takers {
		b := newBase(fmt.Sprintf("taker-%d", k), cfg.Addr, cfg.Logger)
		t := newTaker(b, ids, fairs, takerRate/float64(cfg.Takers), cfg.Seed+uint64(1000+k))
		start(b, t.loop)
	}

	wg.Go(func() {
		tick := time.NewTicker(cfg.ReportEvery)
		defer tick.Stop()
		last := time.Now()
		var prevSent, prevFills, prevRej uint64
		var prevBy [8]uint64
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-tick.C:
				r := Report{Elapsed: now.Sub(last), RTT: hist.New()}
				var sent, fills, rej uint64
				for _, b := range all {
					sent += b.sent.Load()
					fills += b.fills.Load()
					rej += b.rejects.Load()
					b.drainLatency(r.RTT)
					for i := range r.RejectsBy {
						r.RejectsBy[i] += b.rejectsBy[i].Load()
					}
				}
				for i := range r.RejectsBy {
					r.RejectsBy[i], prevBy[i] = r.RejectsBy[i]-prevBy[i], r.RejectsBy[i]
				}
				r.Sent, r.Fills, r.Rejects = sent-prevSent, fills-prevFills, rej-prevRej
				prevSent, prevFills, prevRej, last = sent, fills, rej, now
				cfg.Logger.Info("bots: " + r.String())
				if onReport != nil {
					onReport(r)
				}
			}
		}
	})
	wg.Wait()
	return ctx.Err()
}
