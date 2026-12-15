// Package gateway is the public face of the exchange. It holds one engine
// session (market data + stats + visitor orders), rebuilds L2 books, trades,
// candles and engine stats from it, and fans them out to browsers over a
// WebSocket as a snapshot followed by coalesced deltas at ≤10 Hz. Visitors
// may trade through a small, heavily guarded REST API.
//
// Concurrency: engine callbacks, HTTP handlers and the flush ticker share
// state under one mutex. Critical sections are short and never block on I/O:
// engine sends append to the session's write buffer, and WebSocket sends
// are non-blocking channel pushes (a client that falls behind is dropped).
package gateway

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/market"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Symbol is display configuration for one engine symbol.
type Symbol struct {
	ID   uint32
	Name string
	Mid  int64 // reference price in ticks before the first trade
}

// DefaultSymbols matches `flint-engine --symbols 3`.
var DefaultSymbols = []Symbol{
	{ID: 1, Name: "ACME", Mid: 12000},
	{ID: 2, Name: "INIT", Mid: 4550},
	{ID: 3, Name: "ZETA", Mid: 98000},
}

// Config tunes the gateway. Zero values take the defaults noted.
type Config struct {
	EngineAddr string
	Symbols    []Symbol // default DefaultSymbols
	TickSize   float64  // display tick size; default 0.01
	Decimals   int      // display decimals; default 2

	BookDepth     int           // levels per side sent to browsers; default 20
	TradeHistory  int           // trades per symbol in the snapshot; default 50
	CandleHistory int           // 1-s candles per symbol; default 900 (15 min)
	StatsHistory  int           // stats samples in the snapshot; default 120
	FlushInterval time.Duration // delta batching period; default 100ms (10 Hz)

	MaxWSClients  int     // default 500
	MaxWSPerIP    int     // default 8
	APIRate       float64 // per-IP requests/s; default 5
	APIBurst      int     // default 10
	MaxQty        uint64  // per visitor order; default 10 000 lots
	MaxOpenOrders int     // per visitor, pending + resting; default 10
	PriceBand     float64 // limit price within ±band of reference; default 0.10

	// Global (all clients together) limits. Per-IP limits trust the client
	// address, which a forged proxy header can fake; these do not depend on
	// who is asking and keep the gateway's own cost bounded under a flood.
	WSAcceptRate  float64 // new WebSocket sessions per second; default 20
	APIGlobalRate float64 // visitor API requests per second; default 300
	VolumeRate    float64 // visitor order volume, lots per second, all visitors; default 2 000 000

	// RealIPHeader names a header carrying the client IP set by a trusted
	// reverse proxy (e.g. CF-Connecting-IP). It is honoured only for
	// requests that arrive from a loopback or private address.
	RealIPHeader string
	// OriginPatterns are extra allowed WebSocket origins (host patterns);
	// same-origin is always allowed.
	OriginPatterns []string

	Logger *slog.Logger
}

func (c *Config) defaults() {
	if len(c.Symbols) == 0 {
		c.Symbols = DefaultSymbols
	}
	setDefault(&c.TickSize, 0.01)
	setDefault(&c.Decimals, 2)
	setDefault(&c.BookDepth, 20)
	setDefault(&c.TradeHistory, 50)
	setDefault(&c.CandleHistory, 900)
	setDefault(&c.StatsHistory, 120)
	setDefault(&c.FlushInterval, 100*time.Millisecond)
	setDefault(&c.MaxWSClients, 500)
	setDefault(&c.MaxWSPerIP, 8)
	setDefault(&c.APIRate, 5)
	setDefault(&c.APIBurst, 10)
	setDefault(&c.MaxQty, 10_000)
	setDefault(&c.MaxOpenOrders, 10)
	setDefault(&c.WSAcceptRate, 20)
	setDefault(&c.APIGlobalRate, 300)
	setDefault(&c.VolumeRate, 2_000_000)
	setDefault(&c.PriceBand, 0.10)
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

func setDefault[T int | uint64 | float64 | time.Duration](p *T, v T) {
	if *p <= 0 {
		*p = v
	}
}

type symState struct {
	Symbol
	book      market.Book
	view      [2][]market.Level // top-N per side as last sent to browsers
	trades    []tradeJSON       // most recent, oldest first
	candles   *market.Candles
	dirtyFrom int64 // earliest candle start changed since the last flush; 0 = none
	lastPrice int64
}

// Gateway is the market-data fan-out and visitor order router.
type Gateway struct {
	cfg     Config
	log     *slog.Logger
	sess    *client.Session
	metrics *metrics
	limiter *rateLimiter
	wsGate  *rateLimiter // global, key "*"
	apiGate *rateLimiter // global, key "*"
	volume  *volumeBudget

	mu          sync.Mutex
	connected   bool // engine session is up
	ready       bool // initial book snapshot complete
	maxPrice    int64
	syms        []*symState // index = symbol id - 1
	stats       *statsJSON
	statsHist   []statsJSON
	statsDirty  bool
	deltaTrades []tradeJSON
	clients     map[*wsClient]struct{}
	perIP       map[string]int
	visitors    map[string]*visitor
	orders      map[uint64]*vorder // client_tag → live visitor order
	nextTag     uint64
	rtt         *hist.Histogram // visitor order send → Ack/Reject
}

// New builds a gateway; call Run to connect to the engine.
func New(cfg Config) *Gateway {
	cfg.defaults()
	g := &Gateway{
		cfg:      cfg,
		log:      cfg.Logger,
		metrics:  newMetrics(),
		limiter:  newRateLimiter(cfg.APIRate, float64(cfg.APIBurst)),
		wsGate:   newRateLimiter(cfg.WSAcceptRate, 2*cfg.WSAcceptRate),
		apiGate:  newRateLimiter(cfg.APIGlobalRate, 2*cfg.APIGlobalRate),
		volume:   newVolumeBudget(cfg.VolumeRate, max(cfg.VolumeRate, float64(cfg.MaxQty))),
		clients:  make(map[*wsClient]struct{}),
		perIP:    make(map[string]int),
		visitors: make(map[string]*visitor),
		orders:   make(map[uint64]*vorder),
		rtt:      hist.New(),
	}
	for _, s := range cfg.Symbols {
		g.syms = append(g.syms, &symState{Symbol: s, candles: market.NewCandles(cfg.CandleHistory)})
	}
	g.sess = client.NewSession(client.Config{
		Addr:   cfg.EngineAddr,
		Flags:  wire.FlagMarketData | wire.FlagStats | wire.FlagCancelOnDisconnect,
		Logger: cfg.Logger,
	}, (*feed)(g))
	return g
}

// Run maintains the engine session and the delta ticker until ctx ends.
func (g *Gateway) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Go(func() { _ = g.sess.Run(ctx) })
	wg.Go(func() { g.flushLoop(ctx) })
	wg.Go(func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				g.limiter.gc(now)
			}
		}
	})
	wg.Wait()
	g.closeAllClients()
	return ctx.Err()
}

func (g *Gateway) sym(id uint32) *symState {
	if id == 0 || int(id) > len(g.syms) {
		return nil
	}
	return g.syms[id-1]
}

// refPrice is the price visitor limit orders are banded around: the book
// mid, else the last trade, else the configured start mid.
func (s *symState) refPrice() int64 {
	if mid, ok := s.book.Mid(); ok {
		return mid
	}
	if s.lastPrice != 0 {
		return s.lastPrice
	}
	return s.Mid
}

func nowMs() int64 { return time.Now().UnixMilli() }
