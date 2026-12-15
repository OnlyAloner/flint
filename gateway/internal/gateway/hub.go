package gateway

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/coder/websocket"

	"github.com/OnlyAloner/flint/gateway/internal/market"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

const (
	wsSendQueue    = 256 // messages; ~25 s of deltas
	wsWriteTimeout = 5 * time.Second
	wsPingInterval = 20 * time.Second
	wsReadLimit    = 1 << 10 // browsers send nothing but control frames
)

// wsClient is one browser connection. Messages are queued without blocking;
// a client whose queue overflows is disconnected rather than slowing others.
type wsClient struct {
	ip      string
	v       *visitor
	out     chan []byte
	cancel  context.CancelFunc
	dropped bool   // guarded by Gateway.mu
	why     string // close reason when dropped
}

// sendLocked queues msg for c. Never blocks.
func (g *Gateway) sendLocked(c *wsClient, msg []byte) {
	if c.dropped {
		return
	}
	select {
	case c.out <- msg:
	default:
		g.metrics.wsSlowDropped.Add(1)
		g.dropLocked(c, "slow consumer")
	}
}

func (g *Gateway) dropLocked(c *wsClient, why string) {
	if !c.dropped {
		c.dropped = true
		c.why = why
		c.cancel()
	}
}

func (g *Gateway) broadcastLocked(msg []byte) {
	for c := range g.clients {
		g.sendLocked(c, msg)
	}
}

func (g *Gateway) closeAllClients() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for c := range g.clients {
		g.dropLocked(c, "server shutting down")
	}
}

// ServeWS upgrades to a WebSocket, sends the snapshot and then streams
// deltas and the visitor's private order events.
func (g *Gateway) ServeWS(w http.ResponseWriter, r *http.Request) {
	ip := g.clientIP(r)
	// Every new session costs a full snapshot (~150 KB of JSON): cap the
	// rate of new sessions globally so connect/disconnect churn cannot burn
	// the gateway's CPU and bandwidth.
	if !g.wsGate.allow("*", time.Now()) {
		g.metrics.shed.Add(1)
		w.Header().Set("Retry-After", "2")
		writeError(w, http.StatusServiceUnavailable, "busy, try again in a moment")
		return
	}
	g.mu.Lock()
	switch {
	case len(g.clients) >= g.cfg.MaxWSClients:
		g.mu.Unlock()
		writeError(w, http.StatusServiceUnavailable, "too many viewers right now, try again later")
		return
	case g.perIP[ip] >= g.cfg.MaxWSPerIP:
		g.mu.Unlock()
		writeError(w, http.StatusTooManyRequests, "too many connections from your address")
		return
	}
	g.perIP[ip]++ // reserve the slot before the (slow) upgrade
	g.mu.Unlock()
	release := func() {
		g.mu.Lock()
		if g.perIP[ip]--; g.perIP[ip] <= 0 {
			delete(g.perIP, ip)
		}
		g.mu.Unlock()
	}

	// The server's read/write timeouts guard plain HTTP; a WebSocket is
	// long-lived and has its own per-write timeout and pings.
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: g.cfg.OriginPatterns})
	if err != nil {
		release()
		return // Accept already wrote the HTTP error
	}
	defer release()
	conn.SetReadLimit(wsReadLimit)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	c := &wsClient{ip: ip, out: make(chan []byte, wsSendQueue), cancel: cancel}
	c.v = &visitor{id: newToken(), client: c, orders: make(map[uint64]*vorder)}

	g.mu.Lock()
	g.clients[c] = struct{}{}
	g.visitors[c.v.id] = c.v
	g.sendLocked(c, g.snapshotLocked(c))
	g.metrics.wsClients.Store(int64(len(g.clients)))
	g.mu.Unlock()
	g.metrics.wsConnections.Add(1)

	g.writeLoop(conn.CloseRead(ctx), conn, c)

	g.mu.Lock()
	delete(g.clients, c)
	g.closeVisitorLocked(c.v)
	why := c.why
	g.metrics.wsClients.Store(int64(len(g.clients)))
	g.mu.Unlock()

	if why != "" {
		conn.Close(websocket.StatusPolicyViolation, why)
	} else {
		conn.CloseNow()
	}
}

func (g *Gateway) writeLoop(ctx context.Context, conn *websocket.Conn, c *wsClient) {
	ping := time.NewTicker(wsPingInterval)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-c.out:
			wctx, cancel := context.WithTimeout(ctx, wsWriteTimeout)
			err := conn.Write(wctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				return
			}
		case <-ping.C:
			pctx, cancel := context.WithTimeout(ctx, wsWriteTimeout)
			err := conn.Ping(pctx)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// snapshotLocked renders the full state for one client.
func (g *Gateway) snapshotLocked(c *wsClient) []byte {
	snap := snapshotJSON{
		Engine:    engineJSON{Connected: g.connected && g.ready},
		Books:     make(map[uint32]bookJSON, len(g.syms)),
		Trades:    []tradeJSON{},
		Candles:   make(map[uint32][]candleJSON, len(g.syms)),
		Stats:     g.stats,
		StatsHist: slices.Clone(tail(g.statsHist, g.cfg.StatsHistory)),
		Limits: limitsJSON{MaxQty: g.cfg.MaxQty, MaxOpen: g.cfg.MaxOpenOrders,
			Band: g.cfg.PriceBand, Rate: g.cfg.APIRate},
	}
	if snap.StatsHist == nil {
		snap.StatsHist = []statsJSON{}
	}
	for _, s := range g.syms {
		snap.Symbols = append(snap.Symbols, symbolJSON{ID: s.ID, Name: s.Name,
			Tick: g.cfg.TickSize, DP: g.cfg.Decimals, Mid: s.Mid})
		// Browsers start from exactly what later deltas are diffed against.
		snap.Books[s.ID] = bookJSON{
			Bids: levelsJSON([]levelJSON{}, s.view[wire.Buy]),
			Asks: levelsJSON([]levelJSON{}, s.view[wire.Sell]),
		}
		snap.Trades = append(snap.Trades, tail(s.trades, g.cfg.TradeHistory)...)
		cs := make([]candleJSON, 0, s.candles.Len())
		for i := range s.candles.Len() {
			cs = append(cs, toCandleJSON(s.candles.At(i)))
		}
		snap.Candles[s.ID] = cs
	}
	slices.SortStableFunc(snap.Trades, func(a, b tradeJSON) int { return cmp.Compare(a.TS, b.TS) })

	you := youJSON{ID: c.v.id, Orders: []orderJSON{}, Fills: slices.Clone(tail(c.v.fills, 50))}
	if you.Fills == nil {
		you.Fills = []fillJSON{}
	}
	for _, o := range c.v.orders {
		you.Orders = append(you.Orders, o.json())
	}
	slices.SortFunc(you.Orders, func(a, b orderJSON) int { return cmp.Compare(a.TS, b.TS) })

	// {"t":"snapshot","you":{...},<common fields>}
	common := mustJSON(snap)
	out := make([]byte, 0, len(common)+256)
	out = append(out, `{"t":"snapshot","you":`...)
	out = append(out, mustJSON(you)...)
	out = append(out, ',')
	out = append(out, common[1:]...)
	return out
}

func (g *Gateway) flushLoop(ctx context.Context) {
	t := time.NewTicker(g.cfg.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			g.flush(now)
		}
	}
}

// flush sends one coalesced delta with everything that changed since the
// previous flush: per-level book changes inside the top-N window, new trades,
// touched candles and the latest stats.
func (g *Gateway) flush(now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.flushFillsLocked()
	d := deltaJSON{T: "delta"}
	sec := now.Unix()
	var diff []market.Level
	for _, s := range g.syms {
		if g.connected {
			if c, ok := s.candles.Extend(sec); ok {
				s.markCandle(c)
			}
		}
		if g.ready {
			var bd bookDeltaJSON
			for side := range s.view {
				cur := s.book.Top(wire.Side(side), g.cfg.BookDepth)
				diff = market.DiffLevels(diff[:0], s.view[side], cur)
				if len(diff) == 0 {
					continue
				}
				if wire.Side(side) == wire.Buy {
					bd.Bids = levelsJSON(nil, diff)
				} else {
					bd.Asks = levelsJSON(nil, diff)
				}
				s.view[side] = append(s.view[side][:0], cur...)
			}
			if bd.Bids != nil || bd.Asks != nil {
				if d.Books == nil {
					d.Books = make(map[uint32]*bookDeltaJSON)
				}
				d.Books[s.ID] = &bd
			}
		}
		if s.dirtyFrom != 0 {
			var cs []candleJSON
			for i := s.candles.Len() - 1; i >= 0; i-- {
				c := s.candles.At(i)
				if c.T < s.dirtyFrom {
					break
				}
				cs = append(cs, toCandleJSON(c))
			}
			slices.Reverse(cs)
			if d.Candles == nil {
				d.Candles = make(map[uint32][]candleJSON)
			}
			d.Candles[s.ID] = cs
			s.dirtyFrom = 0
		}
	}
	if len(g.deltaTrades) > 0 {
		d.Trades = slices.Clone(tail(g.deltaTrades, 4*g.cfg.TradeHistory))
		g.deltaTrades = g.deltaTrades[:0]
	}
	if g.statsDirty {
		d.Stats = g.stats
		g.statsDirty = false
	}
	if d.Books == nil && d.Trades == nil && d.Candles == nil && d.Stats == nil {
		return
	}
	g.metrics.deltas.Add(1)
	g.broadcastLocked(mustJSON(d))
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		// Only plain structs are marshalled here; failure is a programming error.
		panic(errors.New("gateway: marshal: " + err.Error()))
	}
	return b
}
