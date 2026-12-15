// Package enginesim is a reference model of the Flint matching engine that
// speaks the v1 wire protocol. It is a test double: simple (one mutex plays
// the matching thread, books are sorted slices) rather than fast, and exists
// so the gateway, bots and loadgen can be tested end to end without the C++
// build. Semantics follow docs/PROTOCOL.md: price-time priority, LIMIT/MARKET,
// GTC/IOC/FOK, Modify with priority rules, absolute BookLevel updates after
// each input, snapshot on Hello, Stats once per second, cancel-on-disconnect.
package enginesim

import (
	"errors"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Config sizes the simulated engine.
type Config struct {
	Symbols       int
	MaxPrice      int64         // prices must be in [1, MaxPrice)
	StatsInterval time.Duration // default 1s
	MaxOrders     int           // resting orders per book before RejectBookFull; default 100k
}

type order struct {
	id     uint64
	tag    uint64
	sess   *session
	symbol uint32
	side   wire.Side
	price  int64
	leaves uint64
}

type level struct {
	price  int64
	orders []*order // FIFO
	total  uint64
}

type bookSide struct {
	levels []*level // best first
	side   wire.Side
}

type book struct {
	sides  [2]bookSide
	orders int
}

// Engine is the simulated matching engine.
type Engine struct {
	cfg Config

	mu        sync.Mutex // the "matching thread"
	books     []*book    // index = symbol-1
	orders    map[uint64]*order
	sessions  map[uint32]*session
	seq       uint64
	nextOrdID uint64
	nextSess  uint32
	trades    uint64
	msgs      uint64
	msgsSec   uint64
	lat       *hist.Histogram
	touched   []touch

	lnMu   sync.Mutex
	lns    []net.Listener
	closed chan struct{}
	wg     sync.WaitGroup
}

type touch struct {
	sym  uint32
	side wire.Side
	px   int64
}

// New returns an engine; call Serve to accept sessions.
func New(cfg Config) *Engine {
	if cfg.Symbols <= 0 {
		cfg.Symbols = 3
	}
	if cfg.MaxPrice <= 1 {
		cfg.MaxPrice = 262144
	}
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = time.Second
	}
	if cfg.MaxOrders <= 0 {
		cfg.MaxOrders = 100_000
	}
	e := &Engine{
		cfg:      cfg,
		orders:   make(map[uint64]*order),
		sessions: make(map[uint32]*session),
		lat:      hist.New(),
		closed:   make(chan struct{}),
	}
	for range cfg.Symbols {
		b := &book{}
		b.sides[wire.Buy].side = wire.Buy
		b.sides[wire.Sell].side = wire.Sell
		e.books = append(e.books, b)
	}
	e.wg.Add(1)
	go e.statsLoop()
	return e
}

// Serve accepts connections on ln until Close.
func (e *Engine) Serve(ln net.Listener) error {
	e.lnMu.Lock()
	e.lns = append(e.lns, ln)
	e.lnMu.Unlock()
	for {
		nc, err := ln.Accept()
		if err != nil {
			select {
			case <-e.closed:
				return nil
			default:
				return err
			}
		}
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.handle(nc)
		}()
	}
}

// Close stops listeners, drops all sessions and waits for goroutines.
func (e *Engine) Close() {
	select {
	case <-e.closed:
		return
	default:
	}
	close(e.closed)
	e.lnMu.Lock()
	for _, ln := range e.lns {
		ln.Close()
	}
	e.lnMu.Unlock()
	e.mu.Lock()
	for _, s := range e.sessions {
		s.nc.Close()
	}
	e.mu.Unlock()
	e.wg.Wait()
}

// DropSessions closes every client connection (as if the network failed).
func (e *Engine) DropSessions() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.sessions {
		s.nc.Close()
	}
}

// RestingOrders returns the number of orders resting in all books.
func (e *Engine) RestingOrders() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.orders)
}

func (e *Engine) handle(nc net.Conn) {
	e.mu.Lock()
	e.nextSess++
	s := newSession(e.nextSess, nc)
	e.sessions[s.id] = s
	e.mu.Unlock()

	go s.flushLoop()
	err := e.readLoop(s)
	if err != nil && !errors.Is(err, net.ErrClosed) {
		slog.Debug("enginesim: session closed", "session", s.id, "err", err)
	}

	e.mu.Lock()
	delete(e.sessions, s.id)
	if s.flags&wire.FlagCancelOnDisconnect != 0 {
		e.seq++
		e.cancelAll(s)
		e.publishTouched()
	}
	e.mu.Unlock()
	s.close()
}

func (e *Engine) readLoop(s *session) error {
	rd := wire.NewReader(s.nc, 0)
	for {
		f, err := rd.Next()
		if err != nil {
			return err
		}
		start := time.Now()
		e.mu.Lock()
		err = e.process(s, f)
		e.lat.RecordDuration(time.Since(start))
		e.mu.Unlock()
		if err != nil {
			return err
		}
	}
}

func (e *Engine) process(s *session, f []byte) error {
	t := wire.TypeOf(f)
	if !t.Known() {
		return nil // skip unknown types
	}
	e.seq++
	e.msgs++
	e.msgsSec++
	switch t {
	case wire.TypeHello:
		var m wire.Hello
		_ = m.Decode(f)
		e.hello(s, m)
	case wire.TypeNewOrder:
		var m wire.NewOrder
		_ = m.Decode(f)
		e.newOrder(s, m)
	case wire.TypeCancel:
		var m wire.Cancel
		_ = m.Decode(f)
		e.cancel(s, m)
	case wire.TypeModify:
		var m wire.Modify
		_ = m.Decode(f)
		e.modify(s, m)
	default:
		return errors.New("enginesim: client sent an engine-only message")
	}
	e.publishTouched()
	return nil
}

func (e *Engine) meta() wire.Meta {
	return wire.Meta{InSeq: e.seq, TsNs: uint64(time.Now().UnixNano())}
}

func (e *Engine) hello(s *session, m wire.Hello) {
	if s.helloDone {
		return
	}
	s.helloDone = true
	s.flags = m.Flags
	ack := wire.HelloAck{Meta: e.meta(), SessionID: s.id, Flags: m.Flags,
		SymbolCount: uint32(e.cfg.Symbols), MaxPriceTicks: uint32(e.cfg.MaxPrice)}
	s.send(ack.AppendTo)
	if m.Flags&wire.FlagMarketData == 0 {
		return
	}
	for i, b := range e.books {
		for _, bs := range b.sides {
			for _, l := range bs.levels {
				bl := wire.BookLevel{Meta: e.meta(), Symbol: uint32(i + 1), Side: bs.side,
					Price: l.price, TotalQty: l.total, OrderCount: uint32(len(l.orders))}
				s.send(bl.AppendTo)
			}
		}
	}
	end := wire.SnapshotEnd{Meta: e.meta(), SymbolCount: uint32(e.cfg.Symbols)}
	s.send(end.AppendTo)
}

func (e *Engine) reject(s *session, tag uint64, sym uint32, r wire.RejectReason) {
	m := wire.Reject{Meta: e.meta(), ClientTag: tag, Symbol: sym, Reason: r}
	s.send(m.AppendTo)
}

func (e *Engine) book(sym uint32) *book {
	if sym == 0 || int(sym) > len(e.books) {
		return nil
	}
	return e.books[sym-1]
}

func (e *Engine) validPrice(p int64) bool { return p >= 1 && p < e.cfg.MaxPrice }

func (e *Engine) newOrder(s *session, m wire.NewOrder) {
	b := e.book(m.Symbol)
	switch {
	case b == nil:
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectUnknownSymbol)
		return
	case m.Side > wire.Sell || m.OrdType > wire.Market || m.TIF > wire.FOK:
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBadField)
		return
	case m.Qty < wire.MinQty || m.Qty > wire.MaxQty:
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBadQty)
		return
	case m.OrdType == wire.Limit && !e.validPrice(m.Price):
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBadPrice)
		return
	case m.OrdType == wire.Limit && m.TIF == wire.GTC && b.orders >= e.cfg.MaxOrders:
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBookFull)
		return
	}
	tif := m.TIF
	price := m.Price
	if m.OrdType == wire.Market {
		tif = wire.IOC
		if m.TIF == wire.FOK {
			tif = wire.FOK
		}
		price = 0
		if m.Side == wire.Buy {
			price = e.cfg.MaxPrice // crosses everything
		}
	}
	e.nextOrdID++
	o := &order{id: e.nextOrdID, tag: m.ClientTag, sess: s, symbol: m.Symbol,
		side: m.Side, price: price, leaves: m.Qty}
	ack := wire.Ack{Meta: e.meta(), ClientTag: m.ClientTag, OrderID: o.id, Price: m.Price,
		Qty: m.Qty, Symbol: m.Symbol, Side: m.Side, OrdType: m.OrdType, TIF: m.TIF}
	if m.OrdType == wire.Market {
		ack.Price = 0
	}
	s.send(ack.AppendTo)

	if tif == wire.FOK && e.available(b, o) < o.leaves {
		e.cancelled(o, o.leaves, wire.CancelFOK)
		return
	}
	e.match(b, o)
	if o.leaves == 0 {
		return
	}
	if tif == wire.GTC {
		e.rest(b, o)
		return
	}
	e.cancelled(o, o.leaves, wire.CancelRemainder)
}

func crosses(o *order, l *level) bool {
	if o.side == wire.Buy {
		return l.price <= o.price
	}
	return l.price >= o.price
}

func (e *Engine) available(b *book, o *order) uint64 {
	var sum uint64
	for _, l := range b.sides[o.side.Opposite()].levels {
		if !crosses(o, l) || sum >= o.leaves {
			break
		}
		sum += l.total
	}
	return sum
}

// match trades o against the opposite side while prices cross.
func (e *Engine) match(b *book, o *order) {
	opp := &b.sides[o.side.Opposite()]
	for o.leaves > 0 && len(opp.levels) > 0 && crosses(o, opp.levels[0]) {
		l := opp.levels[0]
		maker := l.orders[0]
		q := min(o.leaves, maker.leaves)
		maker.leaves -= q
		o.leaves -= q
		l.total -= q
		e.trades++

		meta := e.meta()
		mf := wire.Fill{Meta: meta, ClientTag: maker.tag, OrderID: maker.id, Price: l.price, Qty: q,
			Leaves: maker.leaves, Symbol: o.symbol, Side: maker.side, Liquidity: wire.Maker}
		maker.sess.send(mf.AppendTo)
		tf := wire.Fill{Meta: meta, ClientTag: o.tag, OrderID: o.id, Price: l.price, Qty: q,
			Leaves: o.leaves, Symbol: o.symbol, Side: o.side, Liquidity: wire.Taker}
		o.sess.send(tf.AppendTo)
		tr := wire.Trade{Meta: meta, Symbol: o.symbol, AggressorSide: o.side, Price: l.price,
			Qty: q, MakerOrderID: maker.id, TakerOrderID: o.id}
		e.broadcastMD(tr.AppendTo)

		if maker.leaves == 0 {
			l.orders = l.orders[1:]
			delete(e.orders, maker.id)
			b.orders--
		}
		e.touch(o.symbol, opp.side, l.price)
		if len(l.orders) == 0 {
			opp.levels = opp.levels[1:]
		}
	}
}

func (bs *bookSide) find(price int64) (int, bool) {
	return slices.BinarySearchFunc(bs.levels, price, func(l *level, p int64) int {
		if bs.side == wire.Buy { // bids: descending
			return cmp(p, l.price)
		}
		return cmp(l.price, p)
	})
}

func cmp(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (e *Engine) rest(b *book, o *order) {
	bs := &b.sides[o.side]
	i, ok := bs.find(o.price)
	if !ok {
		bs.levels = slices.Insert(bs.levels, i, &level{price: o.price})
	}
	l := bs.levels[i]
	l.orders = append(l.orders, o)
	l.total += o.leaves
	e.orders[o.id] = o
	b.orders++
	e.touch(o.symbol, o.side, o.price)
}

// unrest removes a resting order from its level.
func (e *Engine) unrest(o *order) {
	b := e.books[o.symbol-1]
	bs := &b.sides[o.side]
	i, ok := bs.find(o.price)
	if !ok {
		return
	}
	l := bs.levels[i]
	if j := slices.Index(l.orders, o); j >= 0 {
		l.orders = slices.Delete(l.orders, j, j+1)
		l.total -= o.leaves
	}
	if len(l.orders) == 0 {
		bs.levels = slices.Delete(bs.levels, i, i+1)
	}
	delete(e.orders, o.id)
	b.orders--
	e.touch(o.symbol, o.side, o.price)
}

func (e *Engine) cancelled(o *order, qty uint64, r wire.CancelReason) {
	m := wire.Cancelled{Meta: e.meta(), ClientTag: o.tag, OrderID: o.id, CancelledQty: qty,
		Symbol: o.symbol, Reason: r}
	o.sess.send(m.AppendTo)
}

func (e *Engine) owned(s *session, tag, id uint64, sym uint32) *order {
	if e.book(sym) == nil {
		e.reject(s, tag, sym, wire.RejectUnknownSymbol)
		return nil
	}
	o := e.orders[id]
	if o == nil || o.symbol != sym {
		e.reject(s, tag, sym, wire.RejectUnknownOrder)
		return nil
	}
	if o.sess != s {
		e.reject(s, tag, sym, wire.RejectNotOwner)
		return nil
	}
	return o
}

func (e *Engine) cancel(s *session, m wire.Cancel) {
	o := e.owned(s, m.ClientTag, m.OrderID, m.Symbol)
	if o == nil {
		return
	}
	e.unrest(o)
	e.cancelled(o, o.leaves, wire.CancelUser)
}

func (e *Engine) modify(s *session, m wire.Modify) {
	o := e.owned(s, m.ClientTag, m.OrderID, m.Symbol)
	if o == nil {
		return
	}
	switch {
	case m.NewQty < wire.MinQty || m.NewQty > wire.MaxQty:
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBadQty)
		return
	case !e.validPrice(m.NewPrice):
		e.reject(s, m.ClientTag, m.Symbol, wire.RejectBadPrice)
		return
	}
	kept := m.NewPrice == o.price && m.NewQty < o.leaves
	if kept {
		b := e.books[o.symbol-1]
		i, _ := b.sides[o.side].find(o.price)
		b.sides[o.side].levels[i].total -= o.leaves - m.NewQty
		o.leaves = m.NewQty
		e.touch(o.symbol, o.side, o.price)
	} else {
		b := e.books[o.symbol-1]
		e.unrest(o)
		o.price, o.leaves = m.NewPrice, m.NewQty
		e.match(b, o)
		if o.leaves > 0 {
			e.rest(b, o)
		}
	}
	ack := wire.Modified{Meta: e.meta(), ClientTag: m.ClientTag, OrderID: o.id, Price: o.price,
		Qty: o.leaves, Symbol: o.symbol, PriorityKept: kept}
	s.send(ack.AppendTo)
}

func (e *Engine) cancelAll(s *session) {
	for _, o := range e.orders {
		if o.sess == s {
			e.unrest(o)
		}
	}
}

func (e *Engine) touch(sym uint32, side wire.Side, px int64) {
	t := touch{sym, side, px}
	if !slices.Contains(e.touched, t) {
		e.touched = append(e.touched, t)
	}
}

// publishTouched emits one absolute BookLevel per level changed by the input.
func (e *Engine) publishTouched() {
	for _, t := range e.touched {
		bs := &e.books[t.sym-1].sides[t.side]
		bl := wire.BookLevel{Meta: e.meta(), Symbol: t.sym, Side: t.side, Price: t.px}
		if i, ok := bs.find(t.px); ok {
			bl.TotalQty = bs.levels[i].total
			bl.OrderCount = uint32(len(bs.levels[i].orders))
		}
		e.broadcastMD(bl.AppendTo)
	}
	e.touched = e.touched[:0]
}

func (e *Engine) broadcastMD(enc func([]byte) []byte) {
	for _, s := range e.sessions {
		if s.flags&wire.FlagMarketData != 0 {
			s.send(enc)
		}
	}
}

func (e *Engine) statsLoop() {
	defer e.wg.Done()
	t := time.NewTicker(e.cfg.StatsInterval)
	defer t.Stop()
	for {
		select {
		case <-e.closed:
			return
		case <-t.C:
		}
		e.mu.Lock()
		st := wire.Stats{Meta: e.meta(), MsgsTotal: e.msgs, TradesTotal: e.trades,
			RestingOrders: uint64(len(e.orders)), MsgsLastSec: e.msgsSec,
			P50Ns: u32(e.lat.Quantile(0.5)), P99Ns: u32(e.lat.Quantile(0.99)),
			P999Ns: u32(e.lat.Quantile(0.999)), MaxNs: u32(e.lat.Max()),
			Sessions: uint32(len(e.sessions))}
		e.msgsSec = 0
		e.lat.Reset()
		for _, s := range e.sessions {
			if s.flags&wire.FlagStats != 0 {
				s.send(st.AppendTo)
			}
		}
		e.mu.Unlock()
	}
}

func u32(v uint64) uint32 { return uint32(min(v, 1<<32-1)) }
