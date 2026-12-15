package gateway

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// visitor is one browser tab: it exists exactly as long as its WebSocket.
type visitor struct {
	id     string // secret token; authorises REST calls
	client *wsClient
	closed bool
	orders map[uint64]*vorder // by client_tag: pending or resting
	fills  []fillJSON
}

// vorder is a visitor order routed through the gateway's engine session.
// Its client_tag (ref) is how engine events find their way back.
type vorder struct {
	ref    uint64
	id     uint64 // engine order id, 0 until acked
	v      *visitor
	sym    uint32
	side   wire.Side
	typ    wire.OrdType
	price  int64
	qty    uint64
	leaves uint64
	status string
	ts     int64
	sent   time.Time
}

func (o *vorder) json() orderJSON {
	typ := "limit"
	if o.typ == wire.Market {
		typ = "market"
	}
	return orderJSON{Ref: idStr(o.ref), ID: idStr(o.id), Sym: o.sym, Side: sideStr(o.side), Type: typ,
		Price: o.price, Qty: o.qty, Leaves: o.leaves, Status: o.status, TS: o.ts}
}

// apiError is an error with an HTTP status and a message safe to show.
type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return e.msg }

func errf(code int, format string, args ...any) error {
	return &apiError{code: code, msg: fmt.Sprintf(format, args...)}
}

// orderRequest is the body of POST /api/order.
type orderRequest struct {
	Sym   uint32 `json:"sym"`
	Side  string `json:"side"`
	Type  string `json:"type"`
	Price int64  `json:"price"`
	Qty   uint64 `json:"qty"`
}

// cancelRequest is the body of POST /api/cancel.
type cancelRequest struct {
	ID string `json:"id"`
}

// PlaceOrder validates and routes a visitor order; it returns the ref.
func (g *Gateway) PlaceOrder(visitorID string, req orderRequest) (string, error) {
	var side wire.Side
	switch req.Side {
	case "B":
		side = wire.Buy
	case "S":
		side = wire.Sell
	default:
		return "", errf(http.StatusBadRequest, `side must be "B" or "S"`)
	}
	var typ wire.OrdType
	tif := wire.GTC
	switch req.Type {
	case "limit":
		typ = wire.Limit
	case "market":
		typ, tif, req.Price = wire.Market, wire.IOC, 0
	default:
		return "", errf(http.StatusBadRequest, `type must be "limit" or "market"`)
	}
	if req.Qty < 1 || req.Qty > g.cfg.MaxQty {
		return "", errf(http.StatusBadRequest, "qty must be between 1 and %d", g.cfg.MaxQty)
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	v := g.visitors[visitorID]
	if v == nil || v.closed {
		return "", errf(http.StatusForbidden, "no live session for this visitor; reload the page")
	}
	s := g.sym(req.Sym)
	if s == nil {
		return "", errf(http.StatusBadRequest, "unknown symbol")
	}
	if !g.connected || !g.ready {
		return "", errf(http.StatusServiceUnavailable, "engine unavailable, try again shortly")
	}
	if typ == wire.Limit {
		ref := s.refPrice()
		band := int64(float64(ref) * g.cfg.PriceBand)
		if req.Price < 1 || req.Price >= g.maxPrice {
			return "", errf(http.StatusBadRequest, "price out of range")
		}
		if req.Price < ref-band || req.Price > ref+band {
			return "", errf(http.StatusBadRequest, "price must be within %.0f%% of the market", g.cfg.PriceBand*100)
		}
	}
	if len(v.orders) >= g.cfg.MaxOpenOrders {
		return "", errf(http.StatusConflict, "at most %d open orders", g.cfg.MaxOpenOrders)
	}

	g.nextTag++
	o := &vorder{ref: g.nextTag, v: v, sym: req.Sym, side: side, typ: typ, price: req.Price,
		qty: req.Qty, leaves: req.Qty, status: "pending", ts: nowMs(), sent: time.Now()}
	err := g.sess.NewOrder(wire.NewOrder{ClientTag: o.ref, Price: o.price, Qty: o.qty,
		Symbol: o.sym, Side: side, OrdType: typ, TIF: tif})
	if err != nil {
		return "", errf(http.StatusServiceUnavailable, "engine unavailable, try again shortly")
	}
	g.orders[o.ref] = o
	v.orders[o.ref] = o
	g.pushOrderLocked(o, "new", nil, "")
	return idStr(o.ref), nil
}

// CancelOrder cancels one of the visitor's resting orders by engine id.
func (g *Gateway) CancelOrder(visitorID string, req cancelRequest) error {
	id, err := strconv.ParseUint(req.ID, 10, 64)
	if err != nil || id == 0 {
		return errf(http.StatusBadRequest, "bad order id")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	v := g.visitors[visitorID]
	if v == nil || v.closed {
		return errf(http.StatusForbidden, "no live session for this visitor; reload the page")
	}
	for _, o := range v.orders {
		if o.id == id {
			if !g.cancelLocked(o) {
				return errf(http.StatusServiceUnavailable, "engine unavailable, try again shortly")
			}
			return nil
		}
	}
	return errf(http.StatusNotFound, "no such open order")
}

// cancelLocked asks the engine to cancel a resting order. The Cancel's own
// tag is not registered: Cancelled carries the order's tag, and a Reject
// (already filled) needs no handling.
func (g *Gateway) cancelLocked(o *vorder) bool {
	if o.id == 0 {
		return false
	}
	g.nextTag++
	return g.sess.Cancel(wire.Cancel{ClientTag: g.nextTag, OrderID: o.id, Symbol: o.sym}) == nil
}

// finishLocked moves an order to a terminal state, tells the visitor and
// forgets it.
func (g *Gateway) finishLocked(o *vorder, status, reason string) {
	o.status = status
	ev := "cancelled"
	if status == "rejected" {
		ev = "reject"
	}
	g.pushOrderLocked(o, ev, nil, reason)
	g.removeLocked(o)
}

func (g *Gateway) removeLocked(o *vorder) {
	delete(g.orders, o.ref)
	delete(o.v.orders, o.ref)
}

func (g *Gateway) pushOrderLocked(o *vorder, ev string, fill *fillJSON, reason string) {
	if o.v.closed || o.v.client == nil {
		return
	}
	g.sendLocked(o.v.client, mustJSON(orderEventJSON{T: "order", Ev: ev, Order: o.json(), Fill: fill, Reason: reason}))
}

// closeVisitorLocked runs when the visitor's WebSocket goes away: resting
// orders are cancelled now, pending ones as soon as they are acked.
func (g *Gateway) closeVisitorLocked(v *visitor) {
	if v.closed {
		return
	}
	v.closed = true
	delete(g.visitors, v.id)
	for _, o := range v.orders {
		g.cancelLocked(o)
	}
}

var errNoVisitor = errors.New("missing X-Flint-Visitor header")
