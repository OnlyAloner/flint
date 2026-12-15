package wire

// Message is implemented by every v1 message. The concrete types are plain
// value structs; use their methods directly on the hot path (calls through
// this interface box the value).
type Message interface {
	Type() MsgType
	// AppendTo appends the encoded frame to dst and returns the result.
	AppendTo(dst []byte) []byte
	// Decode fills the message from a complete frame.
	Decode(frame []byte) error
}

// Meta is the common prefix of every engine → client message.
type Meta struct {
	InSeq uint64 // sequence number of the input that produced this event
	TsNs  uint64 // engine wall clock, ns since the Unix epoch
}

func (m *Meta) put(f []byte) {
	le.PutUint64(f[8:], m.InSeq)
	le.PutUint64(f[16:], m.TsNs)
}

func (m *Meta) get(f []byte) {
	m.InSeq = le.Uint64(f[8:])
	m.TsNs = le.Uint64(f[16:])
}

// ---------------------------------------------------------------- client → engine

// Hello (0x01) opens a session with optional subscriptions.
type Hello struct {
	Flags uint32
}

func (Hello) Type() MsgType { return TypeHello }

func (m *Hello) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeHello, SizeHello)
	le.PutUint32(f[8:], m.Flags)
	return dst
}

func (m *Hello) Decode(f []byte) error {
	if err := check(f, TypeHello, SizeHello); err != nil {
		return err
	}
	m.Flags = le.Uint32(f[8:])
	return nil
}

// NewOrder (0x10) submits an order.
type NewOrder struct {
	ClientTag uint64
	Price     int64
	Qty       uint64
	Symbol    uint32
	Side      Side
	OrdType   OrdType
	TIF       TIF
}

func (NewOrder) Type() MsgType { return TypeNewOrder }

func (m *NewOrder) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeNewOrder, SizeNewOrder)
	le.PutUint64(f[8:], m.ClientTag)
	le.PutUint64(f[16:], uint64(m.Price))
	le.PutUint64(f[24:], m.Qty)
	le.PutUint32(f[32:], m.Symbol)
	f[36] = byte(m.Side)
	f[37] = byte(m.OrdType)
	f[38] = byte(m.TIF)
	return dst
}

func (m *NewOrder) Decode(f []byte) error {
	if err := check(f, TypeNewOrder, SizeNewOrder); err != nil {
		return err
	}
	m.ClientTag = le.Uint64(f[8:])
	m.Price = int64(le.Uint64(f[16:]))
	m.Qty = le.Uint64(f[24:])
	m.Symbol = le.Uint32(f[32:])
	m.Side = Side(f[36])
	m.OrdType = OrdType(f[37])
	m.TIF = TIF(f[38])
	return nil
}

// Cancel (0x11) cancels a resting order.
type Cancel struct {
	ClientTag uint64
	OrderID   uint64
	Symbol    uint32
}

func (Cancel) Type() MsgType { return TypeCancel }

func (m *Cancel) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeCancel, SizeCancel)
	le.PutUint64(f[8:], m.ClientTag)
	le.PutUint64(f[16:], m.OrderID)
	le.PutUint32(f[24:], m.Symbol)
	return dst
}

func (m *Cancel) Decode(f []byte) error {
	if err := check(f, TypeCancel, SizeCancel); err != nil {
		return err
	}
	m.ClientTag = le.Uint64(f[8:])
	m.OrderID = le.Uint64(f[16:])
	m.Symbol = le.Uint32(f[24:])
	return nil
}

// Modify (0x12) changes the price and/or remaining quantity of a resting order.
type Modify struct {
	ClientTag uint64
	OrderID   uint64
	NewPrice  int64
	NewQty    uint64 // new remaining quantity, ≥ 1
	Symbol    uint32
}

func (Modify) Type() MsgType { return TypeModify }

func (m *Modify) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeModify, SizeModify)
	le.PutUint64(f[8:], m.ClientTag)
	le.PutUint64(f[16:], m.OrderID)
	le.PutUint64(f[24:], uint64(m.NewPrice))
	le.PutUint64(f[32:], m.NewQty)
	le.PutUint32(f[40:], m.Symbol)
	return dst
}

func (m *Modify) Decode(f []byte) error {
	if err := check(f, TypeModify, SizeModify); err != nil {
		return err
	}
	m.ClientTag = le.Uint64(f[8:])
	m.OrderID = le.Uint64(f[16:])
	m.NewPrice = int64(le.Uint64(f[24:]))
	m.NewQty = le.Uint64(f[32:])
	m.Symbol = le.Uint32(f[40:])
	return nil
}

// ---------------------------------------------------------------- engine → client

// HelloAck (0x40) answers Hello.
type HelloAck struct {
	Meta
	SessionID     uint32
	Flags         uint32
	SymbolCount   uint32
	MaxPriceTicks uint32
}

func (HelloAck) Type() MsgType { return TypeHelloAck }

func (m *HelloAck) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeHelloAck, SizeHelloAck)
	m.put(f)
	le.PutUint32(f[24:], m.SessionID)
	le.PutUint32(f[28:], m.Flags)
	le.PutUint32(f[32:], m.SymbolCount)
	le.PutUint32(f[36:], m.MaxPriceTicks)
	return dst
}

func (m *HelloAck) Decode(f []byte) error {
	if err := check(f, TypeHelloAck, SizeHelloAck); err != nil {
		return err
	}
	m.get(f)
	m.SessionID = le.Uint32(f[24:])
	m.Flags = le.Uint32(f[28:])
	m.SymbolCount = le.Uint32(f[32:])
	m.MaxPriceTicks = le.Uint32(f[36:])
	return nil
}

// Ack (0x20): order accepted; always precedes its fills.
type Ack struct {
	Meta
	ClientTag uint64
	OrderID   uint64
	Price     int64
	Qty       uint64
	Symbol    uint32
	Side      Side
	OrdType   OrdType
	TIF       TIF
}

func (Ack) Type() MsgType { return TypeAck }

func (m *Ack) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeAck, SizeAck)
	m.put(f)
	le.PutUint64(f[24:], m.ClientTag)
	le.PutUint64(f[32:], m.OrderID)
	le.PutUint64(f[40:], uint64(m.Price))
	le.PutUint64(f[48:], m.Qty)
	le.PutUint32(f[56:], m.Symbol)
	f[60] = byte(m.Side)
	f[61] = byte(m.OrdType)
	f[62] = byte(m.TIF)
	return dst
}

func (m *Ack) Decode(f []byte) error {
	if err := check(f, TypeAck, SizeAck); err != nil {
		return err
	}
	m.get(f)
	m.ClientTag = le.Uint64(f[24:])
	m.OrderID = le.Uint64(f[32:])
	m.Price = int64(le.Uint64(f[40:]))
	m.Qty = le.Uint64(f[48:])
	m.Symbol = le.Uint32(f[56:])
	m.Side = Side(f[60])
	m.OrdType = OrdType(f[61])
	m.TIF = TIF(f[62])
	return nil
}

// Reject (0x21): request refused. ClientTag is the tag of the request.
type Reject struct {
	Meta
	ClientTag uint64
	Symbol    uint32
	Reason    RejectReason
}

func (Reject) Type() MsgType { return TypeReject }

func (m *Reject) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeReject, SizeReject)
	m.put(f)
	le.PutUint64(f[24:], m.ClientTag)
	le.PutUint32(f[32:], m.Symbol)
	le.PutUint32(f[36:], uint32(m.Reason))
	return dst
}

func (m *Reject) Decode(f []byte) error {
	if err := check(f, TypeReject, SizeReject); err != nil {
		return err
	}
	m.get(f)
	m.ClientTag = le.Uint64(f[24:])
	m.Symbol = le.Uint32(f[32:])
	m.Reason = RejectReason(le.Uint32(f[36:]))
	return nil
}

// Fill (0x22) is private to the owner of the filled order.
type Fill struct {
	Meta
	ClientTag uint64 // tag of the order being filled
	OrderID   uint64
	Price     int64
	Qty       uint64
	Leaves    uint64 // remaining qty after this fill
	Symbol    uint32
	Side      Side
	Liquidity Liquidity
}

func (Fill) Type() MsgType { return TypeFill }

func (m *Fill) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeFill, SizeFill)
	m.put(f)
	le.PutUint64(f[24:], m.ClientTag)
	le.PutUint64(f[32:], m.OrderID)
	le.PutUint64(f[40:], uint64(m.Price))
	le.PutUint64(f[48:], m.Qty)
	le.PutUint64(f[56:], m.Leaves)
	le.PutUint32(f[64:], m.Symbol)
	f[68] = byte(m.Side)
	f[69] = byte(m.Liquidity)
	return dst
}

func (m *Fill) Decode(f []byte) error {
	if err := check(f, TypeFill, SizeFill); err != nil {
		return err
	}
	m.get(f)
	m.ClientTag = le.Uint64(f[24:])
	m.OrderID = le.Uint64(f[32:])
	m.Price = int64(le.Uint64(f[40:]))
	m.Qty = le.Uint64(f[48:])
	m.Leaves = le.Uint64(f[56:])
	m.Symbol = le.Uint32(f[64:])
	m.Side = Side(f[68])
	m.Liquidity = Liquidity(f[69])
	return nil
}

// Cancelled (0x23): an order left the book without trading. ClientTag is the
// tag of the order, not of the Cancel request.
type Cancelled struct {
	Meta
	ClientTag    uint64
	OrderID      uint64
	CancelledQty uint64
	Symbol       uint32
	Reason       CancelReason
}

func (Cancelled) Type() MsgType { return TypeCancelled }

func (m *Cancelled) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeCancelled, SizeCancelled)
	m.put(f)
	le.PutUint64(f[24:], m.ClientTag)
	le.PutUint64(f[32:], m.OrderID)
	le.PutUint64(f[40:], m.CancelledQty)
	le.PutUint32(f[48:], m.Symbol)
	le.PutUint32(f[52:], uint32(m.Reason))
	return dst
}

func (m *Cancelled) Decode(f []byte) error {
	if err := check(f, TypeCancelled, SizeCancelled); err != nil {
		return err
	}
	m.get(f)
	m.ClientTag = le.Uint64(f[24:])
	m.OrderID = le.Uint64(f[32:])
	m.CancelledQty = le.Uint64(f[40:])
	m.Symbol = le.Uint32(f[48:])
	m.Reason = CancelReason(le.Uint32(f[52:]))
	return nil
}

// Modified (0x24) confirms a Modify. ClientTag is the tag of the Modify.
type Modified struct {
	Meta
	ClientTag    uint64
	OrderID      uint64
	Price        int64
	Qty          uint64 // remaining after any immediate fills
	Symbol       uint32
	PriorityKept bool
}

func (Modified) Type() MsgType { return TypeModified }

func (m *Modified) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeModified, SizeModified)
	m.put(f)
	le.PutUint64(f[24:], m.ClientTag)
	le.PutUint64(f[32:], m.OrderID)
	le.PutUint64(f[40:], uint64(m.Price))
	le.PutUint64(f[48:], m.Qty)
	le.PutUint32(f[56:], m.Symbol)
	if m.PriorityKept {
		f[60] = 1
	}
	return dst
}

func (m *Modified) Decode(f []byte) error {
	if err := check(f, TypeModified, SizeModified); err != nil {
		return err
	}
	m.get(f)
	m.ClientTag = le.Uint64(f[24:])
	m.OrderID = le.Uint64(f[32:])
	m.Price = int64(le.Uint64(f[40:]))
	m.Qty = le.Uint64(f[48:])
	m.Symbol = le.Uint32(f[56:])
	m.PriorityKept = f[60] != 0
	return nil
}

// Trade (0x30) is public market data.
type Trade struct {
	Meta
	Symbol        uint32
	AggressorSide Side
	Price         int64
	Qty           uint64
	MakerOrderID  uint64
	TakerOrderID  uint64
}

func (Trade) Type() MsgType { return TypeTrade }

func (m *Trade) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeTrade, SizeTrade)
	m.put(f)
	le.PutUint32(f[24:], m.Symbol)
	f[28] = byte(m.AggressorSide)
	le.PutUint64(f[32:], uint64(m.Price))
	le.PutUint64(f[40:], m.Qty)
	le.PutUint64(f[48:], m.MakerOrderID)
	le.PutUint64(f[56:], m.TakerOrderID)
	return dst
}

func (m *Trade) Decode(f []byte) error {
	if err := check(f, TypeTrade, SizeTrade); err != nil {
		return err
	}
	m.get(f)
	m.Symbol = le.Uint32(f[24:])
	m.AggressorSide = Side(f[28])
	m.Price = int64(le.Uint64(f[32:]))
	m.Qty = le.Uint64(f[40:])
	m.MakerOrderID = le.Uint64(f[48:])
	m.TakerOrderID = le.Uint64(f[56:])
	return nil
}

// BookLevel (0x31) carries the absolute state of one price level.
type BookLevel struct {
	Meta
	Symbol     uint32
	Side       Side
	Price      int64
	TotalQty   uint64 // 0 = level removed
	OrderCount uint32
}

func (BookLevel) Type() MsgType { return TypeBookLevel }

func (m *BookLevel) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeBookLevel, SizeBookLevel)
	m.put(f)
	le.PutUint32(f[24:], m.Symbol)
	f[28] = byte(m.Side)
	le.PutUint64(f[32:], uint64(m.Price))
	le.PutUint64(f[40:], m.TotalQty)
	le.PutUint32(f[48:], m.OrderCount)
	return dst
}

func (m *BookLevel) Decode(f []byte) error {
	if err := check(f, TypeBookLevel, SizeBookLevel); err != nil {
		return err
	}
	m.get(f)
	m.Symbol = le.Uint32(f[24:])
	m.Side = Side(f[28])
	m.Price = int64(le.Uint64(f[32:]))
	m.TotalQty = le.Uint64(f[40:])
	m.OrderCount = le.Uint32(f[48:])
	return nil
}

// SnapshotEnd (0x34) closes the initial book snapshot.
type SnapshotEnd struct {
	Meta
	SymbolCount uint32
}

func (SnapshotEnd) Type() MsgType { return TypeSnapshotEnd }

func (m *SnapshotEnd) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeSnapshotEnd, SizeSnapshotEnd)
	m.put(f)
	le.PutUint32(f[24:], m.SymbolCount)
	return dst
}

func (m *SnapshotEnd) Decode(f []byte) error {
	if err := check(f, TypeSnapshotEnd, SizeSnapshotEnd); err != nil {
		return err
	}
	m.get(f)
	m.SymbolCount = le.Uint32(f[24:])
	return nil
}

// Stats (0x32) is sent once per second to sessions with FlagStats.
type Stats struct {
	Meta
	MsgsTotal     uint64
	TradesTotal   uint64
	RestingOrders uint64
	MsgsLastSec   uint64
	P50Ns         uint32 // matching-thread time per input, last second
	P99Ns         uint32
	P999Ns        uint32
	MaxNs         uint32
	Sessions      uint32
}

func (Stats) Type() MsgType { return TypeStats }

func (m *Stats) AppendTo(dst []byte) []byte {
	dst, f := put(dst, TypeStats, SizeStats)
	m.put(f)
	le.PutUint64(f[24:], m.MsgsTotal)
	le.PutUint64(f[32:], m.TradesTotal)
	le.PutUint64(f[40:], m.RestingOrders)
	le.PutUint64(f[48:], m.MsgsLastSec)
	le.PutUint32(f[56:], m.P50Ns)
	le.PutUint32(f[60:], m.P99Ns)
	le.PutUint32(f[64:], m.P999Ns)
	le.PutUint32(f[68:], m.MaxNs)
	le.PutUint32(f[72:], m.Sessions)
	return dst
}

func (m *Stats) Decode(f []byte) error {
	if err := check(f, TypeStats, SizeStats); err != nil {
		return err
	}
	m.get(f)
	m.MsgsTotal = le.Uint64(f[24:])
	m.TradesTotal = le.Uint64(f[32:])
	m.RestingOrders = le.Uint64(f[40:])
	m.MsgsLastSec = le.Uint64(f[48:])
	m.P50Ns = le.Uint32(f[56:])
	m.P99Ns = le.Uint32(f[60:])
	m.P999Ns = le.Uint32(f[64:])
	m.MaxNs = le.Uint32(f[68:])
	m.Sessions = le.Uint32(f[72:])
	return nil
}

// New returns a zero message of type t, or nil if t is unknown.
func New(t MsgType) Message {
	switch t {
	case TypeHello:
		return &Hello{}
	case TypeNewOrder:
		return &NewOrder{}
	case TypeCancel:
		return &Cancel{}
	case TypeModify:
		return &Modify{}
	case TypeHelloAck:
		return &HelloAck{}
	case TypeAck:
		return &Ack{}
	case TypeReject:
		return &Reject{}
	case TypeFill:
		return &Fill{}
	case TypeCancelled:
		return &Cancelled{}
	case TypeModified:
		return &Modified{}
	case TypeTrade:
		return &Trade{}
	case TypeBookLevel:
		return &BookLevel{}
	case TypeSnapshotEnd:
		return &SnapshotEnd{}
	case TypeStats:
		return &Stats{}
	}
	return nil
}

// Decode validates a frame and decodes it into a freshly allocated message.
// It is a convenience for tools and tests; hot paths should switch on
// TypeOf(frame) and decode into a stack value instead.
func Decode(frame []byte) (Message, error) {
	h, err := ParseHeader(frame)
	if err != nil {
		return nil, err
	}
	if len(frame) < int(h.Length) {
		return nil, ErrShortFrame
	}
	m := New(h.Type)
	if m == nil {
		return nil, ErrWrongType
	}
	if err := m.Decode(frame[:h.Length]); err != nil {
		return nil, err
	}
	return m, nil
}
