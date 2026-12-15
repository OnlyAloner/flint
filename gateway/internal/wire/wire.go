// Package wire implements the Flint v1 binary protocol (docs/PROTOCOL.md).
//
// Every message is a fixed-size, little-endian frame with naturally aligned
// fields. Encoders are append-style (AppendTo(dst) []byte) and decoders read
// from a []byte frame in place, so a session that reuses its buffers performs
// no allocations per message.
package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Frame limits and protocol version.
const (
	HeaderSize   = 8   // every frame starts with the 8-byte header
	MetaSize     = 24  // engine → client frames: header + in_seq + ts_ns
	MaxFrameSize = 512 // frames longer than this are a protocol error
	Version      = 1
)

// MsgType is the msg_type byte at offset 2 of the header.
type MsgType uint8

// Message types.
const (
	TypeHello       MsgType = 0x01
	TypeNewOrder    MsgType = 0x10
	TypeCancel      MsgType = 0x11
	TypeModify      MsgType = 0x12
	TypeAck         MsgType = 0x20
	TypeReject      MsgType = 0x21
	TypeFill        MsgType = 0x22
	TypeCancelled   MsgType = 0x23
	TypeModified    MsgType = 0x24
	TypeTrade       MsgType = 0x30
	TypeBookLevel   MsgType = 0x31
	TypeStats       MsgType = 0x32
	TypeSnapshotEnd MsgType = 0x34
	TypeHelloAck    MsgType = 0x40
)

// Frame sizes, header included.
const (
	SizeHello       = 16
	SizeNewOrder    = 40
	SizeCancel      = 32
	SizeModify      = 48
	SizeAck         = 64
	SizeReject      = 40
	SizeFill        = 72
	SizeCancelled   = 56
	SizeModified    = 64
	SizeTrade       = 64
	SizeBookLevel   = 56
	SizeStats       = 80
	SizeSnapshotEnd = 32
	SizeHelloAck    = 40
)

// Size returns the frame size of a known message type, or 0 if unknown.
func (t MsgType) Size() int {
	switch t {
	case TypeHello:
		return SizeHello
	case TypeNewOrder:
		return SizeNewOrder
	case TypeCancel:
		return SizeCancel
	case TypeModify:
		return SizeModify
	case TypeAck:
		return SizeAck
	case TypeReject:
		return SizeReject
	case TypeFill:
		return SizeFill
	case TypeCancelled:
		return SizeCancelled
	case TypeModified:
		return SizeModified
	case TypeTrade:
		return SizeTrade
	case TypeBookLevel:
		return SizeBookLevel
	case TypeStats:
		return SizeStats
	case TypeSnapshotEnd:
		return SizeSnapshotEnd
	case TypeHelloAck:
		return SizeHelloAck
	}
	return 0
}

// Known reports whether t is a v1 message type.
func (t MsgType) Known() bool { return t.Size() != 0 }

func (t MsgType) String() string {
	switch t {
	case TypeHello:
		return "Hello"
	case TypeNewOrder:
		return "NewOrder"
	case TypeCancel:
		return "Cancel"
	case TypeModify:
		return "Modify"
	case TypeAck:
		return "Ack"
	case TypeReject:
		return "Reject"
	case TypeFill:
		return "Fill"
	case TypeCancelled:
		return "Cancelled"
	case TypeModified:
		return "Modified"
	case TypeTrade:
		return "Trade"
	case TypeBookLevel:
		return "BookLevel"
	case TypeStats:
		return "Stats"
	case TypeSnapshotEnd:
		return "SnapshotEnd"
	case TypeHelloAck:
		return "HelloAck"
	}
	return fmt.Sprintf("MsgType(0x%02x)", uint8(t))
}

// Hello flags.
const (
	FlagMarketData         uint32 = 1 << 0
	FlagStats              uint32 = 1 << 1
	FlagCancelOnDisconnect uint32 = 1 << 2
)

// Side of an order or of a trade aggressor.
type Side uint8

const (
	Buy  Side = 0
	Sell Side = 1
)

func (s Side) String() string {
	switch s {
	case Buy:
		return "BUY"
	case Sell:
		return "SELL"
	}
	return fmt.Sprintf("Side(%d)", uint8(s))
}

// Opposite returns the other side.
func (s Side) Opposite() Side { return s ^ 1 }

// OrdType is the order type.
type OrdType uint8

const (
	Limit  OrdType = 0
	Market OrdType = 1 // price ignored, always IOC
)

func (o OrdType) String() string {
	switch o {
	case Limit:
		return "LIMIT"
	case Market:
		return "MARKET"
	}
	return fmt.Sprintf("OrdType(%d)", uint8(o))
}

// TIF is the time-in-force.
type TIF uint8

const (
	GTC TIF = 0 // rest the remainder
	IOC TIF = 1 // cancel the remainder
	FOK TIF = 2 // fill completely or not at all
)

func (t TIF) String() string {
	switch t {
	case GTC:
		return "GTC"
	case IOC:
		return "IOC"
	case FOK:
		return "FOK"
	}
	return fmt.Sprintf("TIF(%d)", uint8(t))
}

// RejectReason is carried by Reject.
type RejectReason uint32

const (
	RejectUnknownSymbol RejectReason = 1
	RejectBadPrice      RejectReason = 2
	RejectBadQty        RejectReason = 3
	RejectUnknownOrder  RejectReason = 4
	RejectNotOwner      RejectReason = 5
	RejectBadField      RejectReason = 6
	RejectBookFull      RejectReason = 7
)

func (r RejectReason) String() string {
	switch r {
	case RejectUnknownSymbol:
		return "unknown symbol"
	case RejectBadPrice:
		return "bad price"
	case RejectBadQty:
		return "bad qty"
	case RejectUnknownOrder:
		return "unknown order"
	case RejectNotOwner:
		return "not owner"
	case RejectBadField:
		return "bad field value"
	case RejectBookFull:
		return "book full"
	}
	return fmt.Sprintf("reason %d", uint32(r))
}

// CancelReason is carried by Cancelled.
type CancelReason uint32

const (
	CancelUser       CancelReason = 0
	CancelRemainder  CancelReason = 1 // IOC / market remainder
	CancelFOK        CancelReason = 2 // FOK not fillable
	CancelDisconnect CancelReason = 3
)

func (r CancelReason) String() string {
	switch r {
	case CancelUser:
		return "user"
	case CancelRemainder:
		return "ioc remainder"
	case CancelFOK:
		return "fok not fillable"
	case CancelDisconnect:
		return "disconnect"
	}
	return fmt.Sprintf("reason %d", uint32(r))
}

// Liquidity says whether a fill added (maker) or removed (taker) liquidity.
type Liquidity uint8

const (
	Maker Liquidity = 0
	Taker Liquidity = 1
)

func (l Liquidity) String() string {
	if l == Maker {
		return "maker"
	}
	return "taker"
}

// Limits from the protocol.
const (
	MinQty = 1
	MaxQty = 1_000_000_000
)

// Errors returned by the decoders and the frame reader.
var (
	ErrShortFrame = errors.New("wire: short frame")
	ErrBadLength  = errors.New("wire: bad frame length")
	ErrBadVersion = errors.New("wire: bad protocol version")
	ErrBadSize    = errors.New("wire: wrong size for message type")
	ErrWrongType  = errors.New("wire: unexpected message type")
)

// Header is the 8-byte frame header.
type Header struct {
	Length  uint16
	Type    MsgType
	Version uint8
}

var le = binary.LittleEndian

// ParseHeader decodes and validates a frame header: version, length bounds
// and, for known types, the exact size.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, ErrShortFrame
	}
	h := Header{Length: le.Uint16(b[0:]), Type: MsgType(b[2]), Version: b[3]}
	if h.Length < HeaderSize || h.Length > MaxFrameSize {
		return h, ErrBadLength
	}
	if h.Version != Version {
		return h, ErrBadVersion
	}
	if sz := h.Type.Size(); sz != 0 && int(h.Length) != sz {
		return h, ErrBadSize
	}
	return h, nil
}

// TypeOf returns the message type of a frame without validating it.
func TypeOf(frame []byte) MsgType {
	if len(frame) < HeaderSize {
		return 0
	}
	return MsgType(frame[2])
}

// put grows dst by one zeroed frame of type t and returns the extended slice
// and the new frame (a view into it) with the header already written.
func put(dst []byte, t MsgType, size int) ([]byte, []byte) {
	n := len(dst)
	if cap(dst)-n < size {
		grown := make([]byte, n, 2*cap(dst)+size)
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:n+size]
	f := dst[n:]
	clear(f)
	le.PutUint16(f[0:], uint16(size))
	f[2] = byte(t)
	f[3] = Version
	return dst, f
}

// check validates that frame is a well-formed frame of type t.
func check(frame []byte, t MsgType, size int) error {
	if len(frame) < size {
		return ErrShortFrame
	}
	if MsgType(frame[2]) != t {
		return ErrWrongType
	}
	if int(le.Uint16(frame[0:])) != size {
		return ErrBadSize
	}
	if frame[3] != Version {
		return ErrBadVersion
	}
	return nil
}
