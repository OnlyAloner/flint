package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/iotest"
)

// field is one row of a PROTOCOL.md table: a value at a byte offset.
type field struct {
	off  int
	size int // 1, 2, 4 or 8
	val  uint64
}

// golden builds the expected frame from the spec tables, independently of
// the encoders: header first, then every listed field, everything else zero.
func golden(t MsgType, size int, fields ...field) []byte {
	b := make([]byte, size)
	binary.LittleEndian.PutUint16(b[0:], uint16(size))
	b[2] = byte(t)
	b[3] = 1
	for _, f := range fields {
		switch f.size {
		case 1:
			b[f.off] = byte(f.val)
		case 2:
			binary.LittleEndian.PutUint16(b[f.off:], uint16(f.val))
		case 4:
			binary.LittleEndian.PutUint32(b[f.off:], uint32(f.val))
		case 8:
			binary.LittleEndian.PutUint64(b[f.off:], f.val)
		default:
			panic("bad field size")
		}
	}
	return b
}

func meta(seq, ts uint64) []field { return []field{{8, 8, seq}, {16, 8, ts}} }

func neg(v int64) uint64 { return uint64(v) }

var m0 = Meta{InSeq: 0x0102030405060708, TsNs: 1_765_800_000_123_456_789}

// goldenCases covers every message in PROTOCOL.md with distinctive values so
// that a field written at the wrong offset or width shows up as a diff.
var goldenCases = []struct {
	name string
	msg  Message
	want []byte
}{
	{"Hello", &Hello{Flags: FlagMarketData | FlagStats | FlagCancelOnDisconnect},
		golden(TypeHello, 16, field{8, 4, 7})},
	{"NewOrder", &NewOrder{ClientTag: 0xdeadbeefcafef00d, Price: 12345, Qty: 1_000_000_000, Symbol: 3, Side: Sell, OrdType: Market, TIF: FOK},
		golden(TypeNewOrder, 40, field{8, 8, 0xdeadbeefcafef00d}, field{16, 8, 12345}, field{24, 8, 1_000_000_000},
			field{32, 4, 3}, field{36, 1, 1}, field{37, 1, 1}, field{38, 1, 2})},
	{"NewOrder/negative price", &NewOrder{ClientTag: 1, Price: -2, Qty: 1, Symbol: 1},
		golden(TypeNewOrder, 40, field{8, 8, 1}, field{16, 8, neg(-2)}, field{24, 8, 1}, field{32, 4, 1})},
	{"Cancel", &Cancel{ClientTag: 77, OrderID: 0xfedcba9876543210, Symbol: 2},
		golden(TypeCancel, 32, field{8, 8, 77}, field{16, 8, 0xfedcba9876543210}, field{24, 4, 2})},
	{"Modify", &Modify{ClientTag: 78, OrderID: 99, NewPrice: 262143, NewQty: 5, Symbol: 1},
		golden(TypeModify, 48, field{8, 8, 78}, field{16, 8, 99}, field{24, 8, 262143}, field{32, 8, 5}, field{40, 4, 1})},
	{"HelloAck", &HelloAck{Meta: m0, SessionID: 42, Flags: 3, SymbolCount: 3, MaxPriceTicks: 262144},
		golden(TypeHelloAck, 40, append(meta(m0.InSeq, m0.TsNs), field{24, 4, 42}, field{28, 4, 3}, field{32, 4, 3}, field{36, 4, 262144})...)},
	{"Ack", &Ack{Meta: m0, ClientTag: 5, OrderID: 6, Price: 4550, Qty: 100, Symbol: 2, Side: Sell, OrdType: Limit, TIF: IOC},
		golden(TypeAck, 64, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 5}, field{32, 8, 6}, field{40, 8, 4550},
			field{48, 8, 100}, field{56, 4, 2}, field{60, 1, 1}, field{61, 1, 0}, field{62, 1, 1})...)},
	{"Reject", &Reject{Meta: m0, ClientTag: 8, Symbol: 9, Reason: RejectBookFull},
		golden(TypeReject, 40, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 8}, field{32, 4, 9}, field{36, 4, 7})...)},
	{"Fill", &Fill{Meta: m0, ClientTag: 10, OrderID: 11, Price: 98000, Qty: 12, Leaves: 13, Symbol: 3, Side: Sell, Liquidity: Taker},
		golden(TypeFill, 72, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 10}, field{32, 8, 11}, field{40, 8, 98000},
			field{48, 8, 12}, field{56, 8, 13}, field{64, 4, 3}, field{68, 1, 1}, field{69, 1, 1})...)},
	{"Cancelled", &Cancelled{Meta: m0, ClientTag: 14, OrderID: 15, CancelledQty: 16, Symbol: 1, Reason: CancelDisconnect},
		golden(TypeCancelled, 56, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 14}, field{32, 8, 15}, field{40, 8, 16},
			field{48, 4, 1}, field{52, 4, 3})...)},
	{"Modified", &Modified{Meta: m0, ClientTag: 17, OrderID: 18, Price: 12001, Qty: 19, Symbol: 1, PriorityKept: true},
		golden(TypeModified, 64, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 17}, field{32, 8, 18}, field{40, 8, 12001},
			field{48, 8, 19}, field{56, 4, 1}, field{60, 1, 1})...)},
	{"Trade", &Trade{Meta: m0, Symbol: 2, AggressorSide: Sell, Price: 4549, Qty: 20, MakerOrderID: 21, TakerOrderID: 22},
		golden(TypeTrade, 64, append(meta(m0.InSeq, m0.TsNs), field{24, 4, 2}, field{28, 1, 1}, field{32, 8, 4549},
			field{40, 8, 20}, field{48, 8, 21}, field{56, 8, 22})...)},
	{"BookLevel", &BookLevel{Meta: m0, Symbol: 3, Side: Sell, Price: 98001, TotalQty: 23, OrderCount: 24},
		golden(TypeBookLevel, 56, append(meta(m0.InSeq, m0.TsNs), field{24, 4, 3}, field{28, 1, 1}, field{32, 8, 98001},
			field{40, 8, 23}, field{48, 4, 24})...)},
	{"SnapshotEnd", &SnapshotEnd{Meta: m0, SymbolCount: 3},
		golden(TypeSnapshotEnd, 32, append(meta(m0.InSeq, m0.TsNs), field{24, 4, 3})...)},
	{"Stats", &Stats{Meta: m0, MsgsTotal: 25, TradesTotal: 26, RestingOrders: 27, MsgsLastSec: 28,
		P50Ns: 29, P99Ns: 30, P999Ns: 31, MaxNs: 32, Sessions: 33},
		golden(TypeStats, 80, append(meta(m0.InSeq, m0.TsNs), field{24, 8, 25}, field{32, 8, 26}, field{40, 8, 27},
			field{48, 8, 28}, field{56, 4, 29}, field{60, 4, 30}, field{64, 4, 31}, field{68, 4, 32}, field{72, 4, 33})...)},
}

func TestGoldenEncode(t *testing.T) {
	for _, tc := range goldenCases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.msg.AppendTo(nil)
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("encoding mismatch\n got % x\nwant % x", got, tc.want)
			}
			if sz := tc.msg.Type().Size(); sz != len(got) {
				t.Fatalf("Size()=%d, encoded %d bytes", sz, len(got))
			}
		})
	}
}

func TestGoldenDecode(t *testing.T) {
	for _, tc := range goldenCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decode(tc.want)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.msg) {
				t.Fatalf("decoded %+v, want %+v", got, tc.msg)
			}
		})
	}
}

func TestAppendPreservesPrefix(t *testing.T) {
	prefix := []byte("xyz")
	b := append([]byte(nil), prefix...)
	for _, tc := range goldenCases {
		b = tc.msg.AppendTo(b)
	}
	if !bytes.HasPrefix(b, prefix) {
		t.Fatal("prefix clobbered")
	}
	r := NewReader(bytes.NewReader(b[len(prefix):]), 0)
	for _, tc := range goldenCases {
		f, err := r.Next()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !bytes.Equal(f, tc.want) {
			t.Fatalf("%s: frame mismatch", tc.name)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReservedBytesZeroedOnReuse(t *testing.T) {
	// Encoders must not leak stale bytes from a reused buffer into reserved fields.
	buf := bytes.Repeat([]byte{0xff}, 128)
	m := &Modified{ClientTag: 1, OrderID: 2, Price: 3, Qty: 4, Symbol: 1}
	out := m.AppendTo(buf[:0])
	want := golden(TypeModified, 64, field{24, 8, 1}, field{32, 8, 2}, field{40, 8, 3}, field{48, 8, 4}, field{56, 4, 1})
	if !bytes.Equal(out, want) {
		t.Fatalf("got % x\nwant % x", out, want)
	}
}

func TestDecodeErrors(t *testing.T) {
	ack := (&Ack{ClientTag: 1}).AppendTo(nil)
	badVer := bytes.Clone(ack)
	badVer[3] = 2
	badLen := bytes.Clone(ack)
	badLen[0] = 63
	tooLong := bytes.Clone(ack)
	binary.LittleEndian.PutUint16(tooLong, 513)
	tiny := bytes.Clone(ack)
	binary.LittleEndian.PutUint16(tiny, 7)
	unknown := golden(0x7f, 16)

	tests := []struct {
		name  string
		frame []byte
		want  error
	}{
		{"short header", ack[:5], ErrShortFrame},
		{"truncated body", ack[:40], ErrShortFrame},
		{"bad version", badVer, ErrBadVersion},
		{"wrong size for type", badLen, ErrBadSize},
		{"length > 512", tooLong, ErrBadLength},
		{"length < 8", tiny, ErrBadLength},
		{"unknown type", unknown, ErrWrongType},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Decode(tc.frame); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}

	var f Fill
	if err := f.Decode(ack); !errors.Is(err, ErrShortFrame) && !errors.Is(err, ErrWrongType) {
		t.Fatalf("Fill.Decode(Ack frame) = %v", err)
	}
	var a2 Ack
	stats := (&Stats{}).AppendTo(nil)
	if err := a2.Decode(stats); !errors.Is(err, ErrWrongType) {
		t.Fatalf("Ack.Decode(Stats frame) = %v", err)
	}
}

func TestReaderOneByteAtATime(t *testing.T) {
	var stream []byte
	for _, tc := range goldenCases {
		stream = append(stream, tc.want...)
	}
	r := NewReader(iotest.OneByteReader(bytes.NewReader(stream)), 1024)
	for _, tc := range goldenCases {
		f, err := r.Next()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !bytes.Equal(f, tc.want) {
			t.Fatalf("%s: got % x", tc.name, f)
		}
	}
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReaderWrapsSmallBuffer(t *testing.T) {
	// Many frames through a minimum-size buffer exercise compaction.
	var stream []byte
	const n = 1000
	for i := range n {
		tr := Trade{Meta: Meta{InSeq: uint64(i)}, Symbol: 1, Price: int64(i), Qty: 1}
		stream = tr.AppendTo(stream)
		stream = (&Hello{Flags: uint32(i)}).AppendTo(stream)
	}
	r := NewReader(iotest.HalfReader(bytes.NewReader(stream)), 1)
	for i := range n {
		f, err := r.Next()
		if err != nil {
			t.Fatal(err)
		}
		var tr Trade
		if err := tr.Decode(f); err != nil || tr.InSeq != uint64(i) || tr.Price != int64(i) {
			t.Fatalf("frame %d: %+v %v", i, tr, err)
		}
		f, err = r.Next()
		if err != nil {
			t.Fatal(err)
		}
		var h Hello
		if err := h.Decode(f); err != nil || h.Flags != uint32(i) {
			t.Fatalf("hello %d: %+v %v", i, h, err)
		}
	}
}

func TestReaderUnknownTypeIsSkippable(t *testing.T) {
	unknown := golden(0x55, 24, field{8, 8, 1})
	stream := append(bytes.Clone(unknown), goldenCases[0].want...)
	r := NewReader(bytes.NewReader(stream), 0)
	f, err := r.Next()
	if err != nil || TypeOf(f) != 0x55 || len(f) != 24 {
		t.Fatalf("unknown frame: % x, %v", f, err)
	}
	f, err = r.Next()
	if err != nil || TypeOf(f) != TypeHello {
		t.Fatalf("after unknown: % x, %v", f, err)
	}
}

func TestReaderErrors(t *testing.T) {
	ack := (&Ack{}).AppendTo(nil)

	r := NewReader(bytes.NewReader(ack[:30]), 0)
	if _, err := r.Next(); err != io.ErrUnexpectedEOF {
		t.Fatalf("truncated stream: got %v", err)
	}

	bad := bytes.Clone(ack)
	bad[0] = 60 // wrong size for Ack
	r = NewReader(bytes.NewReader(bad), 0)
	_, err := r.Next()
	var pe *ProtocolError
	if !errors.As(err, &pe) || !errors.Is(err, ErrBadSize) || pe.Header.Type != TypeAck {
		t.Fatalf("bad size: got %v", err)
	}
	if _, err2 := r.Next(); err2 != err {
		t.Fatalf("error must be sticky, got %v", err2)
	}
}

func TestZeroAlloc(t *testing.T) {
	buf := make([]byte, 0, 256)
	var stream []byte
	stream = (&Fill{ClientTag: 1, Qty: 2}).AppendTo(stream)
	rd := bytes.NewReader(nil)
	r := NewReader(rd, 0)

	allocs := testing.AllocsPerRun(1000, func() {
		o := NewOrder{ClientTag: 1, Price: 12000, Qty: 10, Symbol: 1}
		buf = o.AppendTo(buf[:0])
		var f Fill
		if err := f.Decode(stream); err != nil {
			t.Fatal(err)
		}
		rd.Reset(stream)
		fr, err := r.Next()
		if err != nil || len(fr) != SizeFill {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("hot path allocates: %v allocs/op", allocs)
	}
}

func BenchmarkAppendNewOrder(b *testing.B) {
	buf := make([]byte, 0, 64)
	o := NewOrder{ClientTag: 1, Price: 12000, Qty: 10, Symbol: 1}
	b.ReportAllocs()
	for b.Loop() {
		buf = o.AppendTo(buf[:0])
	}
}

func BenchmarkDecodeFill(b *testing.B) {
	frame := (&Fill{ClientTag: 1, Qty: 2}).AppendTo(nil)
	var f Fill
	b.ReportAllocs()
	for b.Loop() {
		_ = f.Decode(frame)
	}
}

func BenchmarkReader(b *testing.B) {
	var stream []byte
	for i := range 1024 {
		bl := BookLevel{Symbol: 1, Price: int64(i), TotalQty: 1}
		stream = bl.AppendTo(stream)
	}
	rd := bytes.NewReader(stream)
	r := NewReader(rd, 0)
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	for b.Loop() {
		rd.Reset(stream)
		for {
			f, err := r.Next()
			if err != nil {
				break
			}
			var bl BookLevel
			_ = bl.Decode(f)
		}
		*r = Reader{r: rd, buf: r.buf}
	}
}
