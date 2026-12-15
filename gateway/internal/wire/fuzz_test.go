package wire

import (
	"bytes"
	"reflect"
	"testing"
)

// FuzzDecode feeds arbitrary bytes to the decoder and the frame reader. It
// checks that nothing panics, that a successfully decoded message re-encodes
// to a frame that decodes to the same value, and that the reader never hands
// out a frame that ParseHeader would reject.
func FuzzDecode(f *testing.F) {
	for _, tc := range goldenCases {
		f.Add(tc.want)
	}
	f.Add([]byte{})
	f.Add([]byte{8, 0, 0x7f, 1, 0, 0, 0, 0})
	f.Add([]byte{0, 2, 0x20, 1, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		if m, err := Decode(data); err == nil {
			enc := m.AppendTo(nil)
			if len(enc) != m.Type().Size() {
				t.Fatalf("%v: encoded %d bytes", m.Type(), len(enc))
			}
			m2, err := Decode(enc)
			if err != nil {
				t.Fatalf("re-decode: %v", err)
			}
			if !reflect.DeepEqual(m, m2) {
				t.Fatalf("round trip: %+v != %+v", m, m2)
			}
		}

		r := NewReader(bytes.NewReader(data), 0)
		total := 0
		for {
			fr, err := r.Next()
			if err != nil {
				break
			}
			if _, err := ParseHeader(fr); err != nil {
				t.Fatalf("reader returned invalid frame: %v", err)
			}
			total += len(fr)
			if total > len(data) {
				t.Fatal("reader returned more bytes than it was given")
			}
		}
	})
}
