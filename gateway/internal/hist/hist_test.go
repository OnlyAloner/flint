package hist

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestIndexBoundsRoundTrip(t *testing.T) {
	// Every bucket's bounds must map back to the bucket, and buckets must
	// tile the uint64 range without gaps.
	var next uint64
	for i := range nBuckets {
		lo, hi := bounds(i)
		if lo != next {
			t.Fatalf("bucket %d starts at %d, want %d", i, lo, next)
		}
		if index(lo) != i || index(hi) != i {
			t.Fatalf("bucket %d [%d,%d] maps to %d/%d", i, lo, hi, index(lo), index(hi))
		}
		next = hi + 1
	}
	if next != 0 { // wrapped past MaxUint64
		t.Fatalf("buckets end at %d, want full uint64 range", next-1)
	}
	if index(math.MaxUint64) != nBuckets-1 {
		t.Fatal("max value not in last bucket")
	}
}

func TestRelativeError(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 100_000 {
		v := r.Uint64() >> r.IntN(64)
		_, hi := bounds(index(v))
		if v > 0 && float64(hi-v)/float64(v) > 1.0/subCount {
			t.Fatalf("value %d reported as %d", v, hi)
		}
	}
}

func TestQuantilesAgainstSorted(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	h := New()
	vals := make([]uint64, 200_000)
	for i := range vals {
		// Log-normal-ish latencies: mostly µs, a long tail into ms.
		vals[i] = uint64(math.Exp(r.NormFloat64()*1.2 + 9))
		h.Record(vals[i])
	}
	slices.Sort(vals)
	for _, q := range []float64{0, 0.5, 0.9, 0.99, 0.999, 0.9999, 1} {
		rank := max(int(math.Ceil(q*float64(len(vals)))), 1)
		exact := vals[rank-1]
		got := h.Quantile(q)
		if got < exact || float64(got-exact) > float64(exact)/subCount+1 {
			t.Errorf("q=%v: got %d, exact %d", q, got, exact)
		}
	}
	if h.Min() != vals[0] || h.Max() != vals[len(vals)-1] {
		t.Errorf("min/max = %d/%d, want %d/%d", h.Min(), h.Max(), vals[0], vals[len(vals)-1])
	}
}

func TestSmallValuesExact(t *testing.T) {
	h := New()
	for v := range uint64(100) {
		h.Record(v + 1)
	}
	tests := []struct {
		q    float64
		want uint64
	}{{0.01, 1}, {0.5, 50}, {0.99, 99}, {1, 100}}
	for _, tc := range tests {
		if got := h.Quantile(tc.q); got != tc.want {
			t.Errorf("Quantile(%v) = %d, want %d", tc.q, got, tc.want)
		}
	}
	if m := h.Mean(); m != 50.5 {
		t.Errorf("Mean = %v", m)
	}
}

func TestMergeAndReset(t *testing.T) {
	a, b, all := New(), New(), New()
	for i := range uint64(10_000) {
		v := i * 37 % 5_000_000
		if i%2 == 0 {
			a.Record(v)
		} else {
			b.Record(v)
		}
		all.Record(v)
	}
	a.Merge(b)
	if *a != *all {
		t.Fatal("merge differs from recording everything in one histogram")
	}
	a.Reset()
	if a.Count() != 0 || a.Quantile(0.5) != 0 || a.Max() != 0 || a.Min() != 0 {
		t.Fatal("reset left state behind")
	}
	a.Merge(New()) // merging empty keeps min sentinel intact
	a.Record(7)
	if a.Min() != 7 {
		t.Fatalf("min after merge of empty = %d", a.Min())
	}
}

func TestFmt(t *testing.T) {
	tests := map[uint64]string{850: "850ns", 12_340: "12.3µs", 4_560_000: "4.56ms", 1_200_000_000: "1.20s"}
	for in, want := range tests {
		if got := Fmt(in); got != want {
			t.Errorf("Fmt(%d) = %q, want %q", in, got, want)
		}
	}
}

func BenchmarkRecord(b *testing.B) {
	h := New()
	var v uint64 = 12345
	for b.Loop() {
		h.Record(v)
		v = v*6364136223846793005 + 1442695040888963407
		v >>= 40
	}
}
