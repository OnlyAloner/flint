// Package hist is a log-linear latency histogram in the spirit of
// HdrHistogram: values below 256 are counted exactly, larger values fall into
// 128 linear sub-buckets per power of two, so every recorded value is
// reported with a relative error below 1/128 (0.8%). Recording is a few
// arithmetic instructions and never allocates; histograms merge exactly.
//
// A Histogram is not safe for concurrent use: keep one per goroutine and
// Merge them for reporting.
package hist

import (
	"fmt"
	"math"
	"math/bits"
	"time"
)

const (
	subBits  = 7
	subCount = 1 << subBits // linear sub-buckets per power of two
	linear   = 2 * subCount // values below this are exact
	nBuckets = linear + (64-subBits-1)*subCount
)

// Histogram counts uint64 values (typically nanoseconds).
type Histogram struct {
	counts [nBuckets]uint64
	n      uint64
	min    uint64
	max    uint64
	sum    float64
}

// New returns an empty histogram.
func New() *Histogram { return &Histogram{min: math.MaxUint64} }

func index(v uint64) int {
	if v < linear {
		return int(v)
	}
	shift := bits.Len64(v) - subBits - 1 // ≥ 1; v>>shift ∈ [128, 255]
	return linear + (shift-1)*subCount + int(v>>shift) - subCount
}

// bounds returns the smallest and largest value that map to bucket i.
func bounds(i int) (lo, hi uint64) {
	if i < linear {
		return uint64(i), uint64(i)
	}
	shift := uint((i-linear)/subCount + 1)
	sub := uint64((i-linear)%subCount + subCount)
	lo = sub << shift
	return lo, lo + (1 << shift) - 1
}

// Record adds one value.
func (h *Histogram) Record(v uint64) { h.RecordN(v, 1) }

// RecordDuration adds one duration in nanoseconds (negative counts as 0).
func (h *Histogram) RecordDuration(d time.Duration) { h.Record(uint64(max(d, 0))) }

// RecordN adds a value n times.
func (h *Histogram) RecordN(v, n uint64) {
	if n == 0 {
		return
	}
	h.counts[index(v)] += n
	h.n += n
	h.sum += float64(v) * float64(n)
	h.min = min(h.min, v)
	h.max = max(h.max, v)
}

// Count returns the number of recorded values.
func (h *Histogram) Count() uint64 { return h.n }

// Min returns the smallest recorded value (exact), or 0 if empty.
func (h *Histogram) Min() uint64 {
	if h.n == 0 {
		return 0
	}
	return h.min
}

// Max returns the largest recorded value (exact).
func (h *Histogram) Max() uint64 { return h.max }

// Mean returns the arithmetic mean of the recorded values.
func (h *Histogram) Mean() float64 {
	if h.n == 0 {
		return 0
	}
	return h.sum / float64(h.n)
}

// Quantile returns the value at quantile q ∈ [0, 1]: the upper bound of the
// bucket that holds the ⌈q·n⌉-th smallest value, clamped to [Min, Max].
func (h *Histogram) Quantile(q float64) uint64 {
	if h.n == 0 {
		return 0
	}
	q = min(max(q, 0), 1)
	rank := uint64(math.Ceil(q * float64(h.n)))
	rank = max(rank, 1)
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			_, hi := bounds(i)
			return min(max(hi, h.min), h.max)
		}
	}
	return h.max
}

// Merge adds all values recorded in o.
func (h *Histogram) Merge(o *Histogram) {
	if o.n == 0 {
		return
	}
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	h.min = min(h.min, o.min)
	h.max = max(h.max, o.max)
}

// Reset empties the histogram.
func (h *Histogram) Reset() { *h = Histogram{min: math.MaxUint64} }

// Summary formats count and the usual latency percentiles of nanosecond values.
func (h *Histogram) Summary() string {
	return fmt.Sprintf("n=%d p50=%s p90=%s p99=%s p99.9=%s p99.99=%s max=%s",
		h.n, Fmt(h.Quantile(0.50)), Fmt(h.Quantile(0.90)), Fmt(h.Quantile(0.99)),
		Fmt(h.Quantile(0.999)), Fmt(h.Quantile(0.9999)), Fmt(h.Max()))
}

// Fmt renders nanoseconds compactly: 850ns, 12.3µs, 4.56ms, 1.20s.
func Fmt(ns uint64) string {
	switch {
	case ns < 1_000:
		return fmt.Sprintf("%dns", ns)
	case ns < 1_000_000:
		return fmt.Sprintf("%.1fµs", float64(ns)/1e3)
	case ns < 1_000_000_000:
		return fmt.Sprintf("%.2fms", float64(ns)/1e6)
	}
	return fmt.Sprintf("%.2fs", float64(ns)/1e9)
}
