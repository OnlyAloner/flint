package market

// Candle is one OHLCV bar.
type Candle struct {
	T      int64 // bar start, Unix seconds
	O, H   int64
	L, C   int64
	Volume uint64
}

// Candles is a fixed-capacity ring of 1-second bars, oldest first.
type Candles struct {
	buf   []Candle
	start int
	n     int
}

// NewCandles keeps the most recent capacity bars.
func NewCandles(capacity int) *Candles { return &Candles{buf: make([]Candle, capacity)} }

// Len returns the number of bars held.
func (c *Candles) Len() int { return c.n }

// At returns the i-th bar, oldest first.
func (c *Candles) At(i int) Candle { return c.buf[(c.start+i)%len(c.buf)] }

// Last returns the newest bar.
func (c *Candles) Last() (Candle, bool) {
	if c.n == 0 {
		return Candle{}, false
	}
	return c.At(c.n - 1), true
}

func (c *Candles) push(b Candle) {
	if c.n < len(c.buf) {
		c.buf[(c.start+c.n)%len(c.buf)] = b
		c.n++
		return
	}
	c.buf[c.start] = b
	c.start = (c.start + 1) % len(c.buf)
}

func (c *Candles) setLast(b Candle) { c.buf[(c.start+c.n-1)%len(c.buf)] = b }

// AddTrade folds a trade at Unix second sec into the series. Trades older
// than the newest bar are folded into the newest bar (time never goes back).
func (c *Candles) AddTrade(sec, price int64, qty uint64) Candle {
	last, ok := c.Last()
	if ok && sec <= last.T {
		last.H = max(last.H, price)
		last.L = min(last.L, price)
		last.C = price
		last.Volume += qty
		c.setLast(last)
		return last
	}
	b := Candle{T: sec, O: price, H: price, L: price, C: price, Volume: qty}
	if ok {
		b.O = last.C // bars open at the previous close, so the chart has no gaps
		b.H = max(b.H, b.O)
		b.L = min(b.L, b.O)
	}
	c.push(b)
	return b
}

// Extend appends a flat zero-volume bar at sec carrying the previous close,
// if there is a previous bar and sec is newer than it. It reports whether a
// bar was added.
func (c *Candles) Extend(sec int64) (Candle, bool) {
	last, ok := c.Last()
	if !ok || sec <= last.T {
		return Candle{}, false
	}
	b := Candle{T: sec, O: last.C, H: last.C, L: last.C, C: last.C}
	c.push(b)
	return b, true
}
