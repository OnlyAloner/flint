package wire

import (
	"fmt"
	"io"
)

// DefaultReaderSize is the buffer size used by NewReader when size ≤ 0.
const DefaultReaderSize = 64 << 10

// ProtocolError reports a malformed frame on the stream. The stream cannot be
// resynchronised after it, so the connection must be closed.
type ProtocolError struct {
	Header Header
	Err    error
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("wire: protocol error (type=%v len=%d ver=%d): %v",
		e.Header.Type, e.Header.Length, e.Header.Version, e.Err)
}

func (e *ProtocolError) Unwrap() error { return e.Err }

// Reader splits a byte stream into frames using a single reusable buffer.
// It reads in large chunks, so one syscall typically yields many frames.
type Reader struct {
	r          io.Reader
	buf        []byte
	start, end int
	err        error
}

// NewReader returns a Reader with a buffer of the given size (at least two
// maximum-size frames).
func NewReader(r io.Reader, size int) *Reader {
	if size <= 0 {
		size = DefaultReaderSize
	}
	size = max(size, 2*MaxFrameSize)
	return &Reader{r: r, buf: make([]byte, size)}
}

// Buffered returns the number of bytes read from the stream but not yet
// returned as frames.
func (r *Reader) Buffered() int { return r.end - r.start }

// Next returns the next frame, header included. The slice aliases the
// internal buffer and is valid only until the next call to Next. Frames of
// unknown type are returned as-is so the caller can skip them.
func (r *Reader) Next() ([]byte, error) {
	if pe, ok := r.err.(*ProtocolError); ok {
		return nil, pe
	}
	if err := r.need(HeaderSize); err != nil {
		return nil, err
	}
	h, err := ParseHeader(r.buf[r.start:r.end])
	if err != nil {
		r.err = &ProtocolError{Header: h, Err: err}
		return nil, r.err
	}
	if err := r.need(int(h.Length)); err != nil {
		return nil, err
	}
	f := r.buf[r.start : r.start+int(h.Length) : r.start+int(h.Length)]
	r.start += int(h.Length)
	return f, nil
}

// need makes sure at least n bytes are buffered.
func (r *Reader) need(n int) error {
	for r.end-r.start < n {
		if r.err != nil {
			if r.err == io.EOF && r.end > r.start {
				return io.ErrUnexpectedEOF
			}
			return r.err
		}
		// Move the partial frame (< MaxFrameSize bytes) to the front when the
		// tail of the buffer is too short for a decent read.
		if r.start == r.end {
			r.start, r.end = 0, 0
		} else if len(r.buf)-r.end < MaxFrameSize {
			r.end = copy(r.buf, r.buf[r.start:r.end])
			r.start = 0
		}
		k, err := r.r.Read(r.buf[r.end:])
		r.end += k
		if err != nil {
			r.err = err
		}
	}
	return nil
}
