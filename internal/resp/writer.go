package resp

import (
	"io"
	"strconv"
)

var (
	crlf           = []byte("\r\n")
	nullBulkString = []byte("$-1\r\n")
	emptyArray     = []byte("*0\r\n")
)

// Writer provides helpers to format and write RESP v2 protocol messages with zero allocations
// using an internal stack-friendly scratch buffer.
type Writer struct {
	w       io.Writer
	scratch [64]byte
}

// NewWriter creates a new RESP Writer.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: w}
}

// WriteSimpleString writes a RESP simple string: +<string>\r\n (e.g. +OK\r\n).
func (w *Writer) WriteSimpleString(s string) error {
	need := 1 + len(s) + 2
	var buf []byte
	if need <= len(w.scratch) {
		buf = w.scratch[:0]
	} else {
		buf = make([]byte, 0, need)
	}
	buf = append(buf, '+')
	buf = append(buf, s...)
	buf = append(buf, '\r', '\n')
	_, err := w.w.Write(buf)
	return err
}

// WriteError writes a RESP error: -ERR <message>\r\n.
func (w *Writer) WriteError(msg string) error {
	const prefix = "-ERR "
	need := len(prefix) + len(msg) + 2
	var buf []byte
	if need <= len(w.scratch) {
		buf = w.scratch[:0]
	} else {
		buf = make([]byte, 0, need)
	}
	buf = append(buf, prefix...)
	buf = append(buf, msg...)
	buf = append(buf, '\r', '\n')
	_, err := w.w.Write(buf)
	return err
}

// WriteInteger writes a RESP 64-bit integer: :<int>\r\n.
func (w *Writer) WriteInteger(n int64) error {
	buf := w.scratch[:0]
	buf = append(buf, ':')
	buf = strconv.AppendInt(buf, n, 10)
	buf = append(buf, '\r', '\n')
	_, err := w.w.Write(buf)
	return err
}

// WriteBulkString writes a RESP bulk string: $<len>\r\n<data>\r\n.
func (w *Writer) WriteBulkString(b []byte) error {
	hdr := w.scratch[:0]
	hdr = append(hdr, '$')
	hdr = strconv.AppendInt(hdr, int64(len(b)), 10)
	hdr = append(hdr, '\r', '\n')
	if _, err := w.w.Write(hdr); err != nil {
		return err
	}
	if _, err := w.w.Write(b); err != nil {
		return err
	}
	_, err := w.w.Write(crlf)
	return err
}

// WriteNull writes a RESP null bulk string: $-1\r\n.
func (w *Writer) WriteNull() error {
	_, err := w.w.Write(nullBulkString)
	return err
}

// WriteEmptyArray writes a RESP empty array: *0\r\n.
func (w *Writer) WriteEmptyArray() error {
	_, err := w.w.Write(emptyArray)
	return err
}

// WriteArray writes an array of bulk strings: *<count>\r\n followed by each bulk string.
func (w *Writer) WriteArray(items [][]byte) error {
	hdr := w.scratch[:0]
	hdr = append(hdr, '*')
	hdr = strconv.AppendInt(hdr, int64(len(items)), 10)
	hdr = append(hdr, '\r', '\n')
	if _, err := w.w.Write(hdr); err != nil {
		return err
	}
	for _, item := range items {
		if item == nil {
			if err := w.WriteNull(); err != nil {
				return err
			}
		} else {
			if err := w.WriteBulkString(item); err != nil {
				return err
			}
		}
	}
	return nil
}
