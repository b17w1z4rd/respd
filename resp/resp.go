// Package resp implements the Redis Serialization Protocol (RESP2):
// parsing client commands (multibulk arrays and inline commands) and
// encoding replies.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	maxBulkLen  = 512 << 20 // Redis' proto-max-bulk-len default
	maxArgCount = 1 << 20
)

var ErrProtocol = errors.New("protocol error")

type Reader struct {
	r *bufio.Reader
}

func NewReader(r io.Reader) *Reader { return &Reader{r: bufio.NewReaderSize(r, 16*1024)} }

// Buffered reports bytes already read from the connection but not yet parsed;
// the server uses it to batch replies to pipelined commands into one write.
func (r *Reader) Buffered() int { return r.r.Buffered() }

func (r *Reader) line() ([]byte, error) {
	b, err := r.r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return nil, fmt.Errorf("%w: line too long", ErrProtocol)
	}
	if err != nil {
		return nil, err
	}
	if len(b) < 2 || b[len(b)-2] != '\r' {
		// tolerate bare \n for inline commands typed via netcat
		return b[:len(b)-1], nil
	}
	return b[:len(b)-2], nil
}

// ReadCommand returns the next command as a list of arguments.
func (r *Reader) ReadCommand() ([][]byte, error) {
	for {
		line, err := r.line()
		if err != nil {
			return nil, err
		}
		if len(line) == 0 {
			continue
		}
		if line[0] != '*' {
			return splitInline(string(line))
		}
		n, err := strconv.Atoi(string(line[1:]))
		if err != nil || n < 0 || n > maxArgCount {
			return nil, fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
		}
		args := make([][]byte, 0, n)
		for i := 0; i < n; i++ {
			hdr, err := r.line()
			if err != nil {
				return nil, err
			}
			if len(hdr) == 0 || hdr[0] != '$' {
				return nil, fmt.Errorf("%w: expected '$', got %q", ErrProtocol, hdr)
			}
			l, err := strconv.Atoi(string(hdr[1:]))
			if err != nil || l < 0 || l > maxBulkLen {
				return nil, fmt.Errorf("%w: invalid bulk length", ErrProtocol)
			}
			buf := make([]byte, l+2)
			if _, err := io.ReadFull(r.r, buf); err != nil {
				return nil, err
			}
			if buf[l] != '\r' || buf[l+1] != '\n' {
				return nil, fmt.Errorf("%w: bulk string not CRLF terminated", ErrProtocol)
			}
			args = append(args, buf[:l])
		}
		if n == 0 {
			continue
		}
		return args, nil
	}
}

// splitInline handles inline commands with simple double-quote support.
func splitInline(s string) ([][]byte, error) {
	var out [][]byte
	var cur strings.Builder
	inQ, have := false, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case inQ && c == '\\' && i+1 < len(s):
			i++
			cur.WriteByte(s[i])
		case c == '"':
			inQ = !inQ
			have = true
		case !inQ && (c == ' ' || c == '\t'):
			if have {
				out = append(out, []byte(cur.String()))
				cur.Reset()
				have = false
			}
		default:
			cur.WriteByte(c)
			have = true
		}
	}
	if inQ {
		return nil, fmt.Errorf("%w: unbalanced quotes in request", ErrProtocol)
	}
	if have {
		out = append(out, []byte(cur.String()))
	}
	return out, nil
}

// ---- reply encoding ----

type Writer struct {
	*bufio.Writer
}

func NewWriter(w io.Writer) *Writer { return &Writer{bufio.NewWriterSize(w, 16*1024)} }

func (w *Writer) Simple(s string) { w.WriteString("+" + s + "\r\n") }
func (w *Writer) Error(s string)  { w.WriteString("-" + s + "\r\n") }
func (w *Writer) Int(n int64)     { w.WriteString(":" + strconv.FormatInt(n, 10) + "\r\n") }
func (w *Writer) Null()           { w.WriteString("$-1\r\n") }
func (w *Writer) NullArray()      { w.WriteString("*-1\r\n") }
func (w *Writer) ArrayHeader(n int) {
	w.WriteString("*" + strconv.Itoa(n) + "\r\n")
}
func (w *Writer) Bulk(b []byte) {
	w.WriteString("$" + strconv.Itoa(len(b)) + "\r\n")
	w.Write(b)
	w.WriteString("\r\n")
}
func (w *Writer) BulkString(s string) { w.Bulk([]byte(s)) }

func (w *Writer) BulkArray(items [][]byte) {
	w.ArrayHeader(len(items))
	for _, it := range items {
		if it == nil {
			w.Null()
		} else {
			w.Bulk(it)
		}
	}
}

// EncodeCommand encodes args as a RESP array (used by the AOF and clients).
func EncodeCommand(args [][]byte) []byte {
	var b []byte
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	return b
}

// ReadReply parses a single reply into Go values (for clients and tests):
// string for simple, error for errors, int64, []byte (nil = null), []any.
func (r *Reader) ReadReply() (any, error) {
	line, err := r.line()
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, ErrProtocol
	}
	switch line[0] {
	case '+':
		return string(line[1:]), nil
	case '-':
		return errors.New(string(line[1:])), nil
	case ':':
		return strconv.ParseInt(string(line[1:]), 10, 64)
	case '$':
		n, _ := strconv.Atoi(string(line[1:]))
		if n < 0 {
			return []byte(nil), nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r.r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, _ := strconv.Atoi(string(line[1:]))
		if n < 0 {
			return []any(nil), nil
		}
		out := make([]any, n)
		for i := range out {
			if out[i], err = r.ReadReply(); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown reply type %q", ErrProtocol, line[0])
}
