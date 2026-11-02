// Package resp implements the RESP2 wire protocol (the Redis
// Serialization Protocol) as a server side: parsing client commands and
// writing replies. It is written from the public protocol spec only; no
// Redis source is used or vendored. faze-server speaks this format so
// every language with a Redis client can talk to faze.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"
)

// Error is a protocol-level error reply (-CODE message). Commands return
// these so the connection layer writes them back as RESP errors.
type Error struct {
	Code string // e.g. ERR, NOAUTH, WRONGPASS
	Msg  string
}

func (e *Error) Error() string { return e.Code + " " + e.Msg }

// NewError builds an Error reply with a code and message.
func NewError(code, msg string) *Error { return &Error{Code: code, Msg: msg} }

// Command is one parsed client command: a name and its arguments.
type Command struct {
	Name string
	Args [][]byte
}

// maxInline is the largest inline command accepted, matching the spec's
// 64 KiB inline limit.
const maxInline = 64 * 1024

// ReadCommand parses one client command off r. It accepts the RESP2
// array-of-bulk-strings form and the inline form ("PING\r\n"), both from
// the spec. It returns io.EOF when the connection closes cleanly between
// commands.
func ReadCommand(r *bufio.Reader) (*Command, error) {
	line, err := readLine(r, maxInline)
	if err != nil {
		return nil, err
	}
	switch line[0] {
	case '*':
		n, err := parseLen(string(line[1:]), "*")
		if err != nil {
			return nil, err
		}
		if n <= 0 { // "*-1\r\n" and "*0\r\n" carry no command
			return nil, fmt.Errorf("resp: empty command array")
		}
		parts := make([][]byte, 0, n)
		for i := 0; i < n; i++ {
			arg, err := readBulkArg(r)
			if err != nil {
				return nil, err
			}
			parts = append(parts, arg)
		}
		return commandFromParts(parts), nil
	case '+', '-', ':', '$':
		return nil, fmt.Errorf("resp: unexpected reply type %q from client", string(line[0]))
	default:
		fields := strings.FieldsFunc(string(line), func(r rune) bool {
			return r == ' ' || r == '\t'
		})
		if len(fields) == 0 {
			return nil, fmt.Errorf("resp: empty inline command")
		}
		parts := make([][]byte, len(fields))
		for i, f := range fields {
			parts[i] = []byte(f)
		}
		return commandFromParts(parts), nil
	}
}

// commandFromParts folds parsed parts into a Command, uppercasing the
// name so SET/set/Set all dispatch the same way.
func commandFromParts(parts [][]byte) *Command {
	return &Command{Name: strings.ToUpper(string(parts[0])), Args: parts[1:]}
}

// readBulkArg reads one "$<len>\r\n<bytes>\r\n" argument, allowing null
// bulk strings as empty arguments (clients do not normally send them).
func readBulkArg(r *bufio.Reader) ([]byte, error) {
	line, err := readLine(r, maxInline)
	if err != nil {
		return nil, err
	}
	if line[0] != '$' {
		return nil, fmt.Errorf("resp: expected bulk string, got %q", string(line[0]))
	}
	n, err := parseLen(string(line[1:]), "$")
	if err != nil {
		return nil, err
	}
	if n < 0 {
		return nil, nil
	}
	b := make([]byte, n+2) // payload plus trailing CRLF
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, fmt.Errorf("resp: short bulk string: %w", err)
	}
	if b[n] != '\r' || b[n+1] != '\n' {
		return nil, fmt.Errorf("resp: bulk string not CRLF-terminated")
	}
	return b[:n], nil
}

// readLine reads one CRLF-terminated line, capping its length. The
// returned bytes exclude the CRLF.
func readLine(r *bufio.Reader, max int) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if err == bufio.ErrBufferFull {
			// Long line: drain through ReadString so oversized input
			// is rejected rather than silently resynced mid-command.
			rest, rerr := r.ReadString('\n')
			if rerr != nil {
				return nil, fmt.Errorf("resp: unterminated line: %w", rerr)
			}
			total := len(line) + len(rest)
			if total > max {
				return nil, fmt.Errorf("resp: inline command exceeds %d bytes", max)
			}
			full := make([]byte, 0, total)
			full = append(full, line...)
			full = append(full, rest...)
			line = full
		} else {
			return nil, err
		}
	}
	if len(line) < 2 || line[len(line)-2] != '\r' || line[len(line)-1] != '\n' {
		return nil, fmt.Errorf("resp: line not CRLF-terminated")
	}
	return line[:len(line)-2], nil
}

// parseLen parses a length line like "3" or "-1" after a * or $ marker.
func parseLen(s, kind string) (int, error) {
	if s == "" {
		return 0, fmt.Errorf("resp: missing %s length", kind)
	}
	n := 0
	neg := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '-' && i == 0:
			neg = true
		case c >= '0' && c <= '9':
			n = n*10 + int(c-'0')
			if n > 512*1024*1024 {
				return 0, fmt.Errorf("resp: %s length too large", kind)
			}
		default:
			return 0, fmt.Errorf("resp: invalid %s length %q", kind, s)
		}
	}
	if neg {
		n = -n
	}
	if kind == "*" && n < -1 {
		return 0, fmt.Errorf("resp: invalid array length %d", n)
	}
	return n, nil
}

// Writer helpers: every reply type from the spec, as plain functions on
// an io.Writer (the server wraps one in a bufio.Writer).

var crlf = []byte("\r\n")

// WriteSimple writes a +status\r\n reply.
func WriteSimple(w io.Writer, s string) error {
	_, err := fmt.Fprintf(w, "+%s\r\n", s)
	return err
}

// WriteError writes a -CODE message\r\n reply.
func WriteError(w io.Writer, e *Error) error {
	_, err := fmt.Fprintf(w, "-%s %s\r\n", e.Code, e.Msg)
	return err
}

// WriteInt writes an :integer\r\n reply.
func WriteInt(w io.Writer, n int64) error {
	_, err := fmt.Fprintf(w, ":%d\r\n", n)
	return err
}

// WriteBulk writes a $len\r\n<bytes>\r\n reply.
func WriteBulk(w io.Writer, b []byte) error {
	if _, err := fmt.Fprintf(w, "$%d\r\n", len(b)); err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	_, err := w.Write(crlf)
	return err
}

// WriteNull writes a $-1\r\n (null bulk string) reply.
func WriteNull(w io.Writer) error {
	_, err := io.WriteString(w, "$-1\r\n")
	return err
}

// WriteArrayHeader writes a *n\r\n array header; elements follow.
func WriteArrayHeader(w io.Writer, n int) error {
	_, err := fmt.Fprintf(w, "*%d\r\n", n)
	return err
}

// WriteNullArray writes a *-1\r\n (null array) reply.
func WriteNullArray(w io.Writer) error {
	_, err := io.WriteString(w, "*-1\r\n")
	return err
}

// WriteBulkString writes a bulk string reply from a Go string.
func WriteBulkString(w io.Writer, s string) error {
	return WriteBulk(w, []byte(s))
}

// WriteErrorf writes an error reply from a formatted message under code.
func WriteErrorf(w io.Writer, code, format string, args ...any) error {
	return WriteError(w, NewError(code, fmt.Sprintf(format, args...)))
}

// ErrClosed is returned by connection loops when the peer hung up.
var ErrClosed = errors.New("resp: connection closed")
