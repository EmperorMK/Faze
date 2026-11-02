package resp

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"
)

// parseOne parses one command from a complete wire encoding.
func parseOne(t *testing.T, wire string) *Command {
	t.Helper()
	r := bufio.NewReader(strings.NewReader(wire))
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("ReadCommand(%q): %v", wire, err)
	}
	return cmd
}

func TestParseArrayCommand(t *testing.T) {
	cmd := parseOne(t, "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n")
	if cmd.Name != "SET" {
		t.Fatalf("name = %q, want SET", cmd.Name)
	}
	if len(cmd.Args) != 2 || string(cmd.Args[0]) != "foo" || string(cmd.Args[1]) != "bar" {
		t.Fatalf("args = %q, want [foo bar]", cmd.Args)
	}
}

func TestParseArrayNameCaseFolded(t *testing.T) {
	if got := parseOne(t, "*2\r\n$3\r\nget\r\n$1\r\nk\r\n").Name; got != "GET" {
		t.Fatalf("name = %q, want GET", got)
	}
}

func TestParseInlineCommand(t *testing.T) {
	cmd := parseOne(t, "ping\r\n")
	if cmd.Name != "PING" || len(cmd.Args) != 0 {
		t.Fatalf("got %q %v, want PING with no args", cmd.Name, cmd.Args)
	}
	cmd = parseOne(t, "  set   foo  bar  \r\n")
	if cmd.Name != "SET" || len(cmd.Args) != 2 || string(cmd.Args[1]) != "bar" {
		t.Fatalf("inline with spaces parsed wrong: %q %v", cmd.Name, cmd.Args)
	}
	cmd = parseOne(t, "PING\r\n")
	if cmd.Name != "PING" {
		t.Fatalf("crlf-less input accepted: %q", cmd.Name)
	}
}

func TestParseBinaryArg(t *testing.T) {
	// A value containing CRLF and spaces must survive the round trip.
	payload := "line1\r\nline2  spaced\x00byte"
	wire := "*2\r\n$3\r\nSET\r\n$" + itoa(len(payload)) + "\r\n" + payload + "\r\n"
	cmd := parseOne(t, wire)
	if len(cmd.Args) != 1 || string(cmd.Args[0]) != payload {
		t.Fatalf("payload corrupted: %q", cmd.Args)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [8]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func TestParseNullBulkArg(t *testing.T) {
	cmd := parseOne(t, "*2\r\n$4\r\nECHO\r\n$-1\r\n")
	if len(cmd.Args) != 1 || cmd.Args[0] != nil {
		t.Fatalf("null bulk arg = %v, want [nil]", cmd.Args)
	}
}

func TestParseEmptyArrayRejected(t *testing.T) {
	for _, wire := range []string{"*0\r\n", "*-1\r\n"} {
		r := bufio.NewReader(strings.NewReader(wire))
		if _, err := ReadCommand(r); err == nil {
			t.Fatalf("ReadCommand(%q) accepted an empty array", wire)
		}
	}
}

func TestParseErrors(t *testing.T) {
	cases := map[string]string{
		"*2\r\n:5\r\n:6\r\n":        "expected bulk string",
		"*2\r\n$3\r\nSET\r\n$3\r\n": "short bulk string",
		"$3\r\nSET\r\n":             "unexpected reply type",
		"*x\r\n":                    "invalid * length",
		"*2\r\n$abc\r\n":            "invalid $ length",
		"SET\n":                     "not CRLF-terminated",
	}
	for wire, want := range cases {
		r := bufio.NewReader(strings.NewReader(wire))
		_, err := ReadCommand(r)
		if err == nil {
			t.Fatalf("ReadCommand(%q) accepted malformed input", wire)
		}
		if !strings.Contains(err.Error(), want) {
			t.Errorf("ReadCommand(%q) error = %q, want substring %q", wire, err.Error(), want)
		}
	}
}

func TestParseAcrossBufferBoundary(t *testing.T) {
	// Feed the wire one byte at a time with a tiny reader buffer; the
	// parser must reassemble it without loss or resync.
	wire := "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"
	r := bufio.NewReaderSize(&newByteReader{s: wire}, 2)
	cmd, err := ReadCommand(r)
	if err != nil {
		t.Fatalf("byte-at-a-time parse: %v", err)
	}
	if cmd.Name != "GET" || string(cmd.Args[0]) != "key" {
		t.Fatalf("got %q %v", cmd.Name, cmd.Args)
	}
}

// newByteReader yields one byte per Read to stress buffer boundaries.
type newByteReader struct{ s string }

func (b *newByteReader) Read(p []byte) (int, error) {
	if len(b.s) == 0 {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = b.s[0]
	b.s = b.s[1:]
	return 1, nil
}

func TestParseTwoCommandsSequentially(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n"))
	c1, err := ReadCommand(r)
	if err != nil || c1.Name != "PING" {
		t.Fatalf("first: %v %v", c1, err)
	}
	c2, err := ReadCommand(r)
	if err != nil || c2.Name != "SET" || string(c2.Args[1]) != "b" {
		t.Fatalf("second: %v %v", c2, err)
	}
	if _, err := ReadCommand(r); err == nil {
		t.Fatal("EOF not reported after stream drained")
	}
}

func TestWriters(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteSimple(&buf, "PONG"); err != nil {
		t.Fatal(err)
	}
	_ = WriteError(&buf, NewError("ERR", "nope"))
	_ = WriteInt(&buf, 42)
	_ = WriteBulk(&buf, []byte("hi\r\nthere"))
	_ = WriteNull(&buf)
	_ = WriteArrayHeader(&buf, 2)
	_ = WriteBulkString(&buf, "a")
	_ = WriteNullArray(&buf)
	_ = WriteErrorf(&buf, "WRONGPASS", "bad %s", "pw")
	want := "+PONG\r\n-ERR nope\r\n:42\r\n$9\r\nhi\r\nthere\r\n$-1\r\n*2\r\n$1\r\na\r\n*-1\r\n-WRONGPASS bad pw\r\n"
	if buf.String() != want {
		t.Fatalf("writer output:\n%q\nwant:\n%q", buf.String(), want)
	}
}

func TestBulkLengthAnnouncesPayload(t *testing.T) {
	// A payload containing CRLF must be announced by its length, so a
	// reader never treats inner \r\n as the reply terminator.
	var buf bytes.Buffer
	payload := "a\r\nb"
	if err := WriteBulk(&buf, []byte(payload)); err != nil {
		t.Fatal(err)
	}
	if buf.String() != "$4\r\na\r\nb\r\n" {
		t.Fatalf("bulk framing wrong: %q", buf.String())
	}
}

func TestErrorText(t *testing.T) {
	e := NewError("ERR", "boom")
	if e.Error() != "ERR boom" {
		t.Fatalf("Error() = %q", e.Error())
	}
}
