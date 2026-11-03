package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	faze "gitlab.com/emperormk01/faze"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

// testServer is a running in-process server.
type testServer struct {
	addr string
	svr  *server
	lis  net.Listener
	dir  string
}

// startServer opens a db in a temp dir and serves it on 127.0.0.1:0.
func startServer(t *testing.T, password string, opts faze.Options) *testServer {
	t.Helper()
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	database, err := faze.Open(opts)
	if err != nil {
		t.Fatalf("faze.Open: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &server{db: database, password: password, dir: opts.Dir, started: time.Now()}
	go s.Serve(lis)
	ts := &testServer{addr: lis.Addr().String(), svr: s, lis: lis, dir: opts.Dir}
	t.Cleanup(func() {
		lis.Close()
		database.Close()
	})
	return ts
}

// client is a tiny raw RESP client used by the tests.
type client struct {
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, ts *testServer) *client {
	t.Helper()
	c, err := net.Dial("tcp", ts.addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return &client{c: c, r: bufio.NewReader(c)}
}

// call sends one command as a RESP array and reads one reply.
func (cl *client) call(t *testing.T, args ...string) any {
	t.Helper()
	fmt.Fprintf(cl.c, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(cl.c, "$%d\r\n%s\r\n", len(a), a)
	}
	return cl.readReply(t)
}

func (cl *client) readReply(t *testing.T) any {
	t.Helper()
	line, err := cl.r.ReadString('\n')
	if err != nil {
		t.Fatalf("read reply: %v", err)
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	if line == "" {
		t.Fatal("empty reply line")
	}
	switch line[0] {
	case '+':
		return line[1:]
	case '-':
		return fmt.Errorf("%s", line[1:])
	case ':':
		n, err := strconv.ParseInt(line[1:], 10, 64)
		if err != nil {
			t.Fatalf("bad integer reply %q: %v", line, err)
		}
		return n
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			t.Fatalf("bad bulk header %q: %v", line, err)
		}
		if n < 0 {
			return nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(cl.r, buf); err != nil {
			t.Fatalf("short bulk: %v", err)
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			t.Fatal("bulk reply not CRLF-terminated")
		}
		return buf[:n]
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			t.Fatalf("bad array header %q: %v", line, err)
		}
		if n < 0 {
			return nil
		}
		out := make([]any, n)
		for i := range out {
			out[i] = cl.readReply(t)
		}
		return out
	default:
		t.Fatalf("unknown reply type %q", line)
		return nil
	}
}

func str(t *testing.T, v any) string {
	t.Helper()
	b, ok := v.([]byte)
	if !ok {
		t.Fatalf("expected bulk string, got %T %v", v, v)
	}
	return string(b)
}

func intVal(t *testing.T, v any) int64 {
	t.Helper()
	n, ok := v.(int64)
	if !ok {
		t.Fatalf("expected integer, got %T %v", v, v)
	}
	return n
}

func okVal(t *testing.T, v any) string {
	t.Helper()
	s, ok := v.(string)
	if !ok {
		t.Fatalf("expected simple string, got %T %v", v, v)
	}
	return s
}

func errStr(v any) string {
	if e, ok := v.(error); ok {
		return e.Error()
	}
	return ""
}

func TestPingEchoHello(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if got := okVal(t, cl.call(t, "PING")); got != "PONG" {
		t.Fatalf("PING = %q", got)
	}
	if got := str(t, cl.call(t, "PING", "hello")); got != "hello" {
		t.Fatalf("PING msg = %q", got)
	}
	if got := str(t, cl.call(t, "ECHO", "abc")); got != "abc" {
		t.Fatalf("ECHO = %q", got)
	}
	hello := cl.call(t, "HELLO")
	arr, ok := hello.([]any)
	if !ok || len(arr) != 14 {
		t.Fatalf("HELLO reply shape: %v", hello)
	}
	if str(t, arr[1]) != "faze" {
		t.Fatalf("HELLO server = %q", str(t, arr[1]))
	}
	if got := okVal(t, cl.call(t, "SELECT", "0")); got != "OK" {
		t.Fatalf("SELECT 0 = %q", got)
	}
	if e := errStr(cl.call(t, "SELECT", "5")); !strings.Contains(e, "single database") {
		t.Fatalf("SELECT 5 error = %q", e)
	}
	if e := errStr(cl.call(t, "HELLO", "3")); !strings.Contains(e, "NOPROTO") {
		t.Fatalf("HELLO 3 error = %q", e)
	}
}

func TestSetGetRoundTripBinary(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if got := okVal(t, cl.call(t, "SET", "k1", "v1")); got != "OK" {
		t.Fatalf("SET = %q", got)
	}
	if got := str(t, cl.call(t, "GET", "k1")); got != "v1" {
		t.Fatalf("GET = %q", got)
	}
	// binary value with embedded CRLF and NUL survives the wire
	payload := "line1\r\nline2\x00tail"
	if got := okVal(t, cl.call(t, "SET", "bin", payload)); got != "OK" {
		t.Fatalf("SET bin = %q", got)
	}
	if got := str(t, cl.call(t, "GET", "bin")); got != payload {
		t.Fatalf("binary GET = %q, want %q", got, payload)
	}
	// missing key is a null bulk, not an error
	if v := cl.call(t, "GET", "nope"); v != nil {
		t.Fatalf("GET missing = %v, want null", v)
	}
	// overwrite
	cl.call(t, "SET", "k1", "v2")
	if got := str(t, cl.call(t, "GET", "k1")); got != "v2" {
		t.Fatalf("overwritten GET = %q", got)
	}
}

func TestSetRejectsOptions(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if e := errStr(cl.call(t, "SET", "k", "v", "EX", "10")); !strings.Contains(e, "SET key value only") {
		t.Fatalf("SET EX error = %q", e)
	}
	if e := errStr(cl.call(t, "TTL", "k")); !strings.Contains(e, "does not support TTL") {
		t.Fatalf("TTL error = %q", e)
	}
	if e := errStr(cl.call(t, "HSET", "h", "f", "v")); !strings.Contains(e, "does not support HSET") {
		t.Fatalf("HSET error = %q", e)
	}
	if e := errStr(cl.call(t, "MULTI")); !strings.Contains(e, "does not support MULTI") {
		t.Fatalf("MULTI error = %q", e)
	}
}

func TestDeleteExistsTypeStrlen(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	cl.call(t, "SET", "a", "12345")
	cl.call(t, "SET", "b", "x")
	if n := intVal(t, cl.call(t, "STRLEN", "a")); n != 5 {
		t.Fatalf("STRLEN = %d, want 5", n)
	}
	if n := intVal(t, cl.call(t, "STRLEN", "zz")); n != 0 {
		t.Fatalf("STRLEN missing = %d, want 0", n)
	}
	if n := intVal(t, cl.call(t, "DEL", "a", "zz")); n != 1 {
		t.Fatalf("DEL a zz = %d, want 1", n)
	}
	if n := intVal(t, cl.call(t, "DEL", "a")); n != 0 {
		t.Fatalf("DEL deleted key = %d, want 0", n)
	}
	if n := intVal(t, cl.call(t, "EXISTS", "b", "zz", "b")); n != 2 {
		t.Fatalf("EXISTS = %d, want 2", n)
	}
	if got := okVal(t, cl.call(t, "TYPE", "b")); got != "string" {
		t.Fatalf("TYPE = %q", got)
	}
	if got := okVal(t, cl.call(t, "TYPE", "zz")); got != "none" {
		t.Fatalf("TYPE missing = %q", got)
	}
}

func TestMSetMGet(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if got := okVal(t, cl.call(t, "MSET", "m1", "v1", "m2", "v2")); got != "OK" {
		t.Fatalf("MSET = %q", got)
	}
	arr := cl.call(t, "MGET", "m1", "nope", "m2").([]any)
	if str(t, arr[0]) != "v1" || arr[1] != nil || str(t, arr[2]) != "v2" {
		t.Fatalf("MGET = %v", arr)
	}
	if e := errStr(cl.call(t, "MSET", "x")); !strings.Contains(e, "wrong number of arguments") {
		t.Fatalf("odd MSET error = %q", e)
	}
}

func TestSetNx(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if n := intVal(t, cl.call(t, "SETNX", "n", "1")); n != 1 {
		t.Fatalf("first SETNX = %d, want 1", n)
	}
	if n := intVal(t, cl.call(t, "SETNX", "n", "2")); n != 0 {
		t.Fatalf("second SETNX = %d, want 0", n)
	}
	if got := str(t, cl.call(t, "GET", "n")); got != "1" {
		t.Fatalf("value after SETNX = %q", got)
	}
}

func TestKeysScanAndGlob(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("user:%02d", i)
		cl.call(t, "SET", name, "x")
	}
	cl.call(t, "SET", "other", "x")

	keys := cl.call(t, "KEYS", "user:*").([]any)
	if len(keys) != 12 {
		t.Fatalf("KEYS user:* = %d keys, want 12", len(keys))
	}
	all := cl.call(t, "KEYS", "*").([]any)
	if len(all) != 13 {
		t.Fatalf("KEYS * = %d keys, want 13", len(all))
	}
	// an unterminated class matches nothing and does not crash
	if got := len(cl.call(t, "KEYS", "[no-close").([]any)); got != 0 {
		t.Fatalf("KEYS unterminated class matched %d keys, want 0", got)
	}

	// SCAN pages through the whole keyspace with a cursor
	var seen []any
	cursor := "0"
	pages := 0
	for {
		raw := cl.call(t, "SCAN", cursor, "COUNT", "5")
		rep, ok := raw.([]any)
		if !ok {
			t.Fatalf("SCAN cursor %q returned error: %v", cursor, raw)
		}
		cursor = str(t, rep[0])
		page := rep[1].([]any)
		seen = append(seen, page...)
		pages++
		if cursor == "0" {
			break
		}
		if pages > 20 {
			t.Fatal("SCAN cursor never terminated")
		}
	}
	if len(seen) != 13 {
		t.Fatalf("SCAN saw %d keys, want 13", len(seen))
	}
	if pages != 3 {
		t.Fatalf("SCAN took %d pages at COUNT 5 over 13 keys, want 3", pages)
	}
	rep := cl.call(t, "SCAN", "0", "MATCH", "user:*", "COUNT", "100").([]any)
	if got := len(rep[1].([]any)); got != 12 {
		t.Fatalf("SCAN MATCH got %d, want 12", got)
	}
	if e := errStr(cl.call(t, "SCAN", "abc")); !strings.Contains(e, "invalid cursor") {
		t.Fatalf("SCAN bad cursor error = %q", e)
	}
	if e := errStr(cl.call(t, "SCAN", "0", "TYPE", "string")); !strings.Contains(e, "unsupported SCAN option") {
		t.Fatalf("SCAN TYPE error = %q", e)
	}
}

func TestDbsizeInfoStats(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if n := intVal(t, cl.call(t, "DBSIZE")); n != 0 {
		t.Fatalf("empty DBSIZE = %d", n)
	}
	cl.call(t, "SET", "x", "1")
	cl.call(t, "SET", "y", "1")
	if n := intVal(t, cl.call(t, "DBSIZE")); n != 2 {
		t.Fatalf("DBSIZE = %d, want 2", n)
	}
	info := str(t, cl.call(t, "INFO"))
	if !strings.Contains(info, "faze_version:") || !strings.Contains(info, "# Storage") {
		t.Fatalf("INFO missing sections: %.80s", info)
	}
	stats := str(t, cl.call(t, "STATS"))
	if !strings.Contains(stats, "visible_seq=") {
		t.Fatalf("STATS = %.40s", stats)
	}
}

func TestUnknownCommand(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	if e := errStr(cl.call(t, "NOSUCH")); !strings.Contains(e, "unknown command") {
		t.Fatalf("unknown command error = %q", e)
	}
	if e := errStr(cl.call(t, "GET")); !strings.Contains(e, "wrong number of arguments") {
		t.Fatalf("arity error = %q", e)
	}
}

func TestAuthRequiredAndWorking(t *testing.T) {
	ts := startServer(t, "sekret", faze.Options{})
	cl := dial(t, ts)
	if e := errStr(cl.call(t, "SET", "k", "v")); !strings.Contains(e, "NOAUTH") {
		t.Fatalf("unauthed SET error = %q", e)
	}
	if e := errStr(cl.call(t, "AUTH", "wrong")); !strings.Contains(e, "WRONGPASS") {
		t.Fatalf("bad AUTH error = %q", e)
	}
	if got := okVal(t, cl.call(t, "AUTH", "sekret")); got != "OK" {
		t.Fatalf("AUTH = %q", got)
	}
	if got := okVal(t, cl.call(t, "SET", "k", "v")); got != "OK" {
		t.Fatalf("SET after AUTH = %q", got)
	}
	// an authless server refuses AUTH
	ts2 := startServer(t, "", faze.Options{})
	cl2 := dial(t, ts2)
	if e := errStr(cl2.call(t, "AUTH", "x")); !strings.Contains(e, "no password is configured") {
		t.Fatalf("AUTH on open server = %q", e)
	}
}

func TestInlineCommand(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	fmt.Fprint(cl.c, "PING\r\n")
	if got := okVal(t, cl.readReply(t)); got != "PONG" {
		t.Fatalf("inline PING = %q", got)
	}
}

func TestPipelining(t *testing.T) {
	ts := startServer(t, "", faze.Options{})
	cl := dial(t, ts)
	// three commands in one write; replies come back in order
	fmt.Fprint(cl.c, "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"+
		"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n"+
		"*2\r\n$3\r\nGET\r\n$1\r\na\r\n")
	if got := okVal(t, cl.readReply(t)); got != "OK" {
		t.Fatalf("pipe 1 = %q", got)
	}
	if got := okVal(t, cl.readReply(t)); got != "OK" {
		t.Fatalf("pipe 2 = %q", got)
	}
	if got := str(t, cl.readReply(t)); got != "1" {
		t.Fatalf("pipe 3 = %q", got)
	}
}

func TestConcurrentConnections(t *testing.T) {
	ts := startServer(t, "", faze.Options{NoSync: true})
	const writers = 8
	const perWriter = 50
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c, err := net.Dial("tcp", ts.addr)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			cl := &client{c: c, r: bufio.NewReader(c)}
			for i := 0; i < perWriter; i++ {
				key := fmt.Sprintf("w%d:%03d", id, i)
				val := strconv.Itoa(i)
				if _, err := fmt.Fprintf(c, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val); err != nil {
					errs <- err
					return
				}
				if got := cl.readReply(t); got != "OK" {
					errs <- fmt.Errorf("SET %s: %v", key, got)
					return
				}
				if v := cl.call(t, "GET", key); v == nil {
					errs <- fmt.Errorf("GET %s: missing", key)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	if n := intVal(t, dial(t, ts).call(t, "DBSIZE")); n != writers*perWriter {
		t.Fatalf("DBSIZE after concurrent writes = %d, want %d", n, writers*perWriter)
	}
}

func TestEncryptedServerRoundTrip(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(keyPath, []byte("correct horse battery staple"), 0o600); err != nil {
		t.Fatal(err)
	}
	ts := startServer(t, "", faze.Options{Dir: dir, Encryption: encryptConfigFor(t, keyPath)})
	cl := dial(t, ts)
	cl.call(t, "SET", "secret", "sealed")
	if got := str(t, cl.call(t, "GET", "secret")); got != "sealed" {
		t.Fatalf("encrypted GET = %q", got)
	}
	// reopening the same dir without the key must fail
	if _, err := faze.Open(faze.Options{Dir: dir}); err == nil {
		t.Fatal("opened encrypted db without a key")
	}
}

func TestSubprocessServerEndToEnd(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "faze-server")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Env = append(os.Environ(), "PATH=/tmp/go/bin:"+os.Getenv("PATH"), "GOMODCACHE=/workspace/go/pkg/mod")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	dir := t.TempDir()
	cmd := exec.Command(bin, "--dir", dir, "--addr", "127.0.0.1:0", "--nosync")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cmd.Process.Kill()
		cmd.Wait()
	}()

	// wait for the "listening on" line and parse the real port
	lineCh := make(chan string, 1)
	go func() {
		r := bufio.NewReader(stdout)
		l, _ := r.ReadString('\n')
		lineCh <- l
	}()
	var addr string
	select {
	case l := <-lineCh:
		idx := strings.Index(l, "listening on ")
		if idx < 0 {
			t.Fatalf("no listen line: %q", l)
		}
		addr = strings.Fields(l[idx+len("listening on "):])[0]
	case <-time.After(10 * time.Second):
		t.Fatal("server did not print its listen line")
	}

	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	cl := &client{c: c, r: bufio.NewReader(c)}
	if got := okVal(t, cl.call(t, "SET", "sp", "survives")); got != "OK" {
		t.Fatalf("subprocess SET = %q", got)
	}
	if got := str(t, cl.call(t, "GET", "sp")); got != "survives" {
		t.Fatalf("subprocess GET = %q", got)
	}
	c.Close()

	// graceful shutdown on SIGTERM: the process exits cleanly
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SIGTERM exit: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server did not exit on SIGTERM")
	}
	// and the data is still there on reopen
	reopened, err := faze.Open(faze.Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	v, err := reopened.Get([]byte("sp"))
	if err != nil || string(v) != "survives" {
		t.Fatalf("value after restart = %q, %v", v, err)
	}
}

func TestGlobMatch(t *testing.T) {
	cases := []struct {
		pat, key string
		want     bool
	}{
		{"*", "anything", true},
		{"*", "", true},
		{"user:*", "user:42", true},
		{"user:*", "admin:42", false},
		{"h?llo", "hello", true},
		{"h?llo", "heello", false},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[a-c]llo", "hbllo", true},
		{"h[a-c]llo", "hdllo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{`h\?llo`, "h?llo", true},
		{`h\?llo`, "hallo", false},
		{"a*b*c", "aXbYc", true},
		{"a*b*c", "aXbYd", false},
		{"a*", "a", true},
		{"a**", "a", true},
		{"[", "a", false}, // unterminated class matches nothing, no panic
	}
	for _, c := range cases {
		if got := globMatch(c.pat, c.key); got != c.want {
			t.Errorf("globMatch(%q, %q) = %v, want %v", c.pat, c.key, got, c.want)
		}
	}
}

// encryptConfigFor loads the same keyfile format the CLI accepts.
func encryptConfigFor(t *testing.T, path string) *encrypt.Config {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := encrypt.NewConfig([]byte(strings.TrimSpace(string(b))))
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	return cfg
}
