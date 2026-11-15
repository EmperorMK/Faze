// faze-server is a TCP server for faze that speaks the RESP2 wire
// protocol (the Redis Serialization Protocol), implemented from the
// public protocol spec only. Any language with a Redis client can talk
// to it, plus redis-cli for humans.
//
// It implements a documented subset: the core string commands (GET, SET,
// DEL, EXISTS, MGET, MSET, SETNX, STRLEN, TYPE), keyspace commands
// (KEYS, SCAN, DBSIZE), connection commands (PING, ECHO, AUTH, SELECT,
// CLIENT, HELLO, RESET, QUIT) and server commands (INFO, CONFIG,
// COMMAND), plus the STATS extension. TTLs, hashes, lists, streams and
// pub/sub are not part of faze's model and are rejected with errors,
// never silently ignored.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	faze "gitlab.com/emperormk01/faze"
	"gitlab.com/emperormk01/faze/internal/encrypt"
	"gitlab.com/emperormk01/faze/internal/resp"
)

var version = "0.1.0"

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `faze-server - a TCP server for faze speaking the RESP2 wire protocol

  faze-server --dir DIR [--addr ADDR] [--nosync] [--password PASS]
              [--profile PRESET] [--keyfile FILE | FAZE_MASTER_KEY env]

  Connect with any Redis client: redis-cli works out of the box, and
  every language with a redis client library talks to faze over this
  socket. See README, "TCP server (RESP2)", for the supported command
  subset.
`)
	os.Exit(2)
}

func main() {
	dir := flag.String("dir", "faze-data", "database directory")
	addr := flag.String("addr", "127.0.0.1:6379", "TCP address to listen on")
	nosync := flag.Bool("nosync", false, "skip the per-commit fdatasync (faster, a crash can lose recent commits)")
	profile := flag.String("profile", "", "tuning preset: balanced, hot-reads, bulk-ingest, low-memory (README, Tuning profiles)")
	keyfile := flag.String("keyfile", "", "file holding the encryption key (see README, Encryption at rest)")
	keyenv := flag.String("keyenv", "FAZE_MASTER_KEY", "name of the env var holding the encryption key; pass an empty value to disable the env fallback")
	password := flag.String("password", "", "require AUTH with this password before any data command; empty disables auth")
	flag.Usage = usage
	flag.Parse()

	encCfg, err := loadEncryptionKey(*keyfile, *keyenv)
	fatal(err)

	opts := faze.Options{Dir: *dir, NoSync: *nosync, Encryption: encCfg}
	if *profile != "" {
		fatal(opts.ApplyProfile(faze.Profile(*profile)))
	}
	database, err := faze.Open(opts)
	fatal(err)
	defer database.Close()

	s := &server{
		db:       database,
		password: *password,
		dir:      *dir,
		started:  time.Now(),
	}

	lis, err := net.Listen("tcp", *addr)
	fatal(err)
	fmt.Printf("listening on %s (dir %s)\n", lis.Addr(), *dir)

	done := make(chan os.Signal, 1)
	signal.Notify(done, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-done
		lis.Close()
	}()

	s.Serve(lis)
	fatal(database.Close())
}

// server holds the engine. Every connection runs independently; the
// engine serializes commits.
type server struct {
	db       *faze.DB
	password string
	dir      string
	started  time.Time

	nextConnID atomic.Uint64
}

func (s *server) nextID() uint64 {
	return s.nextConnID.Add(1)
}

// Serve accepts connections until the listener closes, one goroutine per
// connection. Commands on one connection run in order (pipelining
// works); connections are concurrent.
func (s *server) Serve(lis net.Listener) error {
	for {
		conn, err := lis.Accept()
		if err != nil {
			return nil // listener closed: shutdown or test teardown
		}
		go func() {
			defer conn.Close()
			c := &connState{id: s.nextID()}
			s.handle(conn, c)
		}()
	}
}

// connState is per-connection mutable state (auth flag, client name).
type connState struct {
	id     uint64
	authed bool
	name   string
}

// handle runs one connection: read commands, dispatch, write replies,
// flush after each. A protocol error closes the connection: once the
// stream is desynced there is nothing safe to do.
func (s *server) handle(conn net.Conn, c *connState) {
	r := bufio.NewReaderSize(conn, 32*1024)
	w := bufio.NewWriterSize(conn, 32*1024)
	defer w.Flush()
	for {
		cmd, err := resp.ReadCommand(r)
		if err != nil {
			if err == io.EOF {
				return
			}
			_ = resp.WriteErrorf(w, "ERR", "protocol error: %v", err)
			w.Flush()
			return
		}
		keepOpen := s.exec(cmd, w, c)
		if err := w.Flush(); err != nil {
			return
		}
		if !keepOpen {
			return
		}
	}
}

// exec dispatches one command and writes its reply. It returns false
// when the connection should close (QUIT).
func (s *server) exec(cmd *resp.Command, w *bufio.Writer, c *connState) bool {
	name := cmd.Name
	if s.password != "" && !c.authed && !connectTimeCommand(name) {
		return errf(w, "NOAUTH", "authentication required")
	}

	switch name {
	case "PING":
		switch len(cmd.Args) {
		case 0:
			return simple(w, "PONG")
		case 1:
			return bulk(w, cmd.Args[0])
		default:
			return wrongArity(w, "PING")
		}
	case "ECHO":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "ECHO")
		}
		return bulk(w, cmd.Args[0])
	case "QUIT":
		_ = resp.WriteSimple(w, "OK")
		return false
	case "RESET":
		return simple(w, "RESET")
	case "SELECT":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "SELECT")
		}
		if n, err := strconv.Atoi(string(cmd.Args[0])); err != nil || n != 0 {
			return errf(w, "ERR", "faze has a single database; SELECT 0 only")
		}
		return simple(w, "OK")
	case "HELLO":
		if len(cmd.Args) > 1 {
			return wrongArity(w, "HELLO")
		}
		if len(cmd.Args) == 1 {
			if v, err := strconv.Atoi(string(cmd.Args[0])); err != nil || v != 2 {
				return errf(w, "NOPROTO", "unsupported protocol version; faze-server speaks RESP2")
			}
		}
		return hello(w, c)
	case "AUTH":
		// one or two args (user, password); faze has a single password
		if len(cmd.Args) != 1 && len(cmd.Args) != 2 {
			return wrongArity(w, "AUTH")
		}
		pw := string(cmd.Args[len(cmd.Args)-1])
		if s.password == "" {
			return errf(w, "ERR", "no password is configured; start faze-server with --password")
		}
		if pw != s.password {
			return errf(w, "WRONGPASS", "invalid username-password pair")
		}
		c.authed = true
		return simple(w, "OK")
	case "CLIENT":
		return s.clientCommand(cmd, w, c)
	case "CONFIG":
		return s.configCommand(cmd, w)
	case "COMMAND":
		switch {
		case len(cmd.Args) == 0:
			return arrayHeader(w, 0)
		case strings.EqualFold(string(cmd.Args[0]), "COUNT"):
			return intReply(w, commandCount)
		case strings.EqualFold(string(cmd.Args[0]), "DOCS"):
			return arrayHeader(w, 0)
		default:
			return unknown(w, cmd)
		}
	case "INFO":
		return s.info(w)
	case "DBSIZE":
		n, err := s.keyCount()
		if err != nil {
			return engineErr(w, err)
		}
		return intReply(w, n)
	case "GET":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "GET")
		}
		v, err := s.db.Get(cmd.Args[0])
		if isNotFound(err) {
			return null(w)
		}
		if err != nil {
			return engineErr(w, err)
		}
		return bulk(w, v)
	case "SET":
		if len(cmd.Args) < 2 {
			return wrongArity(w, "SET")
		}
		if len(cmd.Args) > 2 {
			return errf(w, "ERR", "faze-server supports SET key value only (no expiry, NX, XX, GET)")
		}
		if err := s.db.Put(cmd.Args[0], cmd.Args[1]); err != nil {
			return engineErr(w, err)
		}
		return simple(w, "OK")
	case "SETNX":
		if len(cmd.Args) != 2 {
			return wrongArity(w, "SETNX")
		}
		exists, err := s.keyExists(cmd.Args[0])
		if err != nil {
			return engineErr(w, err)
		}
		if exists {
			return intReply(w, 0)
		}
		if err := s.db.Put(cmd.Args[0], cmd.Args[1]); err != nil {
			return engineErr(w, err)
		}
		return intReply(w, 1)
	case "MSET":
		if len(cmd.Args) == 0 || len(cmd.Args)%2 != 0 {
			return wrongArity(w, "MSET")
		}
		for i := 0; i < len(cmd.Args); i += 2 {
			if err := s.db.Put(cmd.Args[i], cmd.Args[i+1]); err != nil {
				return engineErr(w, err)
			}
		}
		return simple(w, "OK")
	case "MGET":
		if len(cmd.Args) == 0 {
			return wrongArity(w, "MGET")
		}
		if err := resp.WriteArrayHeader(w, len(cmd.Args)); err != nil {
			return ioErr(w, err)
		}
		for _, k := range cmd.Args {
			v, err := s.db.Get(k)
			switch {
			case err == nil:
				if err := resp.WriteBulk(w, v); err != nil {
					return false
				}
			case isNotFound(err):
				_ = resp.WriteNull(w)
			default:
				return engineErr(w, err)
			}
		}
		return true
	case "DEL", "UNLINK":
		if len(cmd.Args) == 0 {
			return wrongArity(w, name)
		}
		deleted, err := s.deleteKeys(cmd.Args)
		if err != nil {
			return engineErr(w, err)
		}
		return intReply(w, deleted)
	case "EXISTS":
		if len(cmd.Args) == 0 {
			return wrongArity(w, "EXISTS")
		}
		var n int64
		for _, k := range cmd.Args {
			exists, err := s.keyExists(k)
			if err != nil {
				return engineErr(w, err)
			}
			if exists {
				n++
			}
		}
		return intReply(w, n)
	case "TYPE":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "TYPE")
		}
		exists, err := s.keyExists(cmd.Args[0])
		if err != nil {
			return engineErr(w, err)
		}
		if exists {
			return simple(w, "string")
		}
		return simple(w, "none")
	case "STRLEN":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "STRLEN")
		}
		v, err := s.db.Get(cmd.Args[0])
		if isNotFound(err) {
			return intReply(w, 0)
		}
		if err != nil {
			return engineErr(w, err)
		}
		return intReply(w, int64(len(v)))
	case "KEYS":
		if len(cmd.Args) != 1 {
			return wrongArity(w, "KEYS")
		}
		return s.keysReply(w, string(cmd.Args[0]))
	case "SCAN":
		cursor, pat, count, bad := parseScanArgs(cmd.Args)
		if bad != nil {
			return bad(w)
		}
		return s.scanReply(w, cursor, pat, count)
	case "STATS":
		if len(cmd.Args) != 0 {
			return wrongArity(w, "STATS")
		}
		return bulk(w, []byte(s.db.Stats().String()))
	default:
		return unsupported(w, name)
	}
}

// connectTimeCommand lists the commands allowed before AUTH.
func connectTimeCommand(name string) bool {
	switch name {
	case "AUTH", "HELLO", "QUIT", "RESET", "COMMAND", "CONFIG":
		return true
	}
	return false
}

// unsupported replies for anything outside faze's model: errors, never
// silent no-ops, so a client never mistakes a missing feature for a
// successful write.
func unsupported(w *bufio.Writer, name string) bool {
	switch name {
	case "FLUSHDB", "FLUSHALL":
		return errf(w, "ERR", "faze-server does not support %s (destructive keyspace commands are not part of the subset)", name)
	case "EXPIRE", "PEXPIRE", "EXPIREAT", "TTL", "PTTL", "PERSIST", "SETEX", "GETEX", "GETDEL", "INCR", "INCRBY", "DECR", "DECRBY", "APPEND", "GETSET", "SETRANGE", "GETRANGE":
		return errf(w, "ERR", "faze-server does not support %s (keys have no TTL or counters; see README, supported command subset)", name)
	case "SUBSCRIBE", "PSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "PUBLISH":
		return errf(w, "ERR", "faze-server does not support %s (no pub/sub)", name)
	case "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH":
		return errf(w, "ERR", "faze-server does not support %s (each command commits on its own)", name)
	case "HSET", "HGET", "HDEL", "HGETALL", "LPUSH", "RPUSH", "LPOP", "RPOP", "LRANGE", "SADD", "SMEMBERS", "ZADD", "ZRANGE":
		return errf(w, "ERR", "faze-server does not support %s (faze stores flat string keys)", name)
	default:
		return unknown(w, &resp.Command{Name: name})
	}
}

func unknown(w *bufio.Writer, cmd *resp.Command) bool {
	return errf(w, "ERR", "unknown command %q", cmd.Name)
}

func (s *server) clientCommand(cmd *resp.Command, w *bufio.Writer, c *connState) bool {
	if len(cmd.Args) == 0 {
		return wrongArity(w, "CLIENT")
	}
	switch strings.ToUpper(string(cmd.Args[0])) {
	case "ID":
		return intReply(w, int64(c.id))
	case "SETNAME":
		if len(cmd.Args) != 2 || strings.ContainsAny(string(cmd.Args[1]), " \n\r") {
			return errf(w, "ERR", "CLIENT SETNAME must be one token without spaces")
		}
		c.name = string(cmd.Args[1])
		return simple(w, "OK")
	case "GETNAME":
		return bulk(w, []byte(c.name))
	case "INFO":
		return simple(w, fmt.Sprintf("id=%d name=%s", c.id, c.name))
	case "SETINFO", "NO-EVICT", "NO-TOUCH", "UNPAUSE":
		return simple(w, "OK")
	case "LIST":
		return bulk(w, []byte(fmt.Sprintf("id=%d name=%s\n", c.id, c.name)))
	default:
		return errf(w, "ERR", "unknown CLIENT subcommand %q", string(cmd.Args[0]))
	}
}

func (s *server) configCommand(cmd *resp.Command, w *bufio.Writer) bool {
	if len(cmd.Args) == 0 {
		return wrongArity(w, "CONFIG")
	}
	switch strings.ToUpper(string(cmd.Args[0])) {
	case "GET":
		if len(cmd.Args) != 2 {
			return wrongArity(w, "CONFIG GET")
		}
		pat := string(cmd.Args[1])
		params := [][2]string{
			{"maxmemory", "0"},
			{"maxmemory-policy", "noeviction"},
			{"databases", "1"},
			{"save", ""},
			{"appendonly", "no"},
			{"dir", s.dir},
			{"timeout", "0"},
		}
		var matched [][2]string
		for _, p := range params {
			if pat == "*" || globMatch(pat, p[0]) {
				matched = append(matched, p)
			}
		}
		if err := resp.WriteArrayHeader(w, len(matched)*2); err != nil {
			return ioErr(w, err)
		}
		for _, p := range matched {
			_ = resp.WriteBulkString(w, p[0])
			_ = resp.WriteBulkString(w, p[1])
		}
		return true
	case "SET":
		if len(cmd.Args) < 3 {
			return wrongArity(w, "CONFIG SET")
		}
		return simple(w, "OK")
	case "RESETSTAT", "REWRITE":
		return simple(w, "OK")
	default:
		return errf(w, "ERR", "unknown CONFIG subcommand %q", string(cmd.Args[0]))
	}
}

func (s *server) info(w *bufio.Writer) bool {
	var b strings.Builder
	b.WriteString("# Server\r\n")
	fmt.Fprintf(&b, "faze_version:%s\r\n", version)
	fmt.Fprintf(&b, "go_version:%s\r\n", runtime.Version())
	fmt.Fprintf(&b, "redis_compat:resp2\r\n")
	fmt.Fprintf(&b, "process_id:%d\r\n", os.Getpid())
	fmt.Fprintf(&b, "uptime_in_seconds:%d\r\n", int64(time.Since(s.started).Seconds()))
	b.WriteString("# Storage\r\n")
	st := s.db.Stats()
	fmt.Fprintf(&b, "visible_seq:%d\r\n", st.VisibleSeq)
	fmt.Fprintf(&b, "memtable_bytes:%d\r\n", st.MemtableBytes)
	fmt.Fprintf(&b, "wal_bytes:%d\r\n", st.WALBytes)
	for _, l := range st.Levels {
		fmt.Fprintf(&b, "level_%d_files:%d\r\n", l.Level, l.Files)
	}
	return bulk(w, []byte(b.String()))
}

// keyCount counts live keys without reading values; the walk is still
// O(keyspace) per call, noted in the README.
func (s *server) keyCount() (int64, error) {
	it := s.db.NewKeyIterator(nil, nil)
	defer it.Close()
	var n int64
	for it.Next() {
		n++
	}
	return n, it.Err()
}

func (s *server) keyExists(key []byte) (bool, error) {
	_, err := s.db.Get(key)
	if isNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *server) deleteKeys(keys [][]byte) (int64, error) {
	var deleted int64
	for _, k := range keys {
		exists, err := s.keyExists(k)
		if err != nil {
			return deleted, err
		}
		if !exists {
			continue
		}
		if err := s.db.Delete(k); err != nil {
			return deleted, err
		}
		deleted++
	}
	return deleted, nil
}

// keysReply answers KEYS: every live key matching the glob pattern.
func (s *server) keysReply(w *bufio.Writer, pattern string) bool {
	it := s.db.NewKeyIterator(nil, nil)
	defer it.Close()
	var keys []string
	for it.Next() {
		k := string(it.Entry().Key)
		if pattern == "*" || globMatch(pattern, k) {
			keys = append(keys, k)
		}
	}
	if err := it.Err(); err != nil {
		return engineErr(w, err)
	}
	if err := resp.WriteArrayHeader(w, len(keys)); err != nil {
		return ioErr(w, err)
	}
	for _, k := range keys {
		_ = resp.WriteBulkString(w, k)
	}
	return true
}

// scanReply answers SCAN with [nextCursor, [keys...]]. The cursor is
// a numeric offset into the sorted keyspace (redis clients pass cursors
// back verbatim and many parse them as integers, so it stays a number):
// each call walks the keyspace with a key-only iterator from the offset,
// so SCAN memory is O(page), not O(keyspace); the walk itself is still
// O(keyspace) I/O. Like redis's
// own cursor, the offset is approximate under concurrent writes: keys
// inserted before the offset may be skipped, and the guarantee is only
// that a full pass over a stable keyspace sees every key exactly once.
// Documented in the README.
func (s *server) scanReply(w *bufio.Writer, cursor, pattern string, count int) bool {
	it := s.db.NewKeyIterator(nil, nil)
	defer it.Close()
	idx, _ := strconv.Atoi(cursor) // parseScanArgs validated it as an integer
	var page []string
	pos := 0 // keyspace position of the key under consideration
	next := "0"
	for it.Next() {
		if pos < idx {
			pos++
			continue
		}
		key := string(it.Entry().Key)
		if pattern != "*" && pattern != "" && !globMatch(pattern, key) {
			pos++
			continue
		}
		if len(page) >= count {
			next = strconv.Itoa(pos) // the unconsumed key this page would have taken
			break
		}
		page = append(page, key)
		pos++
	}
	if err := it.Err(); err != nil {
		return engineErr(w, err)
	}
	if err := resp.WriteArrayHeader(w, 2); err != nil {
		return ioErr(w, err)
	}
	_ = resp.WriteBulkString(w, next)
	if err := resp.WriteArrayHeader(w, len(page)); err != nil {
		return ioErr(w, err)
	}
	for _, k := range page {
		_ = resp.WriteBulkString(w, k)
	}
	return true
}

// parseScanArgs validates SCAN's cursor and MATCH/COUNT options,
// returning a reply function when the arguments are wrong. Error
// messages are built eagerly: a deferred closure would see the named
// result variables' final (empty) values, not the ones at return time.
func parseScanArgs(args [][]byte) (cursor, pattern string, count int, bad func(*bufio.Writer) bool) {
	if len(args) == 0 {
		return "", "", 0, func(w *bufio.Writer) bool { return wrongArity(w, "SCAN") }
	}
	cur := string(args[0])
	if _, e := strconv.Atoi(cur); e != nil {
		msg := fmt.Sprintf("invalid cursor %q", cur)
		return "", "", 0, func(w *bufio.Writer) bool {
			return errf(w, "ERR", "%s", msg)
		}
	}
	pat, cnt := "*", 10
	i := 1
	for i < len(args) {
		switch strings.ToUpper(string(args[i])) {
		case "MATCH":
			if i+1 >= len(args) {
				return "", "", 0, func(w *bufio.Writer) bool { return wrongArity(w, "SCAN MATCH") }
			}
			pat = string(args[i+1])
			i += 2
		case "COUNT":
			if i+1 >= len(args) {
				return "", "", 0, func(w *bufio.Writer) bool { return wrongArity(w, "SCAN COUNT") }
			}
			n, e := strconv.Atoi(string(args[i+1]))
			if e != nil || n <= 0 {
				return "", "", 0, func(w *bufio.Writer) bool {
					return errf(w, "ERR", "COUNT must be a positive integer")
				}
			}
			cnt = n
			i += 2
		default:
			msg := fmt.Sprintf("unsupported SCAN option %q (faze-server supports MATCH and COUNT)", string(args[i]))
			return "", "", 0, func(w *bufio.Writer) bool {
				return errf(w, "ERR", "%s", msg)
			}
		}
	}
	return cur, pat, cnt, nil
}

func hello(w *bufio.Writer, c *connState) bool {
	if err := resp.WriteArrayHeader(w, 14); err != nil {
		return ioErr(w, err)
	}
	pairs := [][2]string{
		{"server", "faze"},
		{"version", version},
		{"proto", "2"},
		{"id", strconv.FormatUint(c.id, 10)},
		{"mode", "standalone"},
		{"role", "master"},
		{"modules", ""},
	}
	for _, p := range pairs {
		_ = resp.WriteBulkString(w, p[0])
		_ = resp.WriteBulkString(w, p[1])
	}
	return true
}

func isNotFound(err error) bool { return err == faze.ErrNotFound }

func wrongArity(w *bufio.Writer, name string) bool {
	return errf(w, "ERR", "wrong number of arguments for %q", name)
}

func errf(w *bufio.Writer, code, format string, args ...any) bool {
	_ = resp.WriteErrorf(w, code, format, args...)
	return true
}

func simple(w *bufio.Writer, s string) bool { return resp.WriteSimple(w, s) == nil }

func bulk(w *bufio.Writer, b []byte) bool { return resp.WriteBulk(w, b) == nil }

func null(w *bufio.Writer) bool { return resp.WriteNull(w) == nil }

func intReply(w *bufio.Writer, n int64) bool { return resp.WriteInt(w, n) == nil }

func arrayHeader(w *bufio.Writer, n int) bool { return resp.WriteArrayHeader(w, n) == nil }

func ioErr(w *bufio.Writer, err error) bool {
	_ = resp.WriteErrorf(w, "ERR", "write failed: %v", err)
	return false
}

// engineErr turns an engine error into an error reply.
func engineErr(w *bufio.Writer, err error) bool {
	if err == faze.ErrLocked {
		return errf(w, "ERR", "data directory locked by another process")
	}
	return errf(w, "ERR", "%v", err)
}

// commandCount is the size of the dispatch table; COMMAND COUNT reports
// it.
const commandCount = 25

// globMatch matches a redis-style glob pattern against a key: *
// wildcards, ? single chars, [class] ranges, backslash escapes. Written
// for faze; not a copy of any implementation.
func globMatch(pattern, key string) bool {
	px, kx := 0, 0
	starP, starK := -1, -1
	for kx < len(key) {
		if px < len(pattern) {
			switch pattern[px] {
			case '*':
				starP, starK = px, kx
				px++
				continue
			case '?':
				px++
				kx++
				continue
			case '[':
				if end := classEnd(pattern, px); end > 0 {
					if classContains(pattern[px+1:end], key[kx]) {
						px, kx = end+1, kx+1
						continue
					}
				}
			case '\\':
				if px+1 < len(pattern) && pattern[px+1] == key[kx] {
					px += 2
					kx++
					continue
				}
			default:
				if pattern[px] == key[kx] {
					px++
					kx++
					continue
				}
			}
		}
		if starP >= 0 {
			starK++
			px, kx = starP+1, starK
			continue
		}
		return false
	}
	for px < len(pattern) && pattern[px] == '*' {
		px++
	}
	return px == len(pattern)
}

// classEnd returns the index of the closing ']' of a character class
// starting at open (the index of '['), or -1 when unterminated.
func classEnd(pattern string, open int) int {
	i := open + 1
	if i < len(pattern) && (pattern[i] == '^' || pattern[i] == '!') {
		i++
	}
	if i < len(pattern) && pattern[i] == ']' {
		i++ // a ']' first in the class is literal
	}
	for i < len(pattern) && pattern[i] != ']' {
		i++
	}
	if i == len(pattern) {
		return -1
	}
	return i
}

// classContains reports whether the class body (between the brackets)
// matches c. A leading ^ or ! negates the class.
func classContains(body string, c byte) bool {
	neg := false
	if len(body) > 0 && (body[0] == '^' || body[0] == '!') {
		neg = true
		body = body[1:]
	}
	matched := false
	for i := 0; i < len(body); i++ {
		switch {
		case i+2 < len(body) && body[i+1] == '-':
			if body[i] <= c && c <= body[i+2] {
				matched = true
			}
			i += 2
		case body[i] == c:
			matched = true
		}
	}
	return matched != neg
}

// loadEncryptionKey resolves the master key from -keyfile or an
// environment variable, same semantics as the faze CLI.
func loadEncryptionKey(path, envName string) (*encrypt.Config, error) {
	var material []byte
	switch {
	case path != "":
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("keyfile: %w", err)
		}
		if len(b) == 32 {
			material = b
		} else {
			material = []byte(strings.TrimSpace(string(b)))
		}
	default:
		if env := os.Getenv(envName); env != "" {
			material = []byte(env)
		}
	}
	if material == nil {
		return nil, nil
	}
	cfg, err := encrypt.NewConfig(material)
	if err != nil {
		return nil, fmt.Errorf("encryption key: %w", err)
	}
	return cfg, nil
}
