package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	faze "gitlab.com/emperormk01/faze"
	"gitlab.com/emperormk01/faze/internal/query"
)

func goutil() string {
	if p, err := exec.LookPath("go"); err == nil {
		return p
	}
	return filepath.Join(runtime.GOROOT(), "bin", "go")
}

// --- helpers ---

// toolRes is the normalized shape of a text() / fail() result.
type toolRes struct {
	IsError bool
	Text    string
}

// parse normalizes a tool result through json, so helper types inside the
// server code ([]map[string]any) do not leak into the assertions.
func parse(t *testing.T, res map[string]any) toolRes {
	t.Helper()
	if res == nil {
		t.Fatal("nil result")
	}
	raw, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var wrap struct {
		IsError bool `json:"isError"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &wrap); err != nil {
		t.Fatalf("bad result envelope: %v", err)
	}
	if len(wrap.Content) == 0 || wrap.Content[0].Type != "text" {
		t.Fatalf("no text content: %v", res)
	}
	return toolRes{IsError: wrap.IsError, Text: wrap.Content[0].Text}
}

// unwrap pulls the JSON payload out of a successful text() result.
func unwrap(t *testing.T, res map[string]any) map[string]any {
	t.Helper()
	tr := parse(t, res)
	if tr.IsError {
		t.Fatalf("unexpected tool failure: %s", tr.Text)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(tr.Text), &out); err != nil {
		t.Fatalf("payload not json: %v (%s)", err, tr.Text)
	}
	return out
}

// --- in-process unit tests ---

func TestToBytes(t *testing.T) {
	b, err := toBytes("plain")
	if err != nil || string(b) != "plain" {
		t.Fatalf("string: %v %v", b, err)
	}
	b, err = toBytes(map[string]any{"b64": base64.StdEncoding.EncodeToString([]byte("ab"))})
	if err != nil || string(b) != "ab" {
		t.Fatalf("b64: %v %v", b, err)
	}
	if _, err := toBytes(map[string]any{"b64": "!!not-b64!!"}); err == nil {
		t.Fatal("invalid b64 accepted")
	}
	if _, err := toBytes(3.14); err == nil {
		t.Fatal("number accepted")
	}
	if _, err := toBytes(nil); err == nil {
		t.Fatal("nil accepted")
	}
}

func TestB64able(t *testing.T) {
	if got := b64able([]byte("héllo")); got["v"] != "héllo" || got["v_b64"] != nil {
		t.Fatalf("utf8: %v", got)
	}
	b := []byte{0xff, 0xfe}
	got := b64able(b)
	if got["v_b64"] != base64.StdEncoding.EncodeToString(b) || got["v"] != nil {
		t.Fatalf("binary: %v", got)
	}
}

func TestFailMarksIsError(t *testing.T) {
	tr := parse(t, fail("boom %d", 7))
	if !tr.IsError || !strings.Contains(tr.Text, "boom 7") {
		t.Fatalf("fail result: %+v", tr)
	}
}

func TestToolsList(t *testing.T) {
	defs := tools()
	want := map[string]bool{"put": false, "get": false, "delete": false, "scan": false,
		"stats": false, "verify": false, "insert": false, "query": false}
	if len(defs) != len(want) {
		t.Fatalf("got %d tools, want %d", len(defs), len(want))
	}
	for _, d := range defs {
		if _, ok := want[d.Name]; !ok {
			t.Fatalf("unexpected tool %q", d.Name)
		}
		want[d.Name] = true
		if d.Description == "" {
			t.Fatalf("tool %q has no description", d.Name)
		}
		if d.InputSchema["type"] != "object" {
			t.Fatalf("tool %q schema type: %v", d.Name, d.InputSchema["type"])
		}
	}
	for name, seen := range want {
		if !seen {
			t.Fatalf("tool %q missing", name)
		}
	}
}

func TestParseSchema(t *testing.T) {
	if _, _, err := parseSchema(map[string]any{}); err == nil ||
		!strings.Contains(err.Error(), "table") {
		t.Fatalf("missing table: %v", err)
	}
	sm := map[string]any{"table": "t"}
	if _, _, err := parseSchema(map[string]any{"schema": sm}); err == nil ||
		!strings.Contains(err.Error(), "fields") {
		t.Fatalf("empty fields: %v", err)
	}
	bad := map[string]any{"schema": map[string]any{"table": "t", "fields": []any{
		map[string]any{"name": "a", "type": "float128"}}}}
	if _, _, err := parseSchema(bad); err == nil ||
		!strings.Contains(err.Error(), "unknown field type") {
		t.Fatalf("unknown type: %v", err)
	}
	ok := map[string]any{"schema": map[string]any{"table": "users", "fields": []any{
		map[string]any{"name": "name", "type": "string", "in_key": true},
		map[string]any{"name": "age", "type": "uint64"}}}}
	sch, _, err := parseSchema(ok)
	if err != nil {
		t.Fatalf("valid schema: %v", err)
	}
	if sch.Table != "users" || len(sch.Fields) != 2 ||
		sch.Fields[0].Type != query.String || sch.Fields[0].InKey != true ||
		sch.Fields[1].Type != query.Uint64 {
		t.Fatalf("schema fields wrong: %+v", sch)
	}
}

func TestCoerce(t *testing.T) {
	sch := query.Schema{Table: "t", Fields: []query.Field{
		{Name: "u", Type: query.Uint64},
		{Name: "i", Type: query.Int64},
		{Name: "s", Type: query.String},
		{Name: "b", Type: query.Bytes},
	}}
	if v, err := coerce(sch, "u", float64(5)); err != nil || v != uint64(5) {
		t.Fatalf("uint64 float: %v %v", v, err)
	}
	if v, err := coerce(sch, "u", "42"); err != nil || v != uint64(42) {
		t.Fatalf("uint64 string: %v %v", v, err)
	}
	if _, err := coerce(sch, "u", float64(-1)); err == nil {
		t.Fatal("negative uint64 accepted")
	}
	if v, err := coerce(sch, "i", float64(-3)); err != nil || v != int64(-3) {
		t.Fatalf("int64: %v %v", v, err)
	}
	if v, err := coerce(sch, "s", float64(1.5)); err != nil || v != "1.5" {
		t.Fatalf("string from number: %v %v", v, err)
	}
	if v, err := coerce(sch, "b", map[string]any{"b64": base64.StdEncoding.EncodeToString([]byte("x"))}); err != nil || string(v.([]byte)) != "x" {
		t.Fatalf("bytes: %v %v", v, err)
	}
	if _, err := coerce(sch, "nope", 1); err == nil {
		t.Fatal("unknown field accepted")
	}
	if _, err := coerce(sch, "u", "abc"); err == nil {
		t.Fatal("bad uint64 string accepted")
	}
}

// --- in-process tool tests ---

func testOpen(t *testing.T) (func() (*faze.DB, error), string) {
	t.Helper()
	dir := t.TempDir()
	d, err := faze.Open(faze.Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { d.Close() })
	return func() (*faze.DB, error) { return d, nil }, dir
}

func call(t *testing.T, open func() (*faze.DB, error), name string, args map[string]any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return callTool(open, name, raw)
}

func TestCallToolPutGetDeleteScan(t *testing.T) {
	open, _ := testOpen(t)

	got := unwrap(t, call(t, open, "put", map[string]any{"key": "k1", "value": "v1"}))
	if got["ok"] != true {
		t.Fatalf("put: %v", got)
	}
	got = unwrap(t, call(t, open, "get", map[string]any{"key": "k1"}))
	if got["found"] != true || got["value"].(map[string]any)["v"] != "v1" {
		t.Fatalf("get: %v", got)
	}
	got = unwrap(t, call(t, open, "get", map[string]any{"key": "missing"}))
	if got["found"] != false {
		t.Fatalf("get missing: %v", got)
	}

	unwrap(t, call(t, open, "put", map[string]any{"key": "k2", "value": "v2"}))
	got = unwrap(t, call(t, open, "scan", map[string]any{"start": "k", "end": "l"}))
	if got["count"] != float64(2) {
		t.Fatalf("scan count: %v", got)
	}
	got = unwrap(t, call(t, open, "scan", map[string]any{"start": "k", "end": "l", "limit": float64(1)}))
	if got["count"] != float64(1) {
		t.Fatalf("scan limit: %v", got)
	}

	got = unwrap(t, call(t, open, "delete", map[string]any{"key": "k1"}))
	if got["ok"] != true {
		t.Fatalf("delete: %v", got)
	}
	got = unwrap(t, call(t, open, "get", map[string]any{"key": "k1"}))
	if got["found"] != false {
		t.Fatalf("get after delete: %v", got)
	}
}

func TestCallToolBinaryRoundTrip(t *testing.T) {
	open, _ := testOpen(t)
	val := []byte{0xff, 0xfe, 0x00}
	unwrap(t, call(t, open, "put", map[string]any{
		"key":   map[string]any{"b64": base64.StdEncoding.EncodeToString([]byte{0x00, 0x01, 0x02})},
		"value": map[string]any{"b64": base64.StdEncoding.EncodeToString(val)},
	}))
	got := unwrap(t, call(t, open, "get", map[string]any{
		"key": map[string]any{"b64": base64.StdEncoding.EncodeToString([]byte{0x00, 0x01, 0x02})}}))
	v := got["value"].(map[string]any)["v_b64"].(string)
	decoded, err := base64.StdEncoding.DecodeString(v)
	if err != nil || !bytes.Equal(decoded, val) {
		t.Fatalf("binary value round trip: %q %v", v, err)
	}
}

func TestCallToolStatsAndErrors(t *testing.T) {
	open, _ := testOpen(t)
	unwrap(t, call(t, open, "put", map[string]any{"key": "k", "value": "v"}))

	got := unwrap(t, call(t, open, "stats", map[string]any{}))
	if got["levels"] == nil || got["wal_bytes"] == nil ||
		got["memtable_bytes"] == nil || got["visible_seq"] == nil {
		t.Fatalf("stats shape: %v", got)
	}

	res := callTool(open, "nosuchtool", []byte("{}"))
	tr := parse(t, res)
	if !tr.IsError || !strings.Contains(tr.Text, "unknown tool") {
		t.Fatalf("unknown tool: %v", res)
	}
	res = callTool(open, "get", []byte("not json"))
	tr = parse(t, res)
	if !tr.IsError || !strings.Contains(tr.Text, "bad arguments") {
		t.Fatalf("bad args: %v", res)
	}
	res = call(t, open, "put", map[string]any{"key": "k", "value": float64(3)})
	if res["isError"] != true {
		t.Fatalf("bad byte arg accepted: %v", res)
	}
}

func TestCallToolInsertAndQuery(t *testing.T) {
	open, _ := testOpen(t)
	schema := map[string]any{"table": "users", "fields": []any{
		map[string]any{"name": "name", "type": "string", "in_key": true},
		map[string]any{"name": "age", "type": "uint64"}}}

	got := unwrap(t, call(t, open, "insert", map[string]any{
		"schema": schema, "rows": []any{
			map[string]any{"name": "alice", "age": float64(30)},
			map[string]any{"name": "bob", "age": float64(20)}}}))
	if got["ok"] != true || got["written"] != float64(2) {
		t.Fatalf("insert: %v", got)
	}

	got = unwrap(t, call(t, open, "query", map[string]any{
		"schema": schema, "predicates": []any{
			map[string]any{"field": "age", "op": "ge", "value": float64(30)}}}))
	if got["count"] != float64(1) || len(got["rows"].([]any)) != 1 {
		t.Fatalf("query: %v", got)
	}
	row := got["rows"].([]any)[0].(map[string]any)
	if row["name"] != "alice" || row["age"] != float64(30) {
		t.Fatalf("query row: %v", row)
	}

	// insert with a missing field fails cleanly
	res := call(t, open, "insert", map[string]any{
		"schema": schema, "rows": []any{map[string]any{"name": "carol"}}})
	tr := parse(t, res)
	if !tr.IsError || !strings.Contains(tr.Text, "missing field") {
		t.Fatalf("missing field: %v", res)
	}
	// unknown op fails
	res = call(t, open, "query", map[string]any{
		"schema": schema, "predicates": []any{
			map[string]any{"field": "age", "op": "between", "value": float64(1)}}})
	tr = parse(t, res)
	if !tr.IsError || !strings.Contains(tr.Text, "unknown op") {
		t.Fatalf("unknown op: %v", res)
	}
}

func TestCallToolVerifyOffline(t *testing.T) {
	open, dir := testOpen(t)
	unwrap(t, call(t, open, "put", map[string]any{"key": "k", "value": "v"}))

	// close first: verify is an offline check
	// (the cleanup will close again; Close is idempotent through ErrClosed handling)
	oldDir, oldCfg := dataDir, encCfg
	dataDir, encCfg = dir, nil
	defer func() { dataDir, encCfg = oldDir, oldCfg }()

	if err := dclose(open); err != nil {
		t.Fatalf("close: %v", err)
	}
	got := unwrap(t, callTool(open, "verify", []byte("{}")))
	if got["ok"] != true || got["bad"] != float64(0) {
		t.Fatalf("verify: %v", got)
	}
}

func dclose(open func() (*faze.DB, error)) error {
	d, err := open()
	if err != nil {
		return err
	}
	return d.Close()
}

// --- subprocess protocol test ---

func TestMCPServerProtocol(t *testing.T) {
	exe := filepath.Join(t.TempDir(), "faze-mcp")
	cmd := exec.Command(goutil(), "build", "-o", exe, ".")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("build faze-mcp: %v: %s", err, errOut.String())
	}

	dir := t.TempDir()
	enc := func(id int, method string, params string) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"%s"%s}`, id, method, params)
	}
	input := strings.Join([]string{
		enc(1, "initialize", `,"params":{"protocolVersion":"2024-11-05"}`),
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		enc(2, "ping", ""),
		enc(3, "tools/list", ""),
		enc(4, "tools/call", `,"params":{"name":"put","arguments":{"key":"alpha","value":"one"}}`),
		enc(5, "tools/call", `,"params":{"name":"get","arguments":{"key":"alpha"}}`),
		enc(6, "tools/call", `,"params":{"name":"get","arguments":{"key":"nope"}}`),
		enc(7, "tools/call", `,"params":{"name":"put","arguments":{"key":{"b64":"AAEC"},"value":{"b64":"//8="}}}`),
		enc(8, "tools/call", `,"params":{"name":"get","arguments":{"key":{"b64":"AAEC"}}}`),
		enc(9, "tools/call", `,"params":{"name":"insert","arguments":{"schema":{"table":"users","fields":[{"name":"name","type":"string","in_key":true},{"name":"age","type":"uint64"}]},"rows":[{"name":"alice","age":30}]}}`),
		enc(10, "tools/call", `,"params":{"name":"query","arguments":{"schema":{"table":"users","fields":[{"name":"name","type":"string","in_key":true},{"name":"age","type":"uint64"}]},"predicates":[{"field":"age","op":"ge","value":30}]}}`),
		enc(11, "bogus/method", ""),
		"this is not json",
		enc(12, "tools/call", ``),
		"",
	}, "\n")

	proc := exec.Command(exe, "--dir", dir, "--nosync")
	proc.Stdin = strings.NewReader(input)
	var stdout, stderr bytes.Buffer
	proc.Stdout = &stdout
	proc.Stderr = &stderr
	if err := proc.Run(); err != nil {
		t.Fatalf("server run: %v stderr=%q", err, stderr.String())
	}

	sc := bufio.NewScanner(bytes.NewReader(stdout.Bytes()))
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	read := func() map[string]any {
		t.Helper()
		if !sc.Scan() {
			t.Fatalf("server output ended early: %q", stdout.String())
		}
		var env struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  json.RawMessage `json:"result"`
			Error   *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(sc.Bytes(), &env); err != nil {
			t.Fatalf("bad envelope %q: %v", sc.Text(), err)
		}
		if env.JSONRPC != "2.0" {
			t.Fatalf("bad jsonrpc %q", sc.Text())
		}
		m := map[string]any{"id": string(env.ID)}
		if env.Error != nil {
			m["errcode"] = float64(env.Error.Code)
			m["errmsg"] = env.Error.Message
		} else {
			m["result"] = string(env.Result)
		}
		return m
	}
	var result map[string]any
	grab := func(m map[string]any) map[string]any {
		result = nil
		if err := json.Unmarshal([]byte(m["result"].(string)), &result); err != nil {
			t.Fatalf("bad result: %v", err)
		}
		return result
	}
	toolResult := func(m map[string]any) map[string]any {
		var wrap struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal([]byte(m["result"].(string)), &wrap); err != nil {
			t.Fatalf("bad tool result: %v", err)
		}
		if len(wrap.Content) != 1 || wrap.Content[0].Type != "text" {
			t.Fatalf("bad tool content: %+v", wrap)
		}
		var out map[string]any
		if err := json.Unmarshal([]byte(wrap.Content[0].Text), &out); err != nil {
			t.Fatalf("bad tool payload: %v", err)
		}
		return out
	}

	m := read()
	if si := grab(m)["serverInfo"].(map[string]any); si["name"] != "faze" {
		t.Fatalf("serverInfo: %v", si)
	}
	m = read()
	if len(grab(m)) != 0 {
		t.Fatalf("ping result: %v", result)
	}
	m = read()
	tools, _ := grab(m)["tools"].([]any)
	if len(tools) != 8 {
		t.Fatalf("tools/list: %d tools", len(tools))
	}
	m = read()
	if tr := toolResult(m); tr["ok"] != true {
		t.Fatalf("put: %v", tr)
	}
	m = read()
	if tr := toolResult(m); tr["found"] != true ||
		tr["value"].(map[string]any)["v"] != "one" {
		t.Fatalf("get: %v", tr)
	}
	m = read()
	if tr := toolResult(m); tr["found"] != false {
		t.Fatalf("get missing: %v", tr)
	}
	m = read()
	if tr := toolResult(m); tr["ok"] != true {
		t.Fatalf("binary put: %v", tr)
	}
	m = read()
	if tr := toolResult(m); tr["value"].(map[string]any)["v_b64"] != "//8=" {
		t.Fatalf("binary get: %v", tr)
	}
	m = read()
	if tr := toolResult(m); tr["written"] != float64(1) {
		t.Fatalf("insert: %v", tr)
	}
	m = read()
	tr := toolResult(m)
	if tr["count"] != float64(1) {
		t.Fatalf("query: %v", tr)
	}
	row := tr["rows"].([]any)[0].(map[string]any)
	if row["name"] != "alice" {
		t.Fatalf("query row: %v", row)
	}
	m = read()
	if m["errcode"] != float64(-32601) {
		t.Fatalf("method not found: %v", m)
	}
	m = read()
	if m["errcode"] != float64(-32700) || m["id"] != "null" {
		t.Fatalf("parse error: %v", m)
	}
	m = read()
	if m["errcode"] != float64(-32602) {
		t.Fatalf("bad params: %v", m)
	}
	if sc.Scan() {
		t.Fatalf("unexpected extra output: %q", sc.Text())
	}
}
