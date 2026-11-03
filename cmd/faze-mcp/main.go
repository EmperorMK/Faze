// Command faze-mcp is an MCP (Model Context Protocol) server that
// exposes a faze database to agents over stdio: newline-delimited
// JSON-RPC 2.0, no external dependencies.
//
// Tools: put, get, delete, scan, stats, verify, query.
//
// Byte-valued arguments (key, value) accept either a plain string or
// {"b64": "..."} for binary content; query accepts a typed schema and
// predicate list that compile to the same plans the Go API uses.
//
// Run: faze-mcp --dir /path/to/data
package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	faze "gitlab.com/emperormk01/faze"
	"gitlab.com/emperormk01/faze/internal/encrypt"
	"gitlab.com/emperormk01/faze/internal/query"
)

type rpcReq struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type toolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

var version = "0.1.0"

func main() {
	dir := flag.String("dir", "faze-data", "database directory")
	nosync := flag.Bool("nosync", false, "skip the per-commit fdatasync (faster, a crash can lose recent commits)")
	profile := flag.String("profile", "", "tuning preset: balanced, hot-reads, bulk-ingest, low-memory")
	keyfile := flag.String("keyfile", "", "file holding the encryption key")
	keyenv := flag.String("keyenv", "FAZE_MASTER_KEY", "name of the env var holding the encryption key; pass an empty value to disable the env fallback (keys only come from the keyfile)")
	flag.Parse()
	var err error
	encCfg, err = loadEncryptionKey(*keyfile, *keyenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "faze-mcp:", err)
		os.Exit(2)
	}
	dataDir = *dir

	var (
		store   *faze.DB
		openErr error
	)
	open := func() (*faze.DB, error) {
		if store == nil && openErr == nil {
			opts := faze.Options{Dir: *dir, NoSync: *nosync, Encryption: encCfg}
			if *profile != "" {
				if err := opts.ApplyProfile(faze.Profile(*profile)); err != nil {
					return nil, err
				}
			}
			store, openErr = faze.Open(opts)
		}
		return store, openErr
	}
	defer func() {
		if store != nil {
			store.Close()
		}
	}()

	in := bufio.NewReaderSize(os.Stdin, 1<<20)
	out := bufio.NewWriter(os.Stdout)
	defer out.Flush()

	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var req rpcReq
		if err := json.Unmarshal(line, &req); err != nil || req.Method == "" {
			writeErr(out, nil, -32700, "parse error")
			continue
		}
		if req.Method == "notifications/initialized" || req.Method == "initialized" {
			continue // notification: no response
		}
		if len(req.ID) == 0 {
			continue
		}
		var id any
		json.Unmarshal(req.ID, &id)

		switch req.Method {
		case "initialize":
			var p struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.ProtocolVersion == "" {
				p.ProtocolVersion = "2024-11-05"
			}
			writeResult(out, id, map[string]any{
				"protocolVersion": p.ProtocolVersion,
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "faze", "version": version},
			})
		case "ping":
			writeResult(out, id, map[string]any{})
		case "tools/list":
			writeResult(out, id, map[string]any{"tools": tools()})
		case "tools/call":
			var p struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				writeErr(out, id, -32602, "bad params")
				continue
			}
			res := callTool(open, p.Name, p.Arguments)
			writeResult(out, id, res)
		default:
			writeErr(out, id, -32601, "method not found: "+req.Method)
		}
	}
}

func writeResult(out *bufio.Writer, id any, result any) {
	buf, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
	out.Write(buf)
	out.WriteByte('\n')
	out.Flush()
}

func writeErr(out *bufio.Writer, id any, code int, msg string) {
	buf, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id,
		"error": map[string]any{"code": code, "message": msg}})
	out.Write(buf)
	out.WriteByte('\n')
	out.Flush()
}

func tools() []toolDef {
	schemaProp := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"table": map[string]any{"type": "string"},
			"fields": map[string]any{"type": "array", "items": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"name":   map[string]any{"type": "string"},
					"type":   map[string]any{"type": "string", "enum": []string{"uint64", "int64", "string", "bytes"}},
					"in_key": map[string]any{"type": "boolean"},
				},
				"required": []string{"name", "type"},
			}},
		},
		"required": []string{"table", "fields"},
	}
	bytesParam := map[string]any{
		"description": "byte content: a plain string, or {\"b64\": \"...\"} for binary",
		"oneOf": []map[string]any{
			{"type": "string"},
			{"type": "object", "properties": map[string]any{"b64": map[string]any{"type": "string"}}, "required": []string{"b64"}},
		},
	}
	return []toolDef{
		{Name: "put", Description: "store a value under a key (durable by default)", InputSchema: map[string]any{
			"type": "object", "properties": map[string]any{"key": bytesParam, "value": bytesParam}, "required": []string{"key", "value"}}},
		{Name: "get", Description: "fetch one key; returns found=false when absent", InputSchema: map[string]any{
			"type": "object", "properties": map[string]any{"key": bytesParam}, "required": []string{"key"}}},
		{Name: "delete", Description: "delete a key", InputSchema: map[string]any{
			"type": "object", "properties": map[string]any{"key": bytesParam}, "required": []string{"key"}}},
		{Name: "scan", Description: "read keys in a range, inclusive start and exclusive end; omit bounds for everything. results are capped by limit (default 1000)", InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"start": bytesParam, "end": bytesParam, "limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 100000}},
		}},
		{Name: "stats", Description: "engine statistics: per-level file counts and bytes, WAL and memtable sizes, visible sequence", InputSchema: map[string]any{"type": "object"}},
		{Name: "verify", Description: "check every file offline (manifest, SST blocks and bloom filters, WAL replayability); returns per-file results", InputSchema: map[string]any{"type": "object"}},
		{Name: "insert", Description: "write rows through a typed schema (key and value are prefix-encoded exactly as the Go API encodes them)", InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"schema": schemaProp,
				"rows":   map[string]any{"type": "array", "items": map[string]any{"type": "object"}, "minItems": 1, "maxItems": 10000},
			},
			"required": []string{"schema", "rows"},
		}},
		{Name: "query", Description: "run a typed query through faze's compiled plans. schema fields marked in_key are prefix-encoded into keys, so the LSM's sorted order is the index; key predicates become bounded seeks, others filter", InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"schema": schemaProp,
				"predicates": map[string]any{"type": "array", "items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"field": map[string]any{"type": "string"},
						"op":    map[string]any{"type": "string", "enum": []string{"eq", "ne", "gt", "ge", "lt", "le"}},
						"value": map[string]any{},
					},
					"required": []string{"field", "op", "value"},
				}},
				"limit": map[string]any{"type": "integer", "minimum": 1, "maximum": 100000},
			},
			"required": []string{"schema", "predicates"},
		}},
	}
}

// toBytes accepts a plain string or {"b64": "..."}.
func toBytes(v any) ([]byte, error) {
	switch t := v.(type) {
	case string:
		return []byte(t), nil
	case map[string]any:
		if b, ok := t["b64"].(string); ok {
			return base64.StdEncoding.DecodeString(b)
		}
	}
	return nil, fmt.Errorf("byte argument must be a string or {\"b64\": \"...\"}")
}

func text(res any) map[string]any {
	buf, _ := json.Marshal(res)
	return map[string]any{"content": []map[string]any{{"type": "text", "text": string(buf)}}}
}

func fail(format string, a ...any) map[string]any {
	return map[string]any{"isError": true, "content": []map[string]any{{"type": "text", "text": fmt.Sprintf(format, a...)}}}
}

func callTool(open func() (*faze.DB, error), name string, args json.RawMessage) map[string]any {
	var a map[string]any
	if len(args) > 0 {
		if err := json.Unmarshal(args, &a); err != nil {
			return fail("bad arguments: %v", err)
		}
	}

	if name == "verify" {
		sts, err := faze.Verify(dataDir, encCfg)
		if err != nil {
			return fail("verify: %v", err)
		}
		files := make([]map[string]any, 0, len(sts))
		bad := 0
		for _, st := range sts {
			f := map[string]any{"name": st.Name, "kind": st.Kind, "ok": st.Err == nil}
			if st.Err != nil {
				f["error"] = st.Err.Error()
				bad++
			}
			if st.Note != "" {
				f["note"] = st.Note
			}
			files = append(files, f)
		}
		return text(map[string]any{"ok": bad == 0, "bad": bad, "files": files})
	}

	d, err := open()
	if err != nil {
		return fail("open: %v", err)
	}

	switch name {
	case "put":
		key, err := toBytes(a["key"])
		if err != nil {
			return fail("%v", err)
		}
		val, err := toBytes(a["value"])
		if err != nil {
			return fail("%v", err)
		}
		if err := d.Put(key, val); err != nil {
			return fail("put: %v", err)
		}
		return text(map[string]any{"ok": true, "key": b64able(key)})
	case "get":
		key, err := toBytes(a["key"])
		if err != nil {
			return fail("%v", err)
		}
		v, err := d.Get(key)
		if err == faze.ErrNotFound {
			return text(map[string]any{"found": false, "key": b64able(key)})
		}
		if err != nil {
			return fail("get: %v", err)
		}
		return text(map[string]any{"found": true, "key": b64able(key), "value": b64able(v)})
	case "delete":
		key, err := toBytes(a["key"])
		if err != nil {
			return fail("%v", err)
		}
		if err := d.Delete(key); err != nil {
			return fail("delete: %v", err)
		}
		return text(map[string]any{"ok": true, "key": b64able(key)})
	case "scan":
		var start, end []byte
		if raw, ok := a["start"]; ok {
			if start, err = toBytes(raw); err != nil {
				return fail("%v", err)
			}
		}
		if raw, ok := a["end"]; ok {
			if end, err = toBytes(raw); err != nil {
				return fail("%v", err)
			}
		}
		limit := 1000
		if n, ok := a["limit"].(float64); ok && int(n) > 0 {
			limit = int(n)
		}
		ents, err := d.Scan(start, end)
		if err != nil {
			return fail("scan: %v", err)
		}
		if len(ents) > limit {
			ents = ents[:limit]
		}
		entries := make([]map[string]any, 0, len(ents))
		for _, e := range ents {
			entries = append(entries, map[string]any{"key": b64able(e.Key), "value": b64able(e.Value)})
		}
		return text(map[string]any{"count": len(ents), "entries": entries})
	case "stats":
		st := d.Stats()
		levels := make([]map[string]any, 0, len(st.Levels))
		for _, l := range st.Levels {
			levels = append(levels, map[string]any{"level": l.Level, "files": l.Files, "bytes": l.Bytes})
		}
		return text(map[string]any{"levels": levels, "wal_bytes": st.WALBytes,
			"memtable_bytes": st.MemtableBytes, "visible_seq": st.VisibleSeq})
	case "insert":
		return runInsert(d, a)
	case "query":
		return runQuery(d, a)
	default:
		return fail("unknown tool %q", name)
	}
}

// dataDir is the --dir value, used by the offline verify tool.
var dataDir string

// encCfg is the resolved encryption key, set at startup from
// -keyfile or FAZE_MASTER_KEY; nil = plaintext mode.
var encCfg *encrypt.Config

// b64able renders bytes as a string when valid UTF-8, base64 otherwise.
func b64able(b []byte) map[string]any {
	if utf8.Valid(b) {
		return map[string]any{"v": string(b)}
	}
	return map[string]any{"v_b64": base64.StdEncoding.EncodeToString(b)}
}

// parseSchema builds a query.Schema from the JSON shape shared by the
// insert and query tools.
func parseSchema(a map[string]any) (query.Schema, map[string]any, error) {
	sm, _ := a["schema"].(map[string]any)
	table, _ := sm["table"].(string)
	if table == "" {
		return query.Schema{}, nil, fmt.Errorf("schema.table is required")
	}
	fms, _ := sm["fields"].([]any)
	var fields []query.Field
	for _, fm := range fms {
		f, _ := fm.(map[string]any)
		fname, _ := f["name"].(string)
		ftype, _ := f["type"].(string)
		inKey, _ := f["in_key"].(bool)
		var ft query.FieldType
		switch ftype {
		case "uint64":
			ft = query.Uint64
		case "int64":
			ft = query.Int64
		case "string":
			ft = query.String
		case "bytes":
			ft = query.Bytes
		default:
			return query.Schema{}, nil, fmt.Errorf("unknown field type %q", ftype)
		}
		fields = append(fields, query.Field{Name: fname, Type: ft, InKey: inKey})
	}
	if len(fields) == 0 {
		return query.Schema{}, nil, fmt.Errorf("schema.fields must not be empty")
	}
	return query.Schema{Table: table, Fields: fields}, sm, nil
}

// runInsert writes rows through a typed schema.
func runInsert(d *faze.DB, a map[string]any) map[string]any {
	schema, _, err := parseSchema(a)
	if err != nil {
		return fail("%v", err)
	}
	rows, _ := a["rows"].([]any)
	written := 0
	for _, rm := range rows {
		row, _ := rm.(map[string]any)
		tu := query.Tuple{}
		for _, f := range schema.Fields {
			v, ok := row[f.Name]
			if !ok {
				return fail("row %d: missing field %q", written, f.Name)
			}
			cv, err := coerce(schema, f.Name, v)
			if err != nil {
				return fail("row %d field %s: %v", written, f.Name, err)
			}
			tu[f.Name] = cv
		}
		k, err := schema.Key(tu)
		if err != nil {
			return fail("row %d: encode key: %v", written, err)
		}
		v, err := schema.Value(tu)
		if err != nil {
			return fail("row %d: encode value: %v", written, err)
		}
		if err := d.Put(k, v); err != nil {
			return fail("row %d: put: %v", written, err)
		}
		written++
	}
	return text(map[string]any{"ok": true, "written": written})
}

func runQuery(d *faze.DB, a map[string]any) map[string]any {
	schema, _, err := parseSchema(a)
	if err != nil {
		return fail("%v", err)
	}

	pms, _ := a["predicates"].([]any)
	var preds []query.Predicate
	for _, pm := range pms {
		p, _ := pm.(map[string]any)
		pf, _ := p["field"].(string)
		po, _ := p["op"].(string)
		var op query.Op
		switch po {
		case "eq":
			op = query.Eq
		case "ne":
			op = query.Ne
		case "gt":
			op = query.Gt
		case "ge":
			op = query.Ge
		case "lt":
			op = query.Lt
		case "le":
			op = query.Le
		default:
			return fail("unknown op %q", po)
		}
		val, err := coerce(schema, pf, p["value"])
		if err != nil {
			return fail("predicate %s: %v", pf, err)
		}
		preds = append(preds, query.Predicate{Field: pf, Op: op, Value: val})
	}
	plan, err := query.Compile(schema, preds)
	if err != nil {
		return fail("compile: %v", err)
	}
	rows, err := plan.Run(context.Background(), d)
	if err != nil {
		return fail("query: %v", err)
	}
	limit := 1000
	if n, ok := a["limit"].(float64); ok && int(n) > 0 {
		limit = int(n)
	}
	truncated := false
	if len(rows) > limit {
		rows = rows[:limit]
		truncated = true
	}
	out := make([]map[string]any, 0, len(rows))
	for _, t := range rows {
		r := map[string]any{}
		for k, v := range t {
			if b, ok := v.([]byte); ok {
				r[k] = base64.StdEncoding.EncodeToString(b)
				continue
			}
			r[k] = v
		}
		out = append(out, r)
	}
	return text(map[string]any{"count": len(out), "rows": out, "truncated": truncated})
}

// coerce converts a JSON value to the schema field's Go type.
func coerce(s query.Schema, field string, v any) (any, error) {
	var ftype query.FieldType
	for _, f := range s.Fields {
		if f.Name == field {
			ftype = f.Type
		}
	}
	switch ftype {
	case query.Uint64:
		switch t := v.(type) {
		case float64:
			if t < 0 {
				return nil, fmt.Errorf("negative uint64")
			}
			return uint64(t), nil
		case string:
			return strconv.ParseUint(t, 10, 64)
		}
	case query.Int64:
		switch t := v.(type) {
		case float64:
			return int64(t), nil
		case string:
			return strconv.ParseInt(t, 10, 64)
		}
	case query.String:
		switch t := v.(type) {
		case string:
			return t, nil
		case float64:
			return strconv.FormatFloat(t, 'g', -1, 64), nil
		}
	case query.Bytes:
		return toBytes(v)
	default:
		return nil, fmt.Errorf("unknown field %q", field)
	}
	return nil, fmt.Errorf("value does not match field type")
}

// loadEncryptionKey resolves the master key from -keyfile or an
// environment variable: -keyenv names the variable (default
// FAZE_MASTER_KEY). nil (plaintext mode) is valid.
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
