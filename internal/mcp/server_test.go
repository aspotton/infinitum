package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aspotton/infinitum/internal/recall"
	"github.com/aspotton/infinitum/internal/store"
)

type testBackend struct{ calls int }

func (b *testBackend) MCPGet(_ context.Context, id string) (store.Memory, error) {
	b.calls++
	return store.Memory{ID: id, Content: strings.Repeat("á", 10000), Status: "active", Metadata: json.RawMessage(`{"note":"private-meta"}`)}, nil
}
func (b *testBackend) MCPSearch(r *http.Request, q string, n int) ([]recall.Hit, error) {
	if r.Header.Get("Authorization") != "" || n > 2 {
		panic("unfiltered request")
	}
	b.calls++
	return []recall.Hit{{Memory: store.Memory{ID: "known", Content: q, Status: "active"}}}, nil
}

func localOptions() Options {
	return Options{Enabled: true, Listen: "127.0.0.1:8790", Path: "/mcp", Tools: "search,get", MaxResults: 2}
}
func unsetToken(t *testing.T) {
	t.Helper()
	t.Setenv("INFINITUM_MCP_TOKEN", "")
	if err := os.Unsetenv("INFINITUM_MCP_TOKEN"); err != nil {
		t.Fatal(err)
	}
}

func TestResolve(t *testing.T) {
	unsetToken(t)
	opts := localOptions()
	for _, addr := range []string{"0.0.0.0:8080", "[::]:8080", "example.test:80", "127.0.0.1:65536"} {
		opts.Listen = addr
		if _, err := opts.Resolve(); err == nil {
			t.Fatal(addr)
		}
	}
	opts.Listen = "0.0.0.0:8080"
	opts.AllowExternal = true
	if _, err := opts.Resolve(); err == nil {
		t.Fatal("missing external token")
	}
	opts.TokenFile = os.DevNull
	if _, err := opts.Resolve(); err == nil {
		t.Fatal("token from device")
	}
	opts.TokenFile = filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(opts.TokenFile, []byte("secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	e, err := opts.Resolve()
	if err != nil || !e.auth || !e.external {
		t.Fatal(err)
	}
	t.Setenv("INFINITUM_MCP_TOKEN", "secret")
	if _, err = opts.Resolve(); err == nil {
		t.Fatal("ambiguous credentials")
	}
	opts.TokenFile = ""
	opts.AllowExternal = false
	if _, err = opts.Resolve(); err == nil {
		t.Fatal("external without permission")
	}
	for _, token := range []string{"", " ", "bad token", "secret\n"} {
		t.Setenv("INFINITUM_MCP_TOKEN", token)
		if _, err = localOptions().Resolve(); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("invalid token handling")
		}
	}
}

const ping = `{"jsonrpc":"2.0","id":1,"method":"ping"}`

func TestTransportGates(t *testing.T) {
	t.Setenv("INFINITUM_MCP_TOKEN", "private-token")
	e, err := localOptions().Resolve()
	if err != nil {
		t.Fatal(err)
	}
	handler := e.Handler("test", &testBackend{})
	for _, tc := range []struct {
		name, method, path, auth, host, origin, version, media, body string
		want                                                         int
	}{
		{"anonymous", "POST", "/mcp", "", "", "", "", "application/json", ping, 401},
		{"wrong", "GET", "/mcp", "Bearer wrong", "", "", "", "", "", 401},
		{"foreign", "POST", "/mcp", "Bearer private-token", "example.test:8790", "", "", "application/json", ping, 403},
		{"opaque", "POST", "/mcp", "Bearer private-token", "", "null", "", "application/json", ping, 403},
		{"foreign-origin", "POST", "/mcp", "Bearer private-token", "", "http://other.org", "", "application/json", ping, 403},
		{"same-origin", "POST", "/mcp", "Bearer private-token", "", "http://127.0.0.1:8790", protocol, "application/json", ping, 200},
		{"version", "POST", "/mcp", "Bearer private-token", "", "", "unsupported", "application/json", ping, 400},
		{"no-sse", "GET", "/mcp", "Bearer private-token", "", "", "", "", "", 405},
		{"no-rest", "POST", "/memory", "Bearer private-token", "", "", "", "application/json", ping, 404},
		{"media", "POST", "/mcp", "Bearer private-token", "", "", "", "text/plain", ping, 415},
		{"body", "POST", "/mcp", "Bearer private-token", "", "", "", "application/json", strings.Repeat("a", 33000), 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, "http://127.0.0.1:8790"+tc.path, strings.NewReader(tc.body))
			if tc.host != "" {
				r.Host = tc.host
			}
			for key, value := range map[string]string{"Origin": tc.origin, "Authorization": tc.auth, "Mcp-Protocol-Version": tc.version, "Content-Type": tc.media} {
				if value != "" {
					r.Header.Set(key, value)
				}
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.want || strings.Contains(w.Body.String(), "private-token") {
				t.Fatal(w.Code, w.Body)
			}
		})
	}
}

func TestProtocolAndTools(t *testing.T) {
	t.Setenv("INFINITUM_MCP_TOKEN", "secret")
	b := &testBackend{}
	e, err := localOptions().Resolve()
	if err != nil {
		t.Fatal(err)
	}
	call := func(body string, status int, contains string) {
		t.Helper()
		r := httptest.NewRequest("POST", "http://localhost:8790/mcp", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json; charset=utf-8")
		r.Header.Set("Authorization", "Bearer secret")
		w := httptest.NewRecorder()
		e.Handler("test", b).ServeHTTP(w, r)
		if w.Code != status || !strings.Contains(w.Body.String(), contains) || strings.Contains(w.Body.String(), "private-meta") || (status == 202 && w.Body.Len() != 0) {
			t.Fatalf("%d %.160s", w.Code, w.Body.String())
		}
	}
	call(`{"jsonrpc":"2.0","id":"a","method":"initialize","params":{"protocolVersion":"2025-06-18"}}`, 200, `"protocolVersion":"2025-06-18"`)
	call(`{"jsonrpc":"2.0","id":"b","method":"initialize","params":{"protocolVersion":"unknown"}}`, 200, protocol)
	call(`{"jsonrpc":"2.0","method":"notifications/initialized"}`, 202, "")
	call(`{"jsonrpc":"2.0","id":9007199254740993,"method":"ping"}`, 200, `"id":9007199254740993`)
	call(`{"jsonrpc":"2.0","id":0,"method":"tools/list"}`, 200, `"maximum":2`)
	call(`{"jsonrpc":"2.0","id":0,"method":"unknown"}`, 200, `"code":-32601`)
	call(`[]`, 200, `"code":-32600`)
	call(`{`, 200, `"code":-32700`)
	tool := func(name, args, want string) {
		call(`{"jsonrpc":"2.0","id":"x","method":"tools/call","params":{"name":"infinitum_memory_`+name+`","arguments":`+args+`}}`, 200, want)
	}
	for _, bad := range []string{`{}`, `{"query":""}`, `{"query":"q","other":1}`, `{"query":"q","limit":null}`, `{"query":"q","limit":3}`, `{"query":123}`} {
		tool("search", bad, `"isError":true`)
	}
	tool("archive", `{}`, `"code":-32602`)
	tool("get", `{"memory_id":null}`, `"isError":true`)
	tool("get", `{"memory_id":"known"}`, `"truncated":true`)
	tool("search", `{"query":"q"}`, `"structuredContent":`)
	e.tools = e.tools[:1]
	tool("get", `{"memory_id":"known"}`, `"code":-32602`)
	if b.calls != 2 {
		t.Fatal("unexpected backend dispatch", b.calls)
	}
}
