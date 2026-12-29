// Package mcp serves stateless JSON responses over Streamable HTTP. The
// listener has its own authentication and never routes to the HTTP API.
package mcp

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const protocol = "2025-11-25"

func supported(v string) bool {
	return v == protocol || v == "2025-06-18" || v == "2025-03-26"
}

type Options struct {
	Enabled, AllowExternal         bool
	Listen, Path, Tools, TokenFile string
	MaxResults                     int
}

// Endpoint holds a validated tool allowlist and only the token digest.
type Endpoint struct {
	path           string
	external, auth bool
	digest         [sha256.Size]byte
	maxResults     int
	tools          []string
}

var validPath = regexp.MustCompile(`^/[a-zA-Z0-9_-]+(/[a-zA-Z0-9_-]+)*$`)

func (o Options) Resolve() (*Endpoint, error) {
	if !o.Enabled {
		return nil, nil
	}
	host, port, err := net.SplitHostPort(o.Listen)
	if err != nil || (host != "localhost" && net.ParseIP(host) == nil) {
		return nil, errors.New("--mcp-listen requires an IP address or localhost and port")
	}
	if _, err := strconv.ParseUint(port, 10, 16); err != nil {
		return nil, errors.New("invalid --mcp-listen port")
	}
	if !validPath.MatchString(o.Path) {
		return nil, errors.New("invalid --mcp-path (use /mcp or a simple absolute path)")
	}
	if o.MaxResults < 1 || o.MaxResults > 50 {
		return nil, errors.New("--mcp-max-results must be between 1 and 50")
	}
	e := &Endpoint{path: o.Path, external: host != "localhost" && !net.ParseIP(host).IsLoopback(), maxResults: o.MaxResults}
	if e.external && !o.AllowExternal {
		return nil, errors.New("non-loopback MCP requires --mcp-allow-external and a bearer token")
	}
	seen := map[string]bool{}
	for _, key := range strings.Split(o.Tools, ",") {
		key = strings.TrimSpace(key)
		if (key != "search" && key != "get") || seen[key] {
			return nil, errors.New("--mcp-tools must list search, get or both, once each")
		}
		seen[key] = true
		e.tools = append(e.tools, "infinitum_memory_"+key)
	}
	token, configured := os.LookupEnv("INFINITUM_MCP_TOKEN")
	if o.TokenFile != "" {
		if configured {
			return nil, errors.New("choose either INFINITUM_MCP_TOKEN or --mcp-token-file")
		}
		// Reject FIFOs and devices before opening, including during --check.
		if stat, err := os.Stat(o.TokenFile); err != nil || !stat.Mode().IsRegular() {
			return nil, errors.New("MCP token file must be an existing regular file")
		}
		file, err := os.Open(o.TokenFile)
		if err != nil {
			return nil, errors.New("cannot open MCP token file")
		}
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, 4097))
		if err != nil || len(data) > 4096 {
			return nil, errors.New("cannot read MCP token file (maximum 4096 bytes)")
		}
		token, configured = strings.TrimSuffix(strings.TrimSuffix(string(data), "\n"), "\r"), true
	}
	if configured {
		if token == "" || len(token) > 4096 || strings.IndexFunc(token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
			return nil, errors.New("MCP bearer token must contain 1-4096 printable ASCII bytes without spaces")
		}
		e.auth = true
		e.digest = sha256.Sum256([]byte(token))
	}
	if e.external && !e.auth {
		return nil, errors.New("non-loopback MCP requires INFINITUM_MCP_TOKEN or --mcp-token-file")
	}
	return e, nil
}

type object = map[string]any

func (e *Endpoint) Status() map[string]any {
	if e == nil {
		return object{"enabled": false}
	}
	return object{"enabled": true, "tools": e.tools, "max_results": e.maxResults, "external": e.external, "auth_required": e.auth}
}

func (e *Endpoint) allowed(r *http.Request) bool {
	// Restrict local Host independently of Origin. A malicious browser can
	// target loopback via DNS even when the initial page is hosted elsewhere.
	if !e.external {
		host, port, err := net.SplitHostPort(r.Host)
		if err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
			return false
		}
		if addr, ok := r.Context().Value(http.LocalAddrContextKey).(*net.TCPAddr); ok {
			if !addr.IP.IsLoopback() || strconv.Itoa(addr.Port) != port {
				return false
			}
		}
	}
	if origin := r.Header.Values("Origin"); len(origin) > 0 {
		if len(origin) != 1 || e.external {
			return false
		}
		u, err := url.Parse(origin[0])
		if err != nil || u.Scheme != "http" || u.Host != r.Host || origin[0] != "http://"+r.Host {
			return false
		}
	}
	return true
}

func (e *Endpoint) authorized(r *http.Request) bool {
	if !e.auth {
		return true
	}
	parts := r.Header.Values("Authorization")
	if len(parts) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(parts[0], " ")
	sum := sha256.Sum256([]byte(token))
	return ok && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare(sum[:], e.digest[:]) == 1
}

func (e *Endpoint) Handler(version string, backend Backend) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if !e.allowed(r) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if !e.authorized(r) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="Infinitum MCP"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path != e.path || r.URL.RawQuery != "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if h := r.Header.Values("Mcp-Protocol-Version"); len(h) > 0 && (len(h) != 1 || !supported(h[0])) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		typ, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || typ != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 32<<10))
		if err != nil {
			var large *http.MaxBytesError
			if errors.As(err, &large) {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
			} else {
				w.WriteHeader(http.StatusBadRequest)
			}
			return
		}
		if !utf8.Valid(data) || !json.Valid(data) {
			rpcError(w, nil, -32700, "Parse error")
			return
		}
		var msg struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if json.Unmarshal(data, &msg) != nil || msg.JSONRPC != "2.0" || msg.Method == "" {
			rpcError(w, nil, -32600, "Invalid request")
			return
		}
		if msg.ID == nil {
			if !strings.HasPrefix(msg.Method, "notifications/") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if msg.ID[0] != '"' {
			if _, err = strconv.ParseInt(string(msg.ID), 10, 64); err != nil {
				rpcError(w, nil, -32600, "Invalid request ID")
				return
			}
		}
		if len(msg.Params) > 0 && msg.Params[0] != '{' {
			rpcError(w, msg.ID, -32602, "Expected parameter object")
			return
		}
		var result object
		switch msg.Method {
		case "initialize":
			var init struct {
				ProtocolVersion string `json:"protocolVersion"`
			}
			if json.Unmarshal(msg.Params, &init) != nil || init.ProtocolVersion == "" {
				rpcError(w, msg.ID, -32602, "Missing protocolVersion")
				return
			}
			selected := init.ProtocolVersion
			if !supported(selected) {
				selected = protocol
			}
			result = object{"protocolVersion": selected, "capabilities": object{"tools": object{"listChanged": false}},
				"serverInfo": object{"name": "infinitum", "version": version}}
		case "ping":
			result = object{}
		case "tools/list":
			result = object{"tools": e.catalog()}
		case "tools/call":
			var call struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			}
			if json.Unmarshal(msg.Params, &call) != nil || !e.enabled(call.Name) {
				rpcError(w, msg.ID, -32602, "Unknown or disabled tool")
				return
			}
			result = e.call(r, backend, call.Name, call.Arguments)
		default:
			rpcError(w, msg.ID, -32601, "Method not found")
			return
		}
		respond(w, object{"jsonrpc": "2.0", "id": msg.ID, "result": result})
	})
}

func rpcError(w http.ResponseWriter, id json.RawMessage, code int, message string) {
	respond(w, object{"jsonrpc": "2.0", "id": id, "error": object{"code": code, "message": message}})
}

func respond(w http.ResponseWriter, payload object) {
	data, err := json.Marshal(payload)
	if err != nil {
		w.WriteHeader(500)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
