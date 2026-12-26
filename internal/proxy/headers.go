package proxy

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"regexp"
	"strings"

	"github.com/aspotton/infinitum/internal/config"
	"github.com/aspotton/infinitum/internal/store"
)

var unsafeProject = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:min(n, len(r))])
}

func first(h http.Header, names []string, limit int) string {
	for _, key := range names {
		if v := strings.TrimSpace(h.Get(key)); v != "" {
			return clip(v, limit)
		}
	}
	return ""
}

func resolve(h http.Header, c config.Affinity) (store.Context, bool) {
	if !c.Enabled {
		return store.Context{}, false
	}
	cwd := strings.ReplaceAll(first(h, c.Directories, 2048), "\\", "/")
	norm := path.Clean(cwd)
	if norm == "." {
		norm = ""
	}
	if strings.HasPrefix(cwd, "//") && !strings.HasPrefix(cwd, "///") {
		norm = "/" + norm
	}
	ctx := store.Context{User: first(h, c.Users, 256), Project: first(h, c.Projects, 256), CWD: norm}
	if ctx.Project != "" || norm == "" || !c.DeriveProject {
		return ctx, false
	}
	base := path.Base(norm)
	if base == "/" {
		base = "root"
	}
	base = clip(strings.Trim(unsafeProject.ReplaceAllString(base, "-"), "-"), 48)
	if base == "" {
		base = "project"
	}
	digest := sha256.Sum256([]byte(norm))
	ctx.Project = fmt.Sprintf("cwd:%s:%x", base, digest[:6])
	return ctx, true
}

func session(h http.Header, meta json.RawMessage) *string {
	id := first(h, []string{"X-Infinitum-Session-Id", "X-OpenCode-Session", "X-Session-Id", "X-Session-Affinity"}, 2048)
	if id == "" {
		var m struct {
			ID string `json:"infinitum_session_id"`
		}
		if json.Unmarshal(meta, &m) == nil {
			id = m.ID
		}
	}
	if id == "" {
		return nil
	}
	return &id
}

func upstreamHeaders(h http.Header, c config.Config, ctx store.Context) http.Header {
	out := h.Clone()
	for _, line := range h.Values("Connection") {
		for _, k := range strings.Split(line, ",") {
			out.Del(strings.TrimSpace(k))
		}
	}
	for k := range out {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, "x-infinitum-") || strings.HasPrefix(lower, "x-headroom-") {
			out.Del(k)
		}
	}
	for _, k := range []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Host", "Content-Length", "Content-Encoding", "Accept-Encoding", "X-Parent-Session-Id", "X-OpenCode-Session", "X-Session-Id", "X-Session-Affinity", "Cookie", "Proxy-Connection", "Expect"} {
		out.Del(k)
	}
	for _, keys := range [][]string{c.Affinity.Users, c.Affinity.Projects, c.Affinity.Directories} {
		for _, k := range keys {
			out.Del(k)
		}
	}
	incoming := out.Get("Authorization")
	out.Del("Authorization")
	if c.Upstream.Passthrough && incoming != "" {
		out.Set("Authorization", incoming)
	} else if c.Upstream.APIKey != "" {
		out.Set("Authorization", "Bearer "+c.Upstream.APIKey)
	}
	if c.Affinity.Forward {
		for k, v := range map[string]string{"user-id": ctx.User, "project-id": ctx.Project, "cwd": ctx.CWD} {
			if v != "" {
				out.Set("X-Headroom-"+k, v)
			}
		}
	}
	out.Set("Content-Type", "application/json")
	out.Set("Accept-Encoding", "identity")
	return out
}
