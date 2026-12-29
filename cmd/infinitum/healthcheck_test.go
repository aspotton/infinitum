package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestRuntimeCommands(t *testing.T) {
	var out bytes.Buffer
	call := func(args ...string) error { return run(t.Context(), args, strings.NewReader(""), &out) }
	if err := call("--version"); err != nil || strings.TrimSpace(out.String()) != version {
		t.Fatal(out.String(), err)
	}
	for _, args := range [][]string{{"version", "extra"}, {"healthcheck", "--port", "0"}, {"serve", "--source", "ignored", "--admin-writes"}, {"serve", "--snapshot", "ignored", "--admin-writes"}} {
		if err := call(args...); err == nil || args[0] == "serve" && !strings.Contains(err.Error(), "--admin-writes requires --record-db") {
			t.Fatal(args, err)
		}
	}
	for _, code := range []int{200, 302, 503, 204} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/health" {
				t.Error(r.URL.Path)
			}
			if code == 302 {
				w.Header().Set("Location", "/other")
			}
			w.WriteHeader(code)
			fmt.Fprint(w, `{"status":"ok","runtime":"go"}`)
		}))
		err := call("healthcheck", "--port", strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port))
		srv.Close()
		if (err == nil) != (code == 200) {
			t.Fatal(code, err)
		}
	}
}
