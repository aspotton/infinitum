package proxy

import (
	"encoding/base64"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestTiedPagesAndCursorValidation(t *testing.T) {
	db := fixture(t, true)
	if _, err := db.ExecForTest(t.Context(), `INSERT INTO topics VALUES('Ω','first',1,'2026-01-01T00:00:00+00:00'),('A','second',1,'2026-01-01T00:00:00+00:00')`); err != nil {
		t.Fatal(err)
	}
	s := setupDatabase(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected upstream") }, nil, time.Time{}, false, db)
	page := send(s, "/topics?limit=1", "", nil)
	cursor := page.Header().Get("X-Next-Cursor")
	if cursor == "" || !strings.Contains(page.Body.String(), `"updated_at":"2026-01-01T00:00:00Z"`) || !strings.Contains(page.Body.String(), "first") {
		t.Fatal(page.Body)
	}
	for _, token := range []string{cursor, base64.URLEncoding.EncodeToString([]byte(`["2026-01-01T00:00:00+00:00","\u03a9"]`))} {
		last := send(s, "/topics?limit=1&cursor="+token, "", nil)
		if last.Header().Get("X-Next-Cursor") != "" || !strings.Contains(last.Body.String(), "second") {
			t.Fatal(last.Body)
		}
	}
	for param, code := range map[string]int{"cursor=": 400, "cursor=bad": 400, "cursor=W251bGwsMV0=": 400, "offset=0": 400, "offset=xx": 422, "limit=0": 422, "limit=1001": 422, "limit=1.5": 422} {
		if w := send(s, "/events?"+param, "", nil); w.Code != code {
			t.Errorf("%s: %d", param, w.Code)
		}
	}
	if w := send(s, "/memory?status=archived", "", nil); w.Body.String() != "[]" {
		t.Fatal(w.Body)
	}
	if w := send(s, "/memory", "", nil); !strings.Contains(w.Body.String(), `"source_event_ids":["s1","s2"]`) {
		t.Fatal(w.Body)
	}
}

func TestRejectAdminOnSnapshot(t *testing.T) {
	s := setup(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected upstream") }, nil)
	if err := s.EnableAdminWrites(); err == nil {
		t.Fatal("enabled on snapshot")
	}
	if w := send(s, "/memory", `{"content":"blocked"}`, nil); w.Code != 405 {
		t.Fatal(w.Code)
	}
}
