package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aspotton/infinitum/internal/learn"
	"github.com/aspotton/infinitum/internal/store"
)

// In the vector trial the probe itself is the strongest result. The only
// other memory on that topic ranks below twelve better matches. Returning
// either the probe or a thirteenth full memory would mask the gain.
func TestComparePrompts(t *testing.T) {
	for _, mode := range []string{"phrase", "vectors", "loss", "nearby", "neither", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "trial.db")
			if err := store.Initialize(ctx, path); err != nil {
				t.Fatal(err)
			}
			db, err := store.OpenRecorder(path)
			if err != nil {
				t.Fatal(err)
			}
			exec := func(q string, args ...any) {
				if _, err := db.ExecForTest(ctx, q, args...); err != nil {
					t.Fatal(err)
				}
			}
			add := func(id, name, text string, days int, vec []byte) {
				stamp := fmt.Sprintf("2026-01-%02dT00:00:00+00:00", days)
				exec("INSERT INTO memories(id,memory_type,topic,content,created_at,updated_at) VALUES(?,'fact',?,?,?,?)", id, name, text, stamp, stamp)
				if vec != nil {
					exec("INSERT INTO memory_embeddings VALUES(?,'private-model',2,?,?)", id, vec, stamp)
				}
			}
			unit := []byte{0, 0, 128, 63, 0, 0, 0, 0}
			var closeVec []byte
			if mode == "vectors" || mode == "nearby" {
				closeVec = []byte{0, 0, 128, 63, 0, 0, 0, 63}
			}
			target := "atlas-sync"
			query := "Private new policy"
			if mode == "phrase" || mode == "disabled" {
				query = "Atlas sync changed owners."
			}
			if mode == "loss" {
				target = "frequent-private"
				query = "Atlas sync changed owners."
			}
			add("private-id", target, query, 3, unit)
			add("other", target, "Different evidence.", 2, closeVec)
			if mode == "loss" {
				add("frequent", target, "Extra example.", 1, nil)
				add("rare", "atlas-sync", "Subject.", 1, nil)
			} else {
				for i := range 2 {
					add(fmt.Sprint(i), "frequent-private", "Unrelated", 1, nil)
				}
			}
			if mode == "vectors" {
				for i := range 12 {
					add(fmt.Sprint("x", i), "shown", "Synthetic", 1, unit)
				}
			}
			if err = db.Close(); err != nil {
				t.Fatal(err)
			}
			cap := 1
			if mode == "disabled" {
				cap = 0
			}
			cfg := serverFile(t, fmt.Sprintf("memory: {topic_canonicalization_prompt_topics: %d}\nembeddings: {enabled: true, model: private-model, base_url: 'http://127.0.0.1:1'}\n", cap))
			args := []string{"topic-audit", "--snapshot", path, "--config", cfg, "--compare-prompts", "1", "--tokenizer", "cl100k_base"}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var out, repeat bytes.Buffer
			if err = run(ctx, args, nil, &out); err != nil {
				t.Fatal(err)
			}
			if err = run(ctx, args, nil, &repeat); err != nil || repeat.String() != out.String() {
				t.Fatalf("unstable results %v", err)
			}
			if strings.Contains(strings.ToLower(out.String()), "private") || strings.Contains(out.String(), "atlas") {
				t.Fatal("leaked probe details")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("comparison altered the snapshot")
			}
			var audit learn.TopicAudit
			if err = json.Unmarshal(out.Bytes(), &audit); err != nil {
				t.Fatal(err)
			}
			p := audit.Prompts
			if p == nil || p.Probes != 1 || p.VectorQueries != 1 || p.RelevanceTokens > p.FrequencyTokens ||
				p.Gained+p.Lost+p.Nearby+p.Neither+p.Both != 1 ||
				(p.Gained == 1) != (mode == "vectors" || mode == "phrase") ||
				(p.Lost == 1) != (mode == "loss") || (p.Nearby == 1) != (mode == "nearby") ||
				(p.Neither == 1) != (mode == "neither" || mode == "disabled") {
				t.Fatalf("wrong eligibility or visibility %+v", p)
			}
			for _, value := range []string{"-1", "251"} {
				if run(ctx, append(args, "--compare-prompts", value), nil, io.Discard) == nil {
					t.Fatal("accepted", value)
				}
			}
		})
	}
}
