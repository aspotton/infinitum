package main

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCreationRequiresExplicitInit(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "blank.db")
	for _, args := range [][]string{{"init"}, {"init", "--out", dst, "extra"}, {"serve", "--record-db", dst}} {
		err := run(t.Context(), args, nil, io.Discard)
		if err == nil || (args[0] == "serve" && !strings.Contains(err.Error(), "init --out")) {
			t.Fatalf("%q: %v", args, err)
		}
		if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("unintended database creation")
		}
	}
	if err := run(t.Context(), []string{"init", "--out", dst}, nil, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"inspect", "--snapshot", dst}, nil, io.Discard); err != nil {
		t.Fatal(err)
	}
}
