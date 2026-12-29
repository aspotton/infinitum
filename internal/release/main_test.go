package main

import (
	"strings"
	"testing"
)

func TestResolve(t *testing.T) {
	for _, tc := range []struct{ bump, exact, want string }{
		{"patch", "", "2.9.10"}, {"minor", "", "2.10.0"}, {"major", "", "3.0.0"},
		{"major", "2.9.11", "2.9.11"}, {"minor", "2.9.9", ""}, {"bad", "3.0.0", ""},
	} {
		v, err := resolve("2.9.9", tc.bump, tc.exact)
		if v != tc.want || (err == nil) != (tc.want != "") {
			t.Errorf("resolve(%v) = %q %v", tc, v, err)
		}
	}
	for _, v := range []string{"v3.1.0", "2.9.8", "2.08.1", "2.10", "2.9.10-rc.1", "3.1.1\nname=value", "3.1.1;exit", "3.0.0 ", "4294967296.0.0"} {
		if _, err := resolve("2.9.9", "patch", v); err == nil {
			t.Errorf("accepted %q", v)
		}
	}
	if _, err := resolve("0.0.4294967295", "patch", ""); err == nil {
		t.Error("patch overflow")
	}
}

func fixture(log string) map[string]string {
	return map[string]string{
		versionFile:            "package main\n\nconst version = \"1.0.0\"\n",
		"README.md":            "Current release: **v1.0.0**.\n",
		"docs/ARCHITECTURE.md": "# Infinitum v1.0.0 Architecture\n",
		"CHANGELOG.md":         log,
	}
}

func TestNotesAndRerun(t *testing.T) {
	const notes = "\n\n- First.\n\n### More\n\n- Last.\n\n"
	const prior = "## 1.0.0\n\n- Keep this.\n"
	files := fixture("# Changes\n\n## Unreleased" + notes + prior)
	v, err := prepare(files, "minor", "", "2026-12-29")
	if err != nil || v != "1.1.0" {
		t.Fatal(v, err)
	}
	log := files["CHANGELOG.md"]
	start, _, end, err := find(log, v)
	if err != nil || log[start:end] != "## [1.1.0] - 2026-12-29"+notes || log[end:] != prior {
		t.Fatal(log, err)
	}
	for k, data := range files {
		if k != "CHANGELOG.md" && (!strings.Contains(data, v) || strings.Contains(data, "1.0.0")) {
			t.Fatal(k, data)
		}
	}
	if _, err = prepare(files, "patch", "", "2026-12-29"); err == nil {
		t.Fatal("empty rerun")
	}
}
func TestRefuseBrokenRelease(t *testing.T) {
	for _, log := range []string{"", "## Unreleased\n\n", "## Previous\n## Unreleased\n- x",
		"## Unreleased\n- a\n## Unreleased\n- b", "## Unreleased\n- a\n## 1.0.1",
		"## Unreleased\n- a\n## [1.0.1] - 2026-01-01"} {
		if _, err := prepare(fixture(log), "patch", "", "2026-12-29"); err == nil {
			t.Fatalf("accepted %q", log)
		}
	}
	for key := range fixture("") {
		f := fixture("## Unreleased\n- valid")
		f[key] = "stale"
		if _, err := prepare(f, "patch", "", "2026-12-29"); err == nil {
			t.Fatal(key)
		}
	}
}
