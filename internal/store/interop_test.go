package store

import (
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// This external reader complements parity.edges, which exercises Python -> Go.
func TestPythonReadsGoXZ(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("Python unavailable for reverse codec check")
	}
	text := strings.Repeat("🗂 alpha\n\x00", 1024)
	_, blob, err := EncodeEvent(text)
	if err != nil {
		t.Fatal(err)
	}
	const decode = `import lzma, sys
raw=sys.stdin.buffer.read()
if raw[:1] != b"\x01":
    sys.exit("wrong event codec marker")
sys.stdout.buffer.write(lzma.decompress(raw[1:]).decode("utf-8").encode("utf-8"))
`
	cmd := exec.Command(python, "-c", decode)
	cmd.Stdin = bytes.NewReader(blob)
	got, err := cmd.Output()
	if err != nil || string(got) != text {
		t.Fatalf("Python failed to read Go encoding: %v", err)
	}
}
