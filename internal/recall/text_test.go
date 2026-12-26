package recall

import (
	"math"
	"strings"
	"testing"
)

// Fixed reference cases keep the existing direction-reversal weakness visible.
// Any scoring change belongs in a separate release.
func TestSimilarity(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want float64
	}{
		{"Forward Twilio calls to Mitel", "Forward Mitel calls to Twilio", 0.9517241379310345},
		{"\tALPHA    TWO", "alpha two", 1},
		{"東京", "東京", 0},
		{"", "content", 0},
		{"x", strings.Repeat("x ", 9000), .8},
	} {
		got := analyze(tc.a).similarity(analyze(tc.b))
		if math.Abs(got-tc.want) > 1e-14 {
			t.Errorf("score=%g want=%g", got, tc.want)
		}
	}
}

func TestSequenceRatio(t *testing.T) {
	var work matcher
	for _, tc := range []struct {
		a, b string
		want float64
	}{
		{"tide", "diet", .25}, {"diet", "tide", .5}, {"", "", 1},
		{"ab", strings.Repeat("a", 200), 2.0 / 202},
		{"ab", "x" + strings.Repeat("a", 200), 0},
		{"Δ😊ø", "Δa😊ø", 6.0 / 7},
	} {
		if got := work.ratio([]rune(tc.a), []rune(tc.b), nil); got != tc.want {
			t.Errorf("%q vs %q: %g", tc.a, tc.b, got)
		}
	}
}

func TestPreparedTextAcrossComparisons(t *testing.T) {
	stringsToMatch := []string{"aa ab ba", "tide", "diet", "a", "", "αx 🚦明", strings.Repeat("abc", 67), strings.Repeat("a", 199), strings.Repeat("ab", phraseLimit/2) + "xyz", "Café\tCase"}
	var scratch matcher
	for _, text := range stringsToMatch {
		prepared := prepareText(text)
		for _, query := range stringsToMatch {
			a := analyze(query)
			got, want := scratch.similarity(a, prepared), a.similarity(analyze(text))
			if got != want {
				t.Fatalf("cached %g vs %g for %.20q and %.20q", got, want, query, text)
			}
		}
	}
}
