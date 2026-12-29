// Command release prepares a local Go release or reads its changelog section.
// Only the manual GitHub workflow can publish. No git or network calls here.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const versionFile = "cmd/infinitum/version.go"

var (
	marker   = regexp.MustCompile(`(?m)^const version = "([^"]+)"$`)
	section  = regexp.MustCompile(`(?m)^##[ \t]+(.+)$`)
	released = regexp.MustCompile(`^(?:\[([0-9.]+)\]|([0-9.]+))(?:\s|$)`)
)

type version [3]uint32

func (v version) String() string { return fmt.Sprintf("%d.%d.%d", v[0], v[1], v[2]) }
func parse(s string) (version, error) {
	var v version
	parts := strings.Split(s, ".")
	invalid := errors.New("expected an exact X.Y.Z version without a v prefix, suffix or leading zeros")
	if len(parts) != 3 {
		return v, invalid
	}
	for i, p := range parts {
		n, err := strconv.ParseUint(p, 10, 32)
		if err != nil || strconv.FormatUint(n, 10) != p {
			return v, invalid
		}
		v[i] = uint32(n)
	}
	return v, nil
}

func resolve(current, bump, explicit string) (string, error) {
	v, err := parse(current)
	if err != nil {
		return "", err
	}
	i, ok := map[string]int{"major": 0, "minor": 1, "patch": 2}[bump]
	if !ok {
		return "", errors.New("expected patch, minor or major")
	}
	if explicit == "" {
		if v[i] == ^uint32(0) {
			return "", errors.New("version overflow")
		}
		v[i]++
		clear(v[i+1:])
		return v.String(), nil
	}
	next, err := parse(explicit)
	if err != nil {
		return "", err
	}
	for i := range v {
		if next[i] > v[i] {
			return explicit, nil
		}
		if next[i] < v[i] {
			break
		}
	}
	return "", errors.New("target must be newer than the current version")
}

// Find a unique level-two heading. Nested headings belong to the notes.
func find(log, want string) (start, body, end int, err error) {
	start = -1
	end = len(log)
	for _, match := range section.FindAllStringSubmatchIndex(log, -1) {
		if start >= 0 && end == len(log) {
			end = match[0]
		}
		title := strings.TrimSpace(log[match[2]:match[3]])
		if parts := released.FindStringSubmatch(title); parts != nil {
			title = parts[1] + parts[2]
		}
		if title != want {
			continue
		}
		if start >= 0 {
			return 0, 0, 0, fmt.Errorf("duplicate changelog section %s", want)
		}
		start, body = match[0], match[1]
	}
	if start < 0 {
		return 0, 0, 0, fmt.Errorf("missing changelog section %s", want)
	}
	if !regexp.MustCompile(`(?m)^- [^[:space:]]`).MatchString(log[body:end]) {
		return 0, 0, 0, fmt.Errorf("no release bullets under %s", want)
	}
	return
}

func prepare(files map[string]string, bump, explicit, date string) (string, error) {
	if _, err := time.Parse(time.DateOnly, date); err != nil {
		return "", err
	}
	matches := marker.FindAllStringSubmatch(files[versionFile], -1)
	if len(matches) != 1 {
		return "", errors.New("missing or ambiguous Go version")
	}
	current := matches[0][1]
	target, err := resolve(current, bump, explicit)
	if err != nil {
		return "", err
	}
	log := files["CHANGELOG.md"]
	start, body, _, err := find(log, "Unreleased")
	if err != nil {
		return "", err
	}
	if section.MatchString(log[:start]) {
		return "", errors.New("Unreleased must be the first section")
	}
	for _, h := range section.FindAllStringSubmatch(log, -1) {
		if parts := released.FindStringSubmatch(h[1]); parts != nil && parts[1]+parts[2] == target {
			return "", errors.New("target already exists in changelog")
		}
	}
	for file, line := range map[string]string{
		"README.md":            "Current release: **v" + current + "**.",
		"docs/ARCHITECTURE.md": "# Infinitum v" + current + " Architecture",
	} {
		if strings.Count(files[file], line) != 1 {
			return "", fmt.Errorf("%s does not match the Go version", file)
		}
		files[file] = strings.Replace(files[file], line, strings.Replace(line, current, target, 1), 1)
	}
	files[versionFile] = marker.ReplaceAllString(files[versionFile], `const version = "`+target+`"`)
	files["CHANGELOG.md"] = log[:start] + "## Unreleased\n\n## [" + target + "] - " + date + log[body:]
	return target, nil
}

func run() error {
	var bump, explicit, date string
	flags := flag.NewFlagSet("release", flag.ContinueOnError)
	flags.StringVar(&bump, "bump", "patch", "patch, minor or major")
	flags.StringVar(&explicit, "version", "", "exact X.Y.Z override")
	flags.StringVar(&date, "date", time.Now().UTC().Format(time.DateOnly), "release date in UTC")
	if len(os.Args) < 2 {
		return errors.New("expected prepare or notes")
	}
	if err := flags.Parse(os.Args[2:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected arguments")
	}
	switch os.Args[1] {
	case "prepare":
		files := map[string]string{}
		for _, name := range []string{versionFile, "README.md", "docs/ARCHITECTURE.md", "CHANGELOG.md"} {
			data, err := os.ReadFile(name)
			if err != nil {
				return err
			}
			files[name] = string(data)
		}
		target, err := prepare(files, bump, explicit, date)
		if err != nil {
			return err
		}
		for name, content := range files {
			if err := os.WriteFile(name, []byte(content), 0644); err != nil {
				return err
			}
		}
		fmt.Println(target)
	case "notes":
		if _, err := parse(explicit); err != nil {
			return err
		}
		b, err := os.ReadFile("CHANGELOG.md")
		if err != nil {
			return err
		}
		s := string(b)
		first, _, end, err := find(s, explicit)
		if err != nil {
			return err
		}
		fmt.Println(strings.TrimRight(s[first:end], "\n"))
	default:
		return errors.New("expected prepare or notes")
	}
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
