package config

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// A hint can be made an ignore entry by its name, so each has to be one
// that would pass for an entry written by hand.
func TestHintsAreSound(t *testing.T) {
	name := regexp.MustCompile(`^[a-z]+(-[a-z]+)+$`)
	seen := map[string]bool{}
	for _, h := range KnownHints() {
		if !name.MatchString(h.Name) {
			t.Errorf("hint %q: want a name in lower case with dashes", h.Name)
		}
		if seen[h.Name] {
			t.Errorf("hint %q is there twice", h.Name)
		}
		seen[h.Name] = true
		if !strings.HasSuffix(h.Text, ".") || strings.ContainsAny(h.Text, "\n`") {
			t.Errorf("hint %s: its text is put in messages as it is, want plain sentences: %q", h.Name, h.Text)
		}
		if err := h.Match.validate(); err != nil {
			t.Errorf("hint %s: %v", h.Name, err)
		}
		if !slices.Equal(h.Match.Kinds, []string{"event"}) && !slices.Equal(h.Match.Kinds, []string{"crash"}) {
			t.Errorf("hint %s: say which kind of record it is for", h.Name)
		}
		if len(h.Match.Reasons) == 0 {
			t.Errorf("hint %s: a hint without reasons would be for almost anything", h.Name)
		}
		if len(h.Match.Hints) > 0 || len(h.Match.Hours)+len(h.Match.ExcludeHours) > 0 || len(h.Match.Namespaces) > 0 {
			t.Errorf("hint %s: must not depend on other hints or on the configuration of one cluster", h.Name)
		}
	}
	if len(seen) == 0 {
		t.Fatal("there are no hints")
	}
}

func TestMatchHints(t *testing.T) {
	none := func(string) (string, bool) { return "", false }
	parse := func(ignore string) (*Config, error) {
		return Parse([]byte("ignore:\n  - "+ignore+"\n"), none)
	}
	for _, ok := range []string{`hints: [cronjob-job-gone]`, `hints: ["cronjob-*", Kubelet-Starting]`, `hints: ["*"]`} {
		cfg, err := parse(ok)
		if err != nil {
			t.Errorf("%s: %v", ok, err)
			continue
		}
		if cfg.Ignore[0].IsZero() {
			t.Errorf("%s: taken for an entry without conditions", ok)
		}
	}
	for bad, want := range map[string]string{
		`hints: [cronjob]`:       `no hint is called "cronjob"; there are pod-starting, `,
		`hints: ["karpenter-["]`: "malformed pattern",
		`hints: cronjob-*`:       "ignore",
	} {
		if _, err := parse(bad); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error with %q", bad, err, want)
		}
	}
}

func TestHintsAreShownUnlessTurnedOff(t *testing.T) {
	none := func(string) (string, bool) { return "", false }
	for text, want := range map[string]bool{
		"":                           true,
		"cluster: test\n":            true,
		"hints: {}\n":                true,
		"hints:\n  enabled: false\n": false,
	} {
		cfg, err := Parse([]byte(text), none)
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		if cfg.Hints.Enabled != want {
			t.Errorf("%q: hints enabled = %v, want %v", text, cfg.Hints.Enabled, want)
		}
	}
}

// The README has a table of the hints. This holds it to the ones there are,
// in the order they are tried.
func TestREADMEListsTheHints(t *testing.T) {
	data, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	_, after, found := strings.Cut(string(data), "\n#### Hints\n")
	if !found {
		t.Fatal("the README has no section about hints")
	}
	section, _, _ := strings.Cut(after, "\n#### ")
	var listed []string
	for _, m := range regexp.MustCompile("(?m)^\\| `([a-z-]+)` \\|").FindAllStringSubmatch(section, -1) {
		listed = append(listed, m[1])
	}
	var known []string
	for _, h := range KnownHints() {
		known = append(known, h.Name)
	}
	if !slices.Equal(listed, known) {
		t.Errorf("the README lists the hints\n  %v\nand there are\n  %v", listed, known)
	}
}

func TestMessageMatches(t *testing.T) {
	none := func(string) (string, bool) { return "", false }
	parse := func(entry string) (*Config, error) {
		return Parse([]byte("ignore:\n  - "+entry+"\n"), none)
	}
	cfg, err := parse(`messageMatches: ['^Deleted job: jobs\.batch "[^"]+" not found$', "(?i)quota"]`)
	if err != nil {
		t.Fatal(err)
	}
	m := cfg.Ignore[0]
	if m.IsZero() || len(m.MessageMatches) != 2 || !m.MessageMatches[0].Found(`Deleted job: jobs.batch "a-1" not found`) ||
		m.MessageMatches[0].Found(`Deleted job: jobs.batch "a-1" is forbidden: role "x" not found`) ||
		!m.MessageMatches[1].Found("exceeded Quota") {
		t.Errorf("read as %+v", m.MessageMatches)
	}
	for bad, want := range map[string]string{
		`messageMatches: ["a(b"]`: `regular expression "a(b"`,
		`messageMatches: [""]`:    "would match everything",
		// Easy to write by mistake, and then they take every record.
		`messageMatches: ["timeout|"]`: "matches a message with nothing in it",
		`messageMatches: ["a*"]`:       "matches a message with nothing in it",
		`messageMatches: ["^$"]`:       "matches a message with nothing in it",
		`messageMatches: [5]`:          "must be a string",
	} {
		if _, err := parse(bad); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error with %q", bad, err, want)
		}
	}
}
