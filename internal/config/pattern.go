package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
)

// Pattern is a regular expression in the syntax of Go (RE2). It is looked
// for anywhere in the text unless it is anchored with ^ and $.
type Pattern struct {
	re *regexp.Regexp
}

// ParsePattern reads the written form of a Pattern.
func ParsePattern(s string) (Pattern, error) {
	if s == "" {
		return Pattern{}, errors.New("an empty expression would match everything")
	}
	re, err := regexp.Compile(s)
	if err != nil {
		return Pattern{}, err
	}
	if re.MatchString("") {
		// As "timeout|" does, or "a*". A crash mostly has no message at all.
		return Pattern{}, errors.New("the expression matches a message with nothing in it, and so every record without a message; make it need at least one character, as + does where * does not")
	}
	return Pattern{re: re}, nil
}

// Found reports whether the pattern is in s.
func (p Pattern) Found(s string) bool { return p.re != nil && p.re.MatchString(s) }

// String returns the pattern as it was written.
func (p Pattern) String() string {
	if p.re == nil {
		return ""
	}
	return p.re.String()
}

// UnmarshalJSON implements json.Unmarshaler.
func (p *Pattern) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New("a regular expression must be a string")
	}
	parsed, err := ParsePattern(s)
	if err != nil {
		return fmt.Errorf("regular expression %q: %w", s, err)
	}
	*p = parsed
	return nil
}

// MarshalJSON implements json.Marshaler.
func (p Pattern) MarshalJSON() ([]byte, error) { return json.Marshal(p.String()) }

func mustPattern(s string) Pattern {
	p, err := ParsePattern(s)
	if err != nil {
		panic(err)
	}
	return p
}
