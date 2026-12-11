package config

import (
	"strings"
	"testing"
	"time"
)

func TestHoursContains(t *testing.T) {
	// 2026-12-07 is a Monday.
	at := func(day int, clock string) time.Time {
		c, err := time.Parse("15:04", clock)
		if err != nil {
			t.Fatal(err)
		}
		return time.Date(2026, 12, 7+day, c.Hour(), c.Minute(), 30, 0, time.UTC)
	}
	const mon, tue, fri, sat, sun = 0, 1, 4, 5, 6

	cases := []struct {
		hours string
		at    time.Time
		want  bool
	}{
		{"Mon-Fri 09:00-17:00", at(mon, "09:00"), true},
		{"Mon-Fri 09:00-17:00", at(fri, "16:59"), true},
		{"Mon-Fri 09:00-17:00", at(mon, "08:59"), false},
		{"Mon-Fri 09:00-17:00", at(fri, "17:00"), false},
		{"Mon-Fri 09:00-17:00", at(sat, "12:00"), false},
		{"mon-fri 9:00-17:00", at(tue, "12:00"), true},
		{"Monday-Friday 09:00-17:00", at(tue, "12:00"), true},
		// The other order means the same.
		{"09:00-17:00 Mon-Fri", at(tue, "12:00"), true},
		// Days alone are whole days, a time of day alone is every day.
		{"Sat,Sun", at(sat, "00:00"), true},
		{"Sat,Sun", at(sun, "23:59"), true},
		{"Sat,Sun", at(mon, "00:00"), false},
		{"09:00-17:00", at(sun, "12:00"), true},
		{"09:00-17:00", at(sun, "18:00"), false},
		{"Mon 00:00-24:00", at(mon, "23:59"), true},
		{"Mon 00:00-24:00", at(tue, "00:00"), false},
		// A range of days may run over the end of the week.
		{"Fri-Mon", at(sun, "12:00"), true},
		{"Fri-Mon", at(mon, "12:00"), true},
		{"Fri-Mon", at(tue, "12:00"), false},
		{"Mon,Wed-Thu,Sat", at(sat, "12:00"), true},
		{"Mon,Wed-Thu,Sat", at(tue, "12:00"), false},
		// Past midnight: the night belongs to the day it starts on.
		{"22:00-06:00", at(mon, "23:00"), true},
		{"22:00-06:00", at(mon, "05:59"), true},
		{"22:00-06:00", at(mon, "06:00"), false},
		{"22:00-06:00", at(mon, "21:59"), false},
		{"Fri 22:00-06:00", at(fri, "22:00"), true},
		{"Fri 22:00-06:00", at(sat, "05:00"), true},
		{"Fri 22:00-06:00", at(fri, "05:00"), false},
		{"Fri 22:00-06:00", at(sat, "22:00"), false},
		{"Sun 22:00-06:00", at(mon, "01:00"), true},
	}
	for _, tc := range cases {
		h, err := ParseHours(tc.hours)
		if err != nil {
			t.Errorf("ParseHours(%q): %v", tc.hours, err)
			continue
		}
		if got := h.Contains(tc.at); got != tc.want {
			t.Errorf("%q contains %s = %v, want %v", tc.hours, tc.at.Format("Mon 15:04"), got, tc.want)
		}
	}
}

func TestParseHoursErrors(t *testing.T) {
	for hours, want := range map[string]string{
		"":                          "want days",
		"Mon-Fri 09:00-17:00 extra": "want days",
		"Mon Tue":                   `cannot read "Tue"`,
		"09:00-10:00 11:00-12:00":   `cannot read "11:00-12:00"`,
		"Mox":                       `unknown day "Mox"`,
		"Mon-":                      `unknown day ""`,
		"Mon,,Tue":                  `unknown day ""`,
		"09:00":                     "want a start and an end",
		"9-17":                      "unknown day",
		"09:00-25:00":               `time "25:00"`,
		"09:60-10:00":               `time "09:60"`,
		"24:00-06:00":               `time "24:00"`,
		"09:00-24:01":               `time "24:01"`,
		"09:0-10:00":                `time "09:0"`,
		"-1:00-10:00":               "time",
		"09:00-09:00":               "is empty",
	} {
		if _, err := ParseHours(hours); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("ParseHours(%q) = %v, want an error with %q", hours, err, want)
		}
	}
}

func TestParseHoursAndTimezone(t *testing.T) {
	const base = "sinks: [{name: out, type: stdout}]\n"
	cfg, err := Parse([]byte(base+"timezone: Europe/Warsaw\nroutes: [{sinks: [out], match: {hours: [\"Sat,Sun\"], excludeHours: [\"Mon-Fri 09:00-17:00\"]}}]"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	m := cfg.Routes[0].Match
	if len(m.Hours) != 1 || m.Hours[0].String() != "Sat,Sun" || len(m.ExcludeHours) != 1 || m.IsZero() {
		t.Errorf("match = %+v, want the hours of the file", m)
	}
	if got := cfg.Location().String(); got != "Europe/Warsaw" {
		t.Errorf("location = %s, want Europe/Warsaw", got)
	}

	// Without a time zone the hours are UTC.
	cfg, err = Parse([]byte(base+"routes: [{sinks: [out]}]"), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Location() != time.UTC {
		t.Errorf("location = %s, want UTC", cfg.Location())
	}

	for file, want := range map[string]string{
		"timezone: Europe/Warszawa\nroutes: [{sinks: [out]}]":                `timezone: unknown time zone "Europe/Warszawa"`,
		"routes: [{sinks: [out], match: {hours: [\"Mon-Fri 9-17\"]}}]":       `cannot read "9-17"`,
		"routes: [{sinks: [out], match: {excludeHours: [\"25:00-26:00\"]}}]": `time "25:00"`,
		"routes: [{sinks: [out], match: {hours: [9]}}]":                      "hours must be a string",
	} {
		if _, err := Parse([]byte(base+file), env(nil)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Parse(%q) = %v, want an error with %q", file, err, want)
		}
	}
}
