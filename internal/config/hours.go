package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Hours is a part of the week: days, a time of day, or both. It is written
// as "Mon-Fri 09:00-17:00", "Sat,Sun" or "22:00-06:00". A time of day that
// ends before it starts runs past midnight and belongs to the day it starts
// on: "Fri 22:00-06:00" ends on Saturday morning.
type Hours struct {
	days     [7]bool // indexed by time.Weekday
	from, to int     // minutes since midnight, from included, to excluded
	text     string
}

// ParseHours reads the written form of Hours.
func ParseHours(s string) (Hours, error) {
	h := Hours{to: 24 * 60, text: s}
	fields := strings.Fields(s)
	if len(fields) == 0 || len(fields) > 2 {
		return h, errors.New(`want days, a time of day or both, e.g. "Mon-Fri 09:00-17:00"`)
	}
	days, clock := "", ""
	for _, f := range fields {
		switch isClock := strings.Contains(f, ":"); {
		case isClock && clock == "":
			clock = f
		case !isClock && days == "":
			days = f
		default:
			return h, fmt.Errorf("cannot read %q: list days as Mon,Wed or Mon-Fri and write a time of day as 09:00-17:00", f)
		}
	}

	if days == "" {
		h.days = [7]bool{true, true, true, true, true, true, true}
	}
	for _, part := range strings.Split(days, ",") {
		if days == "" {
			break
		}
		first, last, isRange := strings.Cut(part, "-")
		a, err := weekday(first)
		if err != nil {
			return h, err
		}
		b := a
		if isRange {
			if b, err = weekday(last); err != nil {
				return h, err
			}
		}
		// A range may run over the end of the week: Fri-Mon.
		for d := a; ; d = (d + 1) % 7 {
			h.days[d] = true
			if d == b {
				break
			}
		}
	}

	if clock != "" {
		first, last, ok := strings.Cut(clock, "-")
		if !ok {
			return h, fmt.Errorf("time of day %q: want a start and an end, e.g. 09:00-17:00", clock)
		}
		var err error
		if h.from, err = minutes(first, false); err != nil {
			return h, err
		}
		if h.to, err = minutes(last, true); err != nil {
			return h, err
		}
		if h.from == h.to {
			return h, fmt.Errorf("time of day %q is empty; leave it out to mean the whole day", clock)
		}
	}
	return h, nil
}

var weekdays = map[string]time.Weekday{
	"sun": time.Sunday, "mon": time.Monday, "tue": time.Tuesday, "wed": time.Wednesday,
	"thu": time.Thursday, "fri": time.Friday, "sat": time.Saturday,
}

func weekday(s string) (time.Weekday, error) {
	name := strings.ToLower(s)
	// Monday is as good as Mon.
	for _, d := range []time.Weekday{0, 1, 2, 3, 4, 5, 6} {
		if name == strings.ToLower(d.String()) {
			return d, nil
		}
	}
	if d, ok := weekdays[name]; ok {
		return d, nil
	}
	return 0, fmt.Errorf("unknown day %q, want Mon, Tue, Wed, Thu, Fri, Sat or Sun", s)
}

// minutes reads HH:MM. Only the end of a time of day may be 24:00.
func minutes(s string, end bool) (int, error) {
	hh, mm, ok := strings.Cut(s, ":")
	h, errH := strconv.Atoi(hh)
	m, errM := strconv.Atoi(mm)
	if !ok || errH != nil || errM != nil || len(mm) != 2 || len(hh) == 0 || len(hh) > 2 ||
		h < 0 || m < 0 || m > 59 || h > 24 || (h == 24 && (m != 0 || !end)) {
		return 0, fmt.Errorf("time %q: want HH:MM between 00:00 and 23:59", s)
	}
	return h*60 + m, nil
}

// Contains reports whether t falls into the hours. The day and the time of
// day are those of t's own location.
func (h Hours) Contains(t time.Time) bool {
	day, minute := t.Weekday(), t.Hour()*60+t.Minute()
	if h.from < h.to {
		return h.days[day] && minute >= h.from && minute < h.to
	}
	// Past midnight: the evening of a listed day, or the morning after one.
	return (h.days[day] && minute >= h.from) || (h.days[(day+6)%7] && minute < h.to)
}

// String returns the hours as they were written.
func (h Hours) String() string { return h.text }

// UnmarshalJSON implements json.Unmarshaler.
func (h *Hours) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`hours must be a string such as "Mon-Fri 09:00-17:00"`)
	}
	v, err := ParseHours(s)
	if err != nil {
		return fmt.Errorf("hours %q: %w", s, err)
	}
	*h = v
	return nil
}

// MarshalJSON implements json.Marshaler.
func (h Hours) MarshalJSON() ([]byte, error) { return json.Marshal(h.text) }
