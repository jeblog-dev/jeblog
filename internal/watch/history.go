package watch

import (
	"slices"
	"sync"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
)

// history remembers when events occurred lately, by what they are about and
// why. Kubernetes keeps one Event object per message and counts its repeats,
// and starts another object when it combines similar events, so no single
// object says how often something has been happening; the objects together
// do, as they change. The zero value is ready to use.
//
// The history starts with the process. What happened before is estimated
// from what the objects say, see since.
type history struct {
	mu     sync.Mutex
	series map[string]series
	swept  time.Time
}

// series is what is remembered under one key: the times of the
// occurrences, oldest first, and when something was last added.
type series struct {
	times []time.Time
	added time.Time
}

// add records occurrences under key and returns what is remembered for the
// key, oldest first. What is remembered goes by the times of the events, as
// a record is counted by its own time. now tells what is past, and so what
// can be forgotten.
func (h *history) add(key string, times []time.Time, now time.Time) []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.series == nil {
		h.series = make(map[string]series)
	}
	if now.Sub(h.swept) >= config.MaxFrequencyWithin/4 {
		h.swept = now
		for k, s := range h.series {
			// By when it was added to and not by the times it holds: one
			// that lies ahead would keep the key for as long as it does.
			if now.Sub(s.added) > config.MaxFrequencyWithin {
				delete(h.series, k)
			}
		}
	}

	// A new slice each time: the one returned before belongs to a record.
	s := slices.Concat(h.series[key].times, times)
	if len(s) == 0 {
		return nil
	}
	// Objects of the same kind of event are not seen in the order in which
	// the events occurred.
	if !slices.IsSortedFunc(s, time.Time.Compare) {
		slices.SortStableFunc(s, time.Time.Compare)
	}
	// A sender whose clock is ahead bears times that have not come. They
	// stay as they are, or its records would find nothing at their own
	// time, but they are kept apart from what has happened: they must not
	// push it out of what is remembered, however many they are and however
	// far ahead.
	ahead, _ := slices.BinarySearchFunc(s, now, func(t, now time.Time) int {
		if t.After(now) {
			return 1
		}
		return -1
	})
	if spare := len(s) - ahead - config.MaxFrequencyCount; spare > 0 {
		s = slices.Delete(s, ahead, ahead+spare)
	}
	from := max(ahead-config.MaxFrequencyCount, 0)
	if ahead > 0 {
		// Nothing has occurred later than now.
		horizon := s[ahead-1].Add(-config.MaxFrequencyWithin)
		for s[from].Before(horizon) {
			from++
		}
	}
	s = s[from:]
	h.series[key] = series{times: s, added: now}
	return s
}

// spread returns n occurrences between two sightings of an event: the last
// one at to, where the event says it was, and the ones that were not seen
// one by one evenly before it, back to from, the time of the sighting
// before. Only those that can still matter are returned.
func spread(from, to time.Time, n int) []time.Time {
	if n < 1 {
		// The time moved and the count did not: it occurred all the same.
		n = 1
	}
	gap := to.Sub(from)
	if gap < 0 {
		gap = 0
	}
	keep := min(n, config.MaxFrequencyCount)
	out := make([]time.Time, 0, keep)
	for i := n - keep + 1; i <= n; i++ {
		// to - gap*(n-i)/n, without overflowing for a large count.
		back := time.Duration(float64(gap) * float64(n-i) / float64(n))
		if back > config.MaxFrequencyWithin {
			continue
		}
		out = append(out, to.Add(-back))
	}
	return out
}

// get returns what is remembered for key, oldest first.
func (h *history) get(key string) []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.series[key].times
}

// since returns the occurrences of an event that is seen for the first time
// and says it has occurred n times from first to last. When they were is
// not known, and a guess must not make more of the latest past than there
// was: a replica that has watched all along knows, and a record that it
// drops for occurring seldom must not go out because another replica
// guessed. So the last one is where the event says it was and all the
// others are taken to be as old as they can be, at first. A stretch of
// time that ends at last or later and reaches back to first then holds
// them all, which is right, and a shorter one holds the last alone, which
// is never too many. One that ends before last must not be given them, see
// certain. Until the
// history has been watched for as long as a condition looks back, the
// condition can so take an event for a rarer one than it is.
func since(first, last time.Time, n int) []time.Time {
	switch {
	case n <= 1 || first.IsZero():
		return []time.Time{last}
	case !first.Before(last):
		// All of them at one time, as far as the event tells.
		return spread(last, last, n)
	case last.Sub(first) > config.MaxFrequencyWithin:
		// The others are too old to matter.
		return []time.Time{last}
	}
	out := make([]time.Time, min(n, config.MaxFrequencyCount))
	for i := range out {
		out[i] = first
	}
	out[len(out)-1] = last
	return out
}
