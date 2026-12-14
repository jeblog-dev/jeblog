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
	series map[string][]time.Time
	swept  time.Time
}

// add records occurrences under key and returns what is remembered for the
// key, oldest first. now is used only to forget what nothing has been added
// to for long; what is remembered goes by the times of the events.
func (h *history) add(key string, times []time.Time, now time.Time) []time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.series == nil {
		h.series = make(map[string][]time.Time)
	}
	if now.Sub(h.swept) >= config.MaxFrequencyWithin/4 {
		h.swept = now
		for k, s := range h.series {
			if now.Sub(s[len(s)-1]) > config.MaxFrequencyWithin {
				delete(h.series, k)
			}
		}
	}

	// A new slice each time: the one returned before belongs to a record.
	s := slices.Concat(h.series[key], times)
	if len(s) == 0 {
		return nil
	}
	// Objects of the same kind of event are not seen in the order in which
	// the events occurred.
	if !slices.IsSortedFunc(s, time.Time.Compare) {
		slices.SortStableFunc(s, time.Time.Compare)
	}
	horizon := s[len(s)-1].Add(-config.MaxFrequencyWithin)
	from := max(len(s)-config.MaxFrequencyCount, 0)
	for s[from].Before(horizon) {
		from++
	}
	s = s[from:]
	h.series[key] = s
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

// since returns the occurrences of an event that is seen for the first time
// and says it has occurred n times from first to last. When they were is not
// known, so they are taken to be evenly apart. For an event that has been
// repeating for hours and came in a burst just now that is too few of late:
// until the history has been watched for as long as a condition looks back,
// the condition can take such an event for a rarer one than it is.
func since(first, last time.Time, n int) []time.Time {
	switch {
	case n <= 1 || first.IsZero():
		return []time.Time{last}
	case !first.Before(last):
		// All of them at one time, as far as the event tells.
		return spread(last, last, n)
	}
	// One at first, the others evenly up to last.
	out := spread(first, last, n-1)
	if last.Sub(first) <= config.MaxFrequencyWithin && len(out) < config.MaxFrequencyCount {
		out = append([]time.Time{first}, out...)
	}
	return out
}
