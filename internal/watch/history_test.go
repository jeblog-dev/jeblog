package watch

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/route"
)

// noMetrics is what an autoscaler says when it cannot read its metrics. The
// times are given as how long before now.
func noMetrics(uid string, count int32, first, last time.Duration) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: "shop", Name: "checkout." + uid, UID: types.UID(uid)},
		InvolvedObject: corev1.ObjectReference{Kind: "HorizontalPodAutoscaler", Namespace: "shop", Name: "checkout", UID: "hpa-1"},
		Type:           "Warning",
		Reason:         "FailedGetResourceMetric",
		Message:        "failed to get cpu utilization: " + uid,
		Count:          count,
		FirstTimestamp: metav1.NewTime(now.Add(-first)),
		LastTimestamp:  metav1.NewTime(now.Add(-last)),
		Source:         corev1.EventSource{Component: "horizontal-pod-autoscaler"},
	}
}

// ago lists the remembered occurrences as how long before now they were.
func ago(rec *model.Record) []time.Duration {
	var out []time.Duration
	for _, t := range rec.Event.Recent {
		out = append(out, now.Sub(t))
	}
	return out
}

func same(a, b []time.Duration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestEventsSayHowOftenTheyHaveOccurred(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})

	first := noMetrics("a", 1, 60*time.Second, 60*time.Second)
	second := noMetrics("a", 2, 60*time.Second, 45*time.Second)
	third := noMetrics("a", 3, 60*time.Second, 30*time.Second)
	e.Changed(nil, first)
	e.Changed(first, second)
	e.Changed(second, third)
	// Something else about the object changed: not an occurrence.
	e.Changed(third, third)

	if len(*got) != 3 {
		t.Fatalf("submitted %d records, want 3", len(*got))
	}
	for i, want := range [][]time.Duration{
		{60 * time.Second},
		{60 * time.Second, 45 * time.Second},
		{60 * time.Second, 45 * time.Second, 30 * time.Second},
	} {
		if have := ago((*got)[i]); !same(have, want) {
			t.Errorf("record %d remembers %v, want %v", i, have, want)
		}
	}
	// What a record was given does not change when the event occurs again.
	if n := (*got)[0].Event.Occurred((*got)[0].Time, time.Hour); n != 1 {
		t.Errorf("the first record counts %d occurrences, want 1", n)
	}
	if n := (*got)[2].Event.Occurred((*got)[2].Time, 20*time.Second); n != 2 {
		t.Errorf("the third record counts %d occurrences in 20s, want 2", n)
	}
}

// Kubernetes keeps an object per message and another for those it combines,
// so the same trouble is spread over several of them.
func TestOccurrencesAreCountedAcrossEventObjects(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})

	e.Changed(nil, noMetrics("a", 1, 50*time.Second, 50*time.Second))
	e.Changed(nil, noMetrics("b", 1, 40*time.Second, 40*time.Second))

	other := noMetrics("c", 1, 35*time.Second, 35*time.Second)
	other.Reason = "FailedComputeMetricsReplicas"
	e.Changed(nil, other)
	elsewhere := noMetrics("d", 1, 30*time.Second, 30*time.Second)
	elsewhere.InvolvedObject.Name = "cart"
	e.Changed(nil, elsewhere)
	abroad := noMetrics("e", 1, 25*time.Second, 25*time.Second)
	abroad.InvolvedObject.Namespace = "blog"
	e.Changed(nil, abroad)

	// An object that turns up late with an earlier occurrence.
	e.Changed(nil, noMetrics("f", 1, 45*time.Second, 45*time.Second))

	for i, want := range [][]time.Duration{
		{50 * time.Second},
		{50 * time.Second, 40 * time.Second},
		{35 * time.Second},
		{30 * time.Second},
		{25 * time.Second},
		{50 * time.Second, 45 * time.Second, 40 * time.Second},
	} {
		if have := ago((*got)[i]); !same(have, want) {
			t.Errorf("record %d remembers %v, want %v", i, have, want)
		}
	}
	// The late one counts what happened up to it, not what came after.
	if n := (*got)[5].Event.Occurred((*got)[5].Time, time.Minute); n != 2 {
		t.Errorf("counted %d occurrences up to the late one, want 2", n)
	}
}

// Changes that were not seen one by one, as after a reconnect, are put
// evenly between the two that were.
func TestMissedOccurrencesAreSpread(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})

	before := noMetrics("a", 2, 10*time.Minute, 40*time.Second)
	e.Changed(before, noMetrics("a", 6, 10*time.Minute, 0))
	want := []time.Duration{30 * time.Second, 20 * time.Second, 10 * time.Second, 0}
	if have := ago((*got)[0]); !same(have, want) {
		t.Errorf("remembers %v, want %v", have, want)
	}

	// Timestamps have whole seconds; several occurrences share one.
	e, got = newEvents(t, []string{"Warning"})
	e.Changed(noMetrics("a", 2, time.Minute, 0), noMetrics("a", 5, time.Minute, 0))
	if have := ago((*got)[0]); !same(have, []time.Duration{0, 0, 0}) {
		t.Errorf("remembers %v, want three at the same time", have)
	}

	// A count that did not move with the time is still an occurrence.
	e, got = newEvents(t, []string{"Warning"})
	e.Changed(noMetrics("a", 5, time.Minute, 10*time.Second), noMetrics("a", 5, time.Minute, 0))
	if have := ago((*got)[0]); !same(have, []time.Duration{0}) {
		t.Errorf("remembers %v, want one", have)
	}
}

// An event that is seen for the first time tells how often it occurred and
// from when to when, which is all there is to go by.
func TestHistoryOfAnEventSeenForTheFirstTime(t *testing.T) {
	cases := []struct {
		name   string
		ev     *corev1.Event
		within time.Duration
		want   int
	}{
		{"a burst that has just begun", noMetrics("a", 10, time.Minute, 0), 5 * time.Minute, 10},
		{"all at one time", noMetrics("a", 4, 0, 0), 5 * time.Minute, 4},
		// 301 occurrences in five hours are one a minute.
		{"repeating for hours", noMetrics("a", 301, 5*time.Hour, 0), 5 * time.Minute, 5},
		{"repeating for hours, the whole memory", noMetrics("a", 301, 5*time.Hour, 0), time.Hour, 60},
		{"once", noMetrics("a", 1, 0, 0), 5 * time.Minute, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, got := newEvents(t, []string{"Warning"})
			e.Observe(tc.ev)
			rec := (*got)[0]
			if n := rec.Event.Occurred(rec.Time, tc.within); n != tc.want {
				t.Errorf("counted %d occurrences, want %d: %v", n, tc.want, ago(rec))
			}
		})
	}

	// Without a first time there is no telling when the others were.
	e, got := newEvents(t, []string{"Warning"})
	undated := noMetrics("a", 40, 0, 0)
	undated.FirstTimestamp = metav1.Time{}
	e.Observe(undated)
	if have := ago((*got)[0]); !same(have, []time.Duration{0}) {
		t.Errorf("remembers %v, want only the occurrence itself", have)
	}
}

// What is too old to report at startup still counts towards how often the
// event has been occurring.
func TestEventsTooOldToReportAreRemembered(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})

	old := noMetrics("a", 3, 14*time.Minute, 12*time.Minute)
	e.Observe(old)
	if len(*got) != 0 {
		t.Fatalf("submitted %d records for an event older than maxAge, want none", len(*got))
	}
	e.Changed(old, noMetrics("a", 4, 14*time.Minute, 0))
	want := []time.Duration{14 * time.Minute, 13 * time.Minute, 12 * time.Minute, 0}
	if have := ago((*got)[0]); !same(have, want) {
		t.Errorf("remembers %v, want %v", have, want)
	}

	// An event of a type that is not collected is not remembered either.
	normal := noMetrics("b", 1, time.Minute, time.Minute)
	normal.Type = "Normal"
	e.Observe(normal)
	e.Changed(nil, noMetrics("c", 1, 0, 0))
	if have := ago((*got)[1]); len(have) != 5 {
		t.Errorf("remembers %v, want the four from before and this one", have)
	}
}

func TestHistoryForgets(t *testing.T) {
	var h history
	at := func(d time.Duration) time.Time { return now.Add(d) }

	h.add("a", []time.Time{at(0), at(10 * time.Minute)}, at(10*time.Minute))
	h.add("b", []time.Time{at(50 * time.Minute)}, at(50*time.Minute))
	// What is older than the memory is long goes when something newer comes.
	got := h.add("a", []time.Time{at(65 * time.Minute)}, at(65*time.Minute))
	if len(got) != 2 || !got[0].Equal(at(10*time.Minute)) {
		t.Errorf("remembers %v, want the last two", got)
	}
	// And all of it when nothing has come for that long.
	h.add("c", []time.Time{at(3 * time.Hour)}, at(3*time.Hour))
	if len(h.series) != 1 {
		t.Errorf("%d series are remembered, want only the one that is still occurring", len(h.series))
	}
	if got := h.add("a", nil, at(3*time.Hour)); got != nil {
		t.Errorf("remembers %v of what was forgotten", got)
	}

	// No more is kept than a condition can ask for.
	many := make([]time.Time, config.MaxFrequencyCount+10)
	for i := range many {
		many[i] = at(3*time.Hour + time.Duration(i)*time.Millisecond)
	}
	got = h.add("d", many, at(3*time.Hour))
	if len(got) != config.MaxFrequencyCount || !got[len(got)-1].Equal(many[len(many)-1]) {
		t.Errorf("remembers %d occurrences, want the newest %d", len(got), config.MaxFrequencyCount)
	}
	if got := spread(at(0), at(time.Minute), 1_000_000); len(got) != config.MaxFrequencyCount || !got[len(got)-1].Equal(at(time.Minute)) {
		t.Errorf("spread returned %d occurrences, want the newest %d", len(got), config.MaxFrequencyCount)
	}
}

// The whole of it: an autoscaler that fails every 15 seconds is dropped
// until it has failed 8 times in 5 minutes, and a gap of a few attempts an
// hour later starts from nothing although it is the same event to Kubernetes.
func TestAGapIsToldFromAnOutage(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	few := config.Match{
		Kinds:          []string{"event"},
		Reasons:        []string{"FailedGetResourceMetric"},
		EventFewerThan: config.Frequency{Count: 8, Within: config.Duration(5 * time.Minute)},
	}
	start := 2 * time.Hour
	fail := func(count int32, after time.Duration) *corev1.Event {
		return noMetrics("a", count, start, start-after)
	}

	var before *corev1.Event
	var dropped []bool
	occur := func(ev *corev1.Event) {
		e.Changed(before, ev)
		before = ev
		dropped = append(dropped, route.Matches(few, (*got)[len(*got)-1], time.UTC))
	}
	for i := range 10 {
		occur(fail(int32(i+1), time.Duration(i)*15*time.Second))
	}
	for i := range 3 {
		occur(fail(int32(11+i), time.Hour+time.Duration(i)*15*time.Second))
	}

	want := []bool{true, true, true, true, true, true, true, false, false, false, true, true, true}
	for i := range want {
		if dropped[i] != want[i] {
			t.Errorf("occurrence %d: dropped = %v, want %v", i+1, dropped[i], want[i])
		}
	}
	// By its first occurrence the event is an hour old when it comes back.
	young := config.Match{EventYoungerThan: config.Duration(5 * time.Minute)}
	if route.Matches(young, (*got)[10], time.UTC) {
		t.Error("eventYoungerThan takes the event that came back for a new one")
	}
}
