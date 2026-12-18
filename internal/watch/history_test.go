package watch

import (
	"fmt"
	"math/rand"
	"slices"
	"sync"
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
// times are given as how long before now. It was written when it first
// occurred, as a sender does that is not held back.
func noMetrics(uid string, count int32, first, last time.Duration) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "checkout." + uid, UID: types.UID(uid),
			CreationTimestamp: metav1.NewTime(now.Add(-first))},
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
		// When the others were is not known: not lately, as far as anybody
		// can tell.
		{"repeating for hours", noMetrics("a", 301, 5*time.Hour, 0), 5 * time.Minute, 1},
		{"repeating for hours, the whole memory", noMetrics("a", 301, 5*time.Hour, 0), time.Hour, 1},
		{"repeating for half an hour", noMetrics("a", 31, 30*time.Minute, 0), 5 * time.Minute, 1},
		{"repeating for half an hour, all of it", noMetrics("a", 31, 30*time.Minute, 0), 31 * time.Minute, 31},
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
	want := []time.Duration{14 * time.Minute, 14 * time.Minute, 12 * time.Minute, 0}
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
	got = h.add("d", many, at(4*time.Hour))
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

var seldom = config.Match{
	Kinds:          []string{"event"},
	Reasons:        []string{"FailedGetResourceMetric"},
	EventFewerThan: config.Frequency{Count: 8, Within: config.Duration(5 * time.Minute)},
}

// outage feeds e one failure every 15 seconds from start to end before now,
// one by one, and returns the event as it is then.
func outage(e *Events, start, end time.Duration) *corev1.Event {
	var before *corev1.Event
	n := int32(0)
	for at := start; at > end; at -= 15 * time.Second {
		n++
		ev := noMetrics("a", n, start, at)
		e.Changed(before, ev)
		before = ev
	}
	return before
}

// A record goes out when one replica does not drop it. So a replica that
// has just started must not count more of the past than one that watched
// it: an outage that ended ten minutes ago is not in the last five.
func TestStartingReplicaCountsNoMoreThanARunningOne(t *testing.T) {
	for name, at := range map[string]time.Duration{
		"a blip before the replica started": 2 * time.Minute,
		"a blip it catches up on":           10 * time.Second,
	} {
		running, gotRunning := newEvents(t, []string{"Warning"})
		starting, gotStarting := newEvents(t, []string{"Warning"})
		// What occurred up to a minute ago is settled by the running replica.
		starting.Settled = func(_ string, last time.Time) bool { return last.Before(now.Add(-time.Minute)) }

		before := outage(running, 30*time.Minute, 10*time.Minute)
		blip := noMetrics("a", before.Count+1, 30*time.Minute, at)
		running.Changed(before, blip)
		starting.Observe(blip)
		// Another failure now, which both see happen.
		again := noMetrics("a", blip.Count+1, 30*time.Minute, 0)
		running.Changed(blip, again)
		starting.Changed(blip, again)

		a, b := (*gotRunning)[len(*gotRunning)-1], (*gotStarting)[len(*gotStarting)-1]
		if a.ID != b.ID {
			t.Fatalf("%s: not the same record: %s, %s", name, a.ID, b.ID)
		}
		was, is := a.Event.Occurred(a.Time, 5*time.Minute), b.Event.Occurred(b.Time, 5*time.Minute)
		if is > was || !route.Matches(seldom, a, time.UTC) || !route.Matches(seldom, b, time.UTC) {
			t.Errorf("%s: the running replica counts %d in 5m, the starting one %d; want both to drop the record", name, was, is)
		}
		for _, rec := range *gotStarting {
			if !route.Matches(seldom, rec, time.UTC) {
				t.Errorf("%s: the starting replica does not drop %s, which occurred %d times in 5m by its count",
					name, rec.ID, rec.Event.Occurred(rec.Time, 5*time.Minute))
			}
		}
	}
}

// An event that nothing was heard of for an hour is deleted, and made again
// when it occurs again: with the count and the first time it had. That is
// one occurrence, not all of them at once.
func TestEventThatIsMadeAgainIsNotAFlood(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler()
	before := outage(e, 106*time.Minute, 61*time.Minute)

	back := noMetrics("a", before.Count+1, 106*time.Minute, 0)
	back.UID = "a-again"
	handler.OnAdd(back, false)
	rec := (*got)[len(*got)-1]
	if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n != 1 || !route.Matches(seldom, rec, time.UTC) {
		t.Errorf("one failure after an hour of quiet counts as %d in 5m: %v", n, ago(rec))
	}
}

// A sender with a clock that is hours ahead does not make jeblog forget
// what happens now.
func TestTimeInTheFutureDoesNotHideWhatHappens(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.Changed(nil, noMetrics("x", 1, -2*time.Hour, -2*time.Hour))
	before := outage(e, 5*time.Minute, 15*time.Second)
	_ = before
	rec := (*got)[len(*got)-1]
	if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n < 19 || route.Matches(seldom, rec, time.UTC) {
		t.Errorf("19 failures in 5m count as %d and are dropped: %v", n, ago(rec))
	}
}

// The events that are there when jeblog starts are judged when all of them
// have been read: the same trouble is spread over several of them, and the
// list has them in the order of their names.
func TestStartupReadsTheWholeListBeforeItJudges(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler()
	// Nine failures in the last two minutes, under three messages.
	handler.OnAdd(noMetrics("a", 3, 120*time.Second, 0), true)
	handler.OnAdd(noMetrics("b", 3, 110*time.Second, 10*time.Second), true)
	handler.OnAdd(noMetrics("c", 3, 100*time.Second, 20*time.Second), true)
	if len(*got) != 0 {
		t.Fatalf("submitted %d records before the list was read", len(*got))
	}
	e.Started()
	if len(*got) != 3 {
		t.Fatalf("submitted %d records, want one for each event", len(*got))
	}
	newest := (*got)[0]
	if n := newest.Event.Occurred(newest.Time, 5*time.Minute); n != 9 || route.Matches(seldom, newest, time.UTC) {
		t.Errorf("the newest of nine failures in 2m counts %d and is dropped: %v", n, ago(newest))
	}
	e.Started()
	if len(*got) != 3 {
		t.Errorf("submitted %d records after starting twice, want three", len(*got))
	}

	// With nothing else to tell the end of the list by, the first event
	// that comes after it does.
	e, got = newEvents(t, []string{"Warning"})
	handler = e.Handler()
	listed := noMetrics("a", 3, 120*time.Second, 30*time.Second)
	handler.OnAdd(listed, true)
	handler.OnUpdate(listed, noMetrics("a", 4, 120*time.Second, 0))
	if len(*got) != 2 || (*got)[0].Event.Count != 3 || (*got)[1].Event.Count != 4 {
		t.Errorf("submitted %d records, want that of the list and then that of the update", len(*got))
	}
}

// Events about two things of one name are not counted together.
func TestHistoryTellsKindsApart(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	outage(e, 3*time.Minute, 15*time.Second)
	other := noMetrics("b", 1, 0, 0)
	other.InvolvedObject.Kind = "Deployment"
	e.Changed(nil, other)
	if rec := (*got)[len(*got)-1]; rec.Event.Occurred(rec.Time, 5*time.Minute) != 1 {
		t.Errorf("an event about a deployment is counted with those about the autoscaler of its name: %v", ago(rec))
	}
}

// What a record holds of the history is never written to again, however
// the history changes while the record is being matched.
func TestRecordsDoNotShareWithTheHistory(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	var before *corev1.Event
	var wg sync.WaitGroup
	for i := range 1500 {
		// Out of order now and then, so that the history sorts.
		at := time.Duration(1500-i) * time.Second
		if i%7 == 0 {
			at += 30 * time.Second
		}
		ev := noMetrics("a", int32(i+1), time.Hour, at)
		e.Changed(before, ev)
		before = ev
		rec := (*got)[len(*got)-1]
		wg.Go(func() {
			for range 20 {
				rec.Event.Occurred(rec.Time, time.Hour)
			}
		})
	}
	wg.Wait()
}

// A sender whose clock is ahead of jeblog's: a failure that lasts, one
// occurrence every 15 seconds, each bearing a time ahead of when it is
// seen. The record is counted by its own time, so what is remembered must
// go by the times of the events too.
func TestSenderWhoseClockIsAheadIsCountedInFull(t *testing.T) {
	for _, skew := range []time.Duration{0, 150 * time.Second, 6 * time.Minute, 2 * time.Hour} {
		e, got := newEvents(t, []string{"Warning"})
		clock := now
		e.Now = func() time.Time { return clock }
		var before *corev1.Event
		for i := range 20 {
			ago := 285*time.Second - time.Duration(i)*15*time.Second
			clock = now.Add(-ago)
			ev := noMetrics("a", int32(i+1), 285*time.Second-skew, ago-skew)
			e.Changed(before, ev)
			before = ev
		}
		rec := (*got)[len(*got)-1]
		if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n != 20 || route.Matches(seldom, rec, time.UTC) {
			t.Errorf("clock %v ahead: 20 failures in 4m45s count as %d in 5m, and the record is dropped: %v",
				skew, n, route.Matches(seldom, rec, time.UTC))
		}
	}
}

// One trouble under two messages, as an autoscaler has it, is remembered
// as one. A replica that starts judges each of the events it finds by what
// had occurred by the time of that event, as a replica that watched did,
// and not by all that the other event tells of since.
func TestStartingReplicaCountsNoMoreAcrossEvents(t *testing.T) {
	for name, every := range map[string]time.Duration{
		// Twelve in five minutes are reached in the end, by the lasting event.
		"a failure that lasts": 15 * time.Second,
		// Never more than seven in five minutes.
		"a failure that never comes thick": 45 * time.Second,
	} {
		odd := func() *corev1.Event { return noMetrics("b", 1, 510*time.Second, 510*time.Second) }

		running, gotRunning := newEvents(t, []string{"Warning"})
		var before *corev1.Event
		n := int32(0)
		for at := 9 * time.Minute; at >= 0; at -= every {
			if before != nil && at < 510*time.Second && at+every >= 510*time.Second {
				running.Changed(nil, odd())
			}
			n++
			ev := noMetrics("a", n, 9*time.Minute, at)
			running.Changed(before, ev)
			before = ev
		}
		watched := map[string]int{}
		for _, rec := range *gotRunning {
			watched[rec.ID] = rec.Event.Occurred(rec.Time, 5*time.Minute)
		}
		if watched["event/b/1"] == 0 || watched["event/b/1"] >= 12 {
			t.Fatalf("%s: the replica that watched counted %d for the odd event", name, watched["event/b/1"])
		}

		for _, order := range [][]*corev1.Event{{odd(), before}, {before, odd()}} {
			starting, gotStarting := newEvents(t, []string{"Warning"})
			handler := starting.Handler()
			for _, ev := range order {
				handler.OnAdd(ev, true)
			}
			starting.Started()
			if len(*gotStarting) != 2 {
				t.Fatalf("%s: the starting replica made %d records, want 2", name, len(*gotStarting))
			}
			for _, rec := range *gotStarting {
				if is := rec.Event.Occurred(rec.Time, 5*time.Minute); is > watched[rec.ID] {
					t.Errorf("%s: the starting replica counts %d for %s, the one that watched %d", name, is, rec.ID, watched[rec.ID])
				}
			}
		}
	}
}

// Two events that last occurred in the same second, as two messages of one
// trouble do. A replica that watched came by them one after the other, and
// the versions tell a starting one which was first.
func TestStartingReplicaTellsEventsOfOneSecondApart(t *testing.T) {
	long := func() *corev1.Event { return versioned(noMetrics("a", 11, 4*time.Minute, time.Minute), "101") }
	odd := func() *corev1.Event { return versioned(noMetrics("b", 1, time.Minute, time.Minute), "102") }
	for _, order := range [][]*corev1.Event{{long(), odd()}, {odd(), long()}} {
		e, got := newEvents(t, []string{"Warning"})
		handler := e.Handler()
		for _, ev := range order {
			handler.OnAdd(ev, true)
		}
		e.Started()
		counts := map[string]int{}
		for _, rec := range *got {
			counts[rec.ID] = rec.Event.Occurred(rec.Time, 5*time.Minute)
		}
		// The one that watched had not seen the odd one when it judged the
		// eleventh of the other, and had seen all eleven when the odd one came.
		if counts["event/a/11"] != 11 || counts["event/b/1"] != 12 {
			t.Errorf("counts = %v, want 11 for the event handled first and 12 for the other", counts)
		}
	}

	// Without versions nothing tells, and neither is given the other.
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler()
	handler.OnAdd(noMetrics("a", 11, 4*time.Minute, time.Minute), true)
	handler.OnAdd(noMetrics("b", 1, time.Minute, time.Minute), true)
	e.Started()
	for _, rec := range *got {
		if n, own := rec.Event.Occurred(rec.Time, 5*time.Minute), int(rec.Event.Count); n > own+1 {
			t.Errorf("%s counts %d, though nothing tells that the other event was before it", rec.ID, n)
		}
	}
}

// Of an event that went on occurring after the one at hand, the first
// occurrence is counted when it was before, and nothing else.
func TestStartingReplicaCountsWhatIsCertain(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler()
	// Three by two minutes ago; the other began three minutes ago and has
	// occurred eight times since, the last time just now.
	handler.OnAdd(versioned(noMetrics("a", 3, 4*time.Minute, 2*time.Minute), "101"), true)
	handler.OnAdd(versioned(noMetrics("b", 8, 3*time.Minute, 0), "102"), true)
	// One that began only after the first had last occurred says nothing of before.
	handler.OnAdd(versioned(noMetrics("c", 5, time.Minute, 30*time.Second), "103"), true)
	e.Started()
	want := map[string][]time.Duration{
		"event/a/3": {4 * time.Minute, 4 * time.Minute, 3 * time.Minute, 2 * time.Minute},
		"event/c/5": {4 * time.Minute, 4 * time.Minute, 3 * time.Minute, 2 * time.Minute, time.Minute, time.Minute, time.Minute, time.Minute, 30 * time.Second},
	}
	for _, rec := range *got {
		if w, ok := want[rec.ID]; ok && !same(ago(rec), w) {
			t.Errorf("%s is given %v, want %v", rec.ID, ago(rec), w)
		}
	}
	if len(*got) != 3 {
		t.Errorf("%d records, want 3", len(*got))
	}
}

// A sender that writes an event for each occurrence: a start costs no more
// than can be remembered, and a record holds no more than its own.
func TestStartingReplicaRemembersNoMoreThanItCan(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.MaxAge = time.Hour
	handler := e.Handler()
	const events = config.MaxFrequencyCount + 500
	// The list has them in no order.
	for _, i := range rand.New(rand.NewSource(1)).Perm(events) {
		ago := time.Duration(events-i) * time.Second
		handler.OnAdd(versioned(noMetrics(fmt.Sprint("e", i), 2, ago, ago), fmt.Sprint(1000+i)), true)
	}
	e.Started()
	if len(*got) != events {
		t.Fatalf("%d records, want %d", len(*got), events)
	}
	newest := (*got)[0]
	for _, rec := range *got {
		if rec.Time.After(newest.Time) {
			newest = rec
		}
	}
	recent := newest.Event.Recent
	// Room for a few more is how a copy comes; room for all that was put
	// together for the record is not.
	if len(recent) != config.MaxFrequencyCount || cap(recent) > config.MaxFrequencyCount*11/10 {
		t.Fatalf("the newest record holds %d occurrences in room for %d, want %d", len(recent), cap(recent), config.MaxFrequencyCount)
	}
	if !recent[len(recent)-1].Equal(newest.Time) || now.Sub(recent[0]) > (config.MaxFrequencyCount/2+1)*time.Second {
		t.Errorf("the newest record holds what occurred from %v to %v before now, want the latest", now.Sub(recent[0]), now.Sub(recent[len(recent)-1]))
	}
	if n := newest.Event.Occurred(newest.Time, 10*time.Second); n != 20 {
		t.Errorf("two each second count as %d in 10s", n)
	}
}

// A sender that is held back does not write an occurrence when it happens,
// and writes the event later, with the count and the time of what nobody
// was told of. A replica that watched did not know of it either, when it
// judged what occurred in between.
func TestStartingReplicaDoesNotCountWhatWasWrittenLater(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler()
	// Seven by a minute ago.
	handler.OnAdd(versioned(noMetrics("a", 7, 4*time.Minute, time.Minute), "107"), true)
	// First two minutes ago, by its own account, and written 30 seconds ago.
	late := versioned(noMetrics("b", 2, 2*time.Minute, 30*time.Second), "108")
	late.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Second))
	handler.OnAdd(late, true)
	// One that does not say when it was written is not taken to have been there.
	unsaid := versioned(noMetrics("c", 2, 2*time.Minute, 20*time.Second), "109")
	unsaid.CreationTimestamp = metav1.Time{}
	handler.OnAdd(unsaid, true)
	e.Started()
	for _, rec := range *got {
		if rec.ID == "event/a/7" {
			if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n != 7 {
				t.Errorf("%s counts %d in 5m, want its own 7: %v", rec.ID, n, ago(rec))
			}
			return
		}
	}
	t.Fatal("no record of the event that was written in time")
}

// Some events bear their times to the second and others to the microsecond.
// One of each in the same second: nothing tells which was first.
func TestStartingReplicaTakesTheSameSecondForATie(t *testing.T) {
	for name, version := range map[string][2]string{"with versions": {"1009", "1010"}, "without": {"", ""}} {
		fine := noMetrics("fine", 0, time.Minute, time.Minute)
		fine.FirstTimestamp, fine.LastTimestamp = metav1.Time{}, metav1.Time{}
		fine.EventTime = metav1.NewMicroTime(now.Add(-time.Minute + 288*time.Millisecond))
		fine.ResourceVersion = version[0]
		// Half a second later, and by its own account at the start of the second.
		coarse := versioned(noMetrics("coarse", 3, time.Minute, time.Minute), version[1])
		// Whenever it says it was written: its sender's clock may be ahead.
		coarse.CreationTimestamp = metav1.NewTime(now.Add(-2 * time.Minute))

		e, got := newEvents(t, []string{"Warning"})
		handler := e.Handler()
		handler.OnAdd(coarse, true)
		handler.OnAdd(fine, true)
		e.Started()
		for _, rec := range *got {
			if rec.ID == "event/fine/1" {
				if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n != 1 {
					t.Errorf("%s: %s counts %d, want 1: the other event was not before it", name, rec.ID, n)
				}
			}
		}
		if len(*got) != 2 {
			t.Errorf("%s: %d records, want 2", name, len(*got))
		}
	}
}

// An event that fills what can be remembered by itself still counts the
// others that were before it, each by its last occurrence.
func TestStartingReplicaCountsTheOthersOfAFullEvent(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.MaxAge = time.Hour
	handler := e.Handler()
	handler.OnAdd(versioned(noMetrics("full", config.MaxFrequencyCount, 30*time.Minute, time.Minute), "500"), true)
	for i := range 20 {
		ago := time.Minute + time.Duration(i+1)*time.Second
		handler.OnAdd(versioned(noMetrics(fmt.Sprint("o", i), 3, 10*time.Minute, ago), fmt.Sprint(400+i)), true)
	}
	e.Started()
	for _, rec := range *got {
		if rec.ID == fmt.Sprintf("event/full/%d", config.MaxFrequencyCount) {
			if n := rec.Event.Occurred(rec.Time, time.Minute); n != 21 {
				t.Errorf("%s counts %d in the minute before it, want its own and the 20 others", rec.ID, n)
			}
			return
		}
	}
	t.Fatal("no record of the event that fills what is remembered")
}

// Whatever the events are and in whatever order the list has them, a
// starting replica counts no more for a record than a replica that watched
// did: also when events occurred in the same second, when a sender was
// held back and wrote an event late, when some events bear finer times
// than others, and when the versions tell nothing.
func TestStartingReplicaNeverCountsMore(t *testing.T) {
	type occurred struct {
		event int
		at    time.Time
		seen  bool
	}
	for _, c := range []struct {
		name               string
		versions, heldBack bool
		fine               int // out of ten events, how many bear microseconds
	}{
		{"written at once", true, false, 0},
		{"held back", true, true, 0},
		{"times of two kinds", true, true, 3},
		{"without versions", false, true, 3},
	} {
		for seed := range int64(300) {
			rng := rand.New(rand.NewSource(seed))
			var all []occurred
			events := 1 + rng.Intn(4)
			fine := make([]bool, events)
			for ev := range events {
				fine[ev] = rng.Intn(10) < c.fine
				for range 1 + rng.Intn(25) {
					// Within two minutes, so that many fall into one second.
					at := now.Add(-time.Duration(rng.Intn(120))*time.Second - time.Duration(rng.Intn(1000))*time.Millisecond)
					all = append(all, occurred{ev, at, rng.Intn(10) < 7})
				}
			}
			slices.SortStableFunc(all, func(a, b occurred) int { return a.at.Compare(b.at) })

			running, gotRunning := newEvents(t, []string{"Warning"})
			running.MaxAge = time.Hour
			clock := now
			running.Now = func() time.Time { return clock }
			first := make([]time.Time, events)
			count := make([]int32, events)
			state := make([]*corev1.Event, events)
			for version, o := range all {
				count[o.event]++
				if count[o.event] == 1 {
					first[o.event] = o.at
				}
				// Held back by the sender; the next one bears the count.
				if !o.seen && (count[o.event] > 1 || c.heldBack) {
					continue
				}
				clock = o.at
				ev := noMetrics(fmt.Sprint("e", o.event), count[o.event], 0, 0)
				if fine[o.event] {
					ev.Count, ev.FirstTimestamp, ev.LastTimestamp = 0, metav1.Time{}, metav1.Time{}
					ev.EventTime = metav1.NewMicroTime(first[o.event])
					if count[o.event] > 1 {
						ev.Series = &corev1.EventSeries{Count: count[o.event], LastObservedTime: metav1.NewMicroTime(o.at)}
					}
				} else {
					ev.FirstTimestamp = metav1.NewTime(first[o.event].Truncate(time.Second))
					ev.LastTimestamp = metav1.NewTime(o.at.Truncate(time.Second))
				}
				ev.CreationTimestamp = metav1.NewTime(o.at.Truncate(time.Second))
				if state[o.event] != nil {
					ev.CreationTimestamp = state[o.event].CreationTimestamp
				}
				if c.versions {
					ev.ResourceVersion = fmt.Sprint(1000 + version)
				}
				running.Changed(state[o.event], ev)
				state[o.event] = ev
			}
			watched := map[string]*model.Record{}
			for _, rec := range *gotRunning {
				watched[rec.ID] = rec
			}

			starting, gotStarting := newEvents(t, []string{"Warning"})
			starting.MaxAge = time.Hour
			handler := starting.Handler()
			written := 0
			for _, ev := range rng.Perm(events) {
				if state[ev] != nil {
					handler.OnAdd(state[ev], true)
					written++
				}
			}
			starting.Started()
			if len(*gotStarting) != written {
				t.Fatalf("%s, seed %d: %d records for %d events", c.name, seed, len(*gotStarting), written)
			}
			for _, rec := range *gotStarting {
				was := watched[rec.ID]
				if was == nil {
					t.Fatalf("%s, seed %d: the replica that watched made no record %s", c.name, seed, rec.ID)
				}
				for _, within := range []time.Duration{10 * time.Second, time.Minute, 5 * time.Minute} {
					if is, had := rec.Event.Occurred(rec.Time, within), was.Event.Occurred(was.Time, within); is > had {
						t.Fatalf("%s, seed %d: the starting replica counts %d in %v for %s, the one that watched %d",
							c.name, seed, is, within, rec.ID, had)
					}
				}
			}
		}
	}
}

// Times that lie ahead, however many, do not push what really happens out
// of what is remembered.
func TestTimesAheadDoNotCrowdOutWhatHappens(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	// One event that says it has occurred a thousand times, years from now.
	e.Changed(nil, noMetrics("x", config.MaxFrequencyCount, -70*365*24*time.Hour, -70*365*24*time.Hour))
	outage(e, 5*time.Minute, 15*time.Second)
	rec := (*got)[len(*got)-1]
	if n := rec.Event.Occurred(rec.Time, 5*time.Minute); n < 19 || route.Matches(seldom, rec, time.UTC) {
		t.Errorf("19 failures in 5m count as %d and are dropped", n)
	}
	ahead := 0
	for _, at := range rec.Event.Recent {
		if at.After(now) {
			ahead++
		}
	}
	if ahead > config.MaxFrequencyCount || len(rec.Event.Recent) > 2*config.MaxFrequencyCount {
		t.Errorf("%d times remembered, %d of them ahead", len(rec.Event.Recent), ahead)
	}

	// More of them than can be remembered: the latest stay.
	var h history
	var times []time.Time
	for i := range config.MaxFrequencyCount + 10 {
		times = append(times, now.Add(time.Duration(i+1)*time.Hour))
	}
	kept := h.add("k", times, now)
	if len(kept) != config.MaxFrequencyCount || !kept[len(kept)-1].Equal(times[len(times)-1]) {
		t.Errorf("%d of the times ahead are kept, to %v; want the latest %d", len(kept), kept[len(kept)-1], config.MaxFrequencyCount)
	}
}

// What bears a time ahead is forgotten like anything else, once nothing
// has been added to it for long.
func TestTimeAheadIsForgottenToo(t *testing.T) {
	var h history
	h.add("ahead", []time.Time{now.Add(-time.Minute), now.Add(1000 * time.Hour)}, now)
	h.add("other", []time.Time{now}, now.Add(config.MaxFrequencyWithin/2))
	if got := h.get("ahead"); len(got) != 2 {
		t.Fatalf("remembered %v half way, want both times", got)
	}
	h.add("other", []time.Time{now}, now.Add(config.MaxFrequencyWithin+time.Minute))
	if got := h.get("ahead"); got != nil {
		t.Errorf("remembered %v after more than %v with nothing added", got, config.MaxFrequencyWithin)
	}
}
