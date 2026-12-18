package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeblog-dev/jeblog/internal/claim"
	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/metrics"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/route"
	"github.com/jeblog-dev/jeblog/internal/sink"
)

// store is what the replicas share: the API server, in miniature.
type store struct {
	mu     sync.Mutex
	claims map[string]*held
	fail   error
}

type held struct {
	holder string
	owner  string
	until  time.Time
	done   bool
}

func newStore() *store { return &store{claims: map[string]*held{}} }

// replica is the view one replica has of the store.
type replica struct {
	*store
	id string
}

func (r replica) Acquire(_ context.Context, key string, ttl time.Duration) (claim.State, time.Duration, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return 0, 0, r.fail
	}
	if h, ok := r.claims[key]; ok && time.Now().Before(h.until) {
		if h.done {
			return claim.Done, 0, nil
		}
		return claim.InProgress, time.Until(h.until), nil
	}
	r.claims[key] = &held{holder: r.id, until: time.Now().Add(ttl)}
	return claim.Acquired, 0, nil
}

func (r replica) Renew(_ context.Context, key string, ttl time.Duration) error {
	return r.update(key, ttl, false)
}

func (r replica) Complete(_ context.Context, key string, retention time.Duration) error {
	return r.update(key, retention, true)
}

func (r replica) update(key string, ttl time.Duration, done bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.claims[key]
	if !ok || h.holder != r.id {
		return claim.ErrLost
	}
	h.until, h.done = time.Now().Add(ttl), done
	return nil
}

func (r replica) Throttle(_ context.Context, key, owner string, window time.Duration) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return false, r.fail
	}
	if h, ok := r.claims[key]; ok && time.Now().Before(h.until) {
		return h.owner == owner, nil
	}
	r.claims[key] = &held{holder: r.id, owner: owner, until: time.Now().Add(window), done: true}
	return true, nil
}

// claim returns a copy of the claim on key, and whether there is one.
func (s *store) claim(key string) (held, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	h, ok := s.claims[key]
	if !ok {
		return held{}, false
	}
	return *h, true
}

// recorder is a sink that remembers what it was sent.
type recorder struct {
	mu    sync.Mutex
	got   []*model.Record
	fail  func(n int) error // n is the 1-based number of the call
	calls int
	block chan struct{}
}

func (r *recorder) Send(ctx context.Context, rec *model.Record) error {
	r.mu.Lock()
	r.calls++
	n, block := r.calls, r.block
	r.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if r.fail != nil {
		if err := r.fail(n); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, rec)
	return nil
}

func (r *recorder) count() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.got) }

func routesAll(sinks ...string) []config.Route {
	return []config.Route{{Name: "all", Sinks: sinks}}
}

type harness struct {
	t      *testing.T
	pipe   *Pipeline
	m      *metrics.Metrics
	cancel context.CancelFunc
	done   chan struct{}
	ctx    context.Context
}

func start(t *testing.T, c claim.Claimer, routes []config.Route, sinks map[string]sink.Sink, ttl time.Duration) *harness {
	t.Helper()
	return startWith(t, c, routes, sinks, ttl, nil)
}

func startWith(t *testing.T, c claim.Claimer, routes []config.Route, sinks map[string]sink.Sink, ttl time.Duration, adjust func(*Options)) *harness {
	t.Helper()
	m := metrics.New("test", nil)
	opts := Options{
		Router:       route.New(&config.Config{Routes: routes}),
		Claimer:      c,
		Sinks:        sinks,
		Metrics:      m,
		ClaimTTL:     ttl,
		Retention:    time.Hour,
		DrainTimeout: 2 * time.Second,
		Backoff:      func(int) time.Duration { return time.Millisecond },
		RetryWait:    func(int) time.Duration { return 20 * time.Millisecond },
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if adjust != nil {
		adjust(&opts)
	}
	p := New(opts)
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{t: t, pipe: p, m: m, cancel: cancel, done: make(chan struct{}), ctx: ctx}
	go func() { defer close(h.done); p.Run(ctx) }()
	t.Cleanup(h.stop)
	return h
}

func (h *harness) stop() {
	h.cancel()
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		h.t.Error("the pipeline did not stop")
	}
}

func (h *harness) submit(rec *model.Record) { h.pipe.Submit(h.ctx, rec, nil) }

func crash(id string) *model.Record {
	return &model.Record{ID: id, Kind: model.KindCrash, Namespace: "shop", Workload: "Deployment/checkout",
		Container: "app", Reason: "Error", Crash: &model.Crash{}}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestEachRecordIsDeliveredOnceAcrossReplicas(t *testing.T) {
	st := newStore()
	out := &recorder{}
	sinks := map[string]sink.Sink{"out": out}
	a := start(t, replica{st, "a"}, routesAll("out"), sinks, time.Minute)
	b := start(t, replica{st, "b"}, routesAll("out"), sinks, time.Minute)

	const n = 200
	var wg sync.WaitGroup
	for _, h := range []*harness{a, b} {
		wg.Go(func() {
			for i := range n {
				h.submit(crash(fmt.Sprintf("crash-%d", i)))
			}
		})
	}
	wg.Wait()

	eventually(t, "all records", func() bool { return out.count() >= n })
	a.stop()
	b.stop()
	if got := out.count(); got != n {
		t.Fatalf("delivered %d records, want %d", got, n)
	}
	seen := map[string]bool{}
	for _, rec := range out.got {
		if seen[rec.ID] {
			t.Fatalf("record %s was delivered twice", rec.ID)
		}
		seen[rec.ID] = true
	}
}

func TestRecordIsTakenOverWhenTheClaimingReplicaDies(t *testing.T) {
	st := newStore()
	// Another replica claimed the record and died before delivering it.
	st.claims["record/crash-1"] = &held{holder: "dead", until: time.Now().Add(80 * time.Millisecond)}
	out := &recorder{}
	h := start(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, 80*time.Millisecond)

	h.submit(crash("crash-1"))
	time.Sleep(30 * time.Millisecond)
	if out.count() != 0 {
		t.Fatal("the record was delivered while another replica held it")
	}
	eventually(t, "the takeover", func() bool { return out.count() == 1 })
	eventually(t, "the claim to be completed", func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		c := st.claims["record/crash-1"]
		return c.holder == "a" && c.done
	})
}

func TestRecordDeliveredByAnotherReplicaIsDropped(t *testing.T) {
	st := newStore()
	st.claims["record/crash-1"] = &held{holder: "b", until: time.Now().Add(time.Hour), done: true}
	out := &recorder{}
	h := start(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, 50*time.Millisecond)

	h.submit(crash("crash-1"))
	h.submit(crash("crash-2"))
	eventually(t, "the other record", func() bool { return out.count() == 1 })
	time.Sleep(150 * time.Millisecond)
	if out.count() != 1 || out.got[0].ID != "crash-2" {
		t.Fatalf("delivered %d records, want only crash-2", out.count())
	}
}

func TestSlowDeliveryKeepsItsClaim(t *testing.T) {
	st := newStore()
	slow := &recorder{block: make(chan struct{})}
	other := &recorder{}
	ttl := 60 * time.Millisecond
	a := start(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": slow}, ttl)

	a.submit(crash("crash-1"))
	eventually(t, "the delivery to start", func() bool { slow.mu.Lock(); defer slow.mu.Unlock(); return slow.calls == 1 })

	// A second replica sees the same record while the first is still sending.
	b := start(t, replica{st, "b"}, routesAll("out"), map[string]sink.Sink{"out": other}, ttl)
	b.submit(crash("crash-1"))
	time.Sleep(5 * ttl)
	if other.count() != 0 {
		t.Fatal("a slow delivery was taken over although its replica was alive")
	}
	close(slow.block)
	eventually(t, "the slow delivery", func() bool { return slow.count() == 1 })
	time.Sleep(3 * ttl)
	if other.count() != 0 {
		t.Fatal("the record was delivered twice")
	}
}

func TestDeliveryIsRetried(t *testing.T) {
	out := &recorder{fail: func(n int) error {
		if n < 3 {
			return errors.New("temporary")
		}
		return nil
	}}
	h := start(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute)
	h.submit(crash("crash-1"))
	eventually(t, "the delivery", func() bool { return out.count() == 1 })
	if out.calls != 3 {
		t.Errorf("sink was called %d times, want 3", out.calls)
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	bad := &recorder{fail: func(int) error { return &sink.PermanentError{Err: errors.New("invalid_auth")} }}
	good := &recorder{}
	st := newStore()
	h := start(t, replica{st, "a"}, routesAll("bad", "good"), map[string]sink.Sink{"bad": bad, "good": good}, time.Minute)
	h.submit(crash("crash-1"))
	eventually(t, "the working sink", func() bool { return good.count() == 1 })
	eventually(t, "the claim to be completed", func() bool {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.claims["record/crash-1"].done
	})
	bad.mu.Lock()
	defer bad.mu.Unlock()
	if bad.calls != 1 {
		t.Errorf("the failing sink was called %d times, want 1", bad.calls)
	}
}

func TestRecordIsDeliveredWhenClaimingFails(t *testing.T) {
	st := newStore()
	st.fail = errors.New("api server is down")
	out := &recorder{}
	h := start(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute)
	h.submit(crash("crash-1"))
	eventually(t, "the delivery", func() bool { return out.count() == 1 })
}

func TestThrottleHoldsBackRepeats(t *testing.T) {
	st := newStore()
	loud, quiet := &recorder{}, &recorder{}
	routes := []config.Route{
		{Name: "everything", Sinks: []string{"loud"}},
		{Name: "throttled", Sinks: []string{"quiet"}, Throttle: config.Duration(time.Hour)},
	}
	sinks := map[string]sink.Sink{"loud": loud, "quiet": quiet}
	a := start(t, replica{st, "a"}, routes, sinks, time.Minute)
	b := start(t, replica{st, "b"}, routes, sinks, time.Minute)

	// The same container crashing over and over, seen by both replicas.
	for i := range 6 {
		h := []*harness{a, b}[i%2]
		h.submit(crash(fmt.Sprintf("crash-%d", i)))
	}
	other := crash("crash-other")
	other.Workload = "Deployment/cart"
	a.submit(other)

	eventually(t, "all records", func() bool { return loud.count() == 7 })
	a.stop()
	b.stop()
	if quiet.count() != 2 {
		t.Errorf("the throttled route delivered %d records, want 2 (one per workload)", quiet.count())
	}
}

func TestUnroutedRecordsAreNotEnrichedOrClaimed(t *testing.T) {
	st := newStore()
	out := &recorder{}
	routes := []config.Route{{Name: "events", Match: config.Match{Kinds: []string{"event"}}, Sinks: []string{"out"}}}
	h := start(t, replica{st, "a"}, routes, map[string]sink.Sink{"out": out}, time.Minute)

	var enriched atomic.Int32
	h.pipe.Submit(h.ctx, crash("crash-1"), func(context.Context, *model.Record) { enriched.Add(1) })
	ev := &model.Record{ID: "event-1", Kind: model.KindEvent, Namespace: "shop", Event: &model.Event{Type: "Warning"}}
	h.pipe.Submit(h.ctx, ev, func(context.Context, *model.Record) { enriched.Add(1) })

	eventually(t, "the event", func() bool { return out.count() == 1 })
	h.stop()
	if enriched.Load() != 1 {
		t.Errorf("enriched %d records, want 1", enriched.Load())
	}
	if _, ok := st.claims["record/crash-1"]; ok {
		t.Error("a record nobody wants was claimed")
	}
}

// What a record lacked when it was made is filled in before the record is
// matched, so that the ignore entries and the routes see all of it.
func TestRecordsAreCompletedBeforeTheyAreMatched(t *testing.T) {
	st := newStore()
	payments, rest := &recorder{}, &recorder{}
	cfg := &config.Config{
		Ignore: []config.Match{{Labels: map[string]string{"team": "quiet"}}},
		Routes: []config.Route{
			{Name: "payments", Match: config.Match{Labels: map[string]string{"team": "payments"}}, Sinks: []string{"payments"}, Stop: true},
			{Name: "rest", Sinks: []string{"rest"}},
		},
	}
	h := startWith(t, replica{st, "a"}, nil, map[string]sink.Sink{"payments": payments, "rest": rest}, time.Minute,
		func(o *Options) { o.Router = route.New(cfg) })

	var completed atomic.Int32
	label := func(team string) Completer {
		return func(_ context.Context, rec *model.Record) {
			completed.Add(1)
			if team != "" {
				rec.Labels = map[string]string{"team": team}
			}
		}
	}
	event := func(id string) *model.Record {
		return &model.Record{ID: id, Kind: model.KindEvent, Namespace: "shop", Event: &model.Event{Type: "Warning"}}
	}
	h.pipe.SubmitIncomplete(h.ctx, event("quiet"), label("quiet"))
	h.pipe.SubmitIncomplete(h.ctx, event("payments"), label("payments"))
	h.pipe.SubmitIncomplete(h.ctx, event("unknown"), label(""))
	// The same record once more, as from a watch that started over.
	h.pipe.SubmitIncomplete(h.ctx, event("payments"), label("payments"))

	eventually(t, "the deliveries", func() bool { return payments.count() == 1 && rest.count() == 1 })
	h.stop()
	if payments.got[0].ID != "payments" || rest.got[0].ID != "unknown" {
		t.Errorf("payments got %s, the rest got %s", payments.got[0].ID, rest.got[0].ID)
	}
	if n := completed.Load(); n != 3 {
		t.Errorf("completed %d times, want once for each record", n)
	}
	if _, ok := st.claims["record/quiet"]; ok {
		t.Error("an ignored record was claimed")
	}
}

func TestEnrichmentHappensBeforeDelivery(t *testing.T) {
	out := &recorder{}
	h := start(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute)
	h.pipe.Submit(h.ctx, crash("crash-1"), func(_ context.Context, rec *model.Record) { rec.Crash.Logs = "panic: boom" })
	eventually(t, "the delivery", func() bool { return out.count() == 1 })
	if out.got[0].Crash.Logs != "panic: boom" {
		t.Errorf("logs = %q", out.got[0].Crash.Logs)
	}
}

func TestSubmittingTwiceDeliversOnce(t *testing.T) {
	out := &recorder{}
	h := start(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute)
	for range 10 {
		h.submit(crash("crash-1"))
	}
	eventually(t, "the delivery", func() bool { return out.count() == 1 })
	h.stop()
	if out.count() != 1 {
		t.Fatalf("delivered %d records, want 1", out.count())
	}
}

func TestQueuedRecordsAreDeliveredOnShutdown(t *testing.T) {
	out := &recorder{block: make(chan struct{})}
	h := start(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute)
	for i := range 50 {
		h.submit(crash(fmt.Sprintf("crash-%d", i)))
	}
	h.cancel()
	close(out.block)
	<-h.done
	if out.count() != 50 {
		t.Fatalf("delivered %d records before stopping, want 50", out.count())
	}
}

func TestDeliverGoesStraightToTheNamedSinks(t *testing.T) {
	st := newStore()
	st.fail = errors.New("the API server is away")
	routed, direct := &recorder{}, &recorder{}
	h := start(t, replica{st, "a"}, routesAll("routed"), map[string]sink.Sink{"routed": routed, "direct": direct}, time.Second)

	rec := &model.Record{ID: "lifecycle/1", Kind: model.KindLifecycle, Namespace: "jeblog", Reason: model.ReasonServiceStarted}
	h.pipe.Deliver(context.Background(), rec, []string{"direct"})
	if direct.count() != 1 || routed.count() != 0 {
		t.Fatalf("direct got %d, routed got %d; want 1 and 0", direct.count(), routed.count())
	}
	st.mu.Lock()
	claims := len(st.claims)
	st.mu.Unlock()
	if claims != 0 {
		t.Errorf("a direct delivery left %d claims behind", claims)
	}
	h.pipe.Deliver(context.Background(), rec, nil)
	if direct.count() != 1 {
		t.Error("a delivery to no sinks reached one")
	}
}

func TestTakeoverIsReported(t *testing.T) {
	st := newStore()
	st.claims["record/crash-1"] = &held{holder: "dead", until: time.Now().Add(80 * time.Millisecond)}
	out := &recorder{}
	var mu sync.Mutex
	var taken []string
	m := metrics.New("test", nil)
	p := New(Options{
		Router:       route.New(&config.Config{Routes: routesAll("out")}),
		Claimer:      replica{st, "a"},
		Sinks:        map[string]sink.Sink{"out": out},
		Metrics:      m,
		ClaimTTL:     80 * time.Millisecond,
		Retention:    time.Hour,
		DrainTimeout: 2 * time.Second,
		OnTakeover: func(rec *model.Record) {
			mu.Lock()
			defer mu.Unlock()
			taken = append(taken, rec.ID)
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); p.Run(ctx) }()
	defer func() { cancel(); <-done }()

	// One record is taken over from a dead replica, the other is nobody's.
	p.Submit(ctx, crash("crash-1"), nil)
	p.Submit(ctx, crash("crash-2"), nil)
	eventually(t, "both deliveries", func() bool { return out.count() == 2 })
	mu.Lock()
	defer mu.Unlock()
	if len(taken) != 1 || taken[0] != "crash-1" {
		t.Errorf("takeovers reported: %v, want only crash-1", taken)
	}
}

// failFirst returns a sink that refuses its first n calls.
func failFirst(n int) *recorder {
	return &recorder{fail: func(call int) error {
		if call <= n {
			return errors.New("503 from the sink")
		}
		return nil
	}}
}

// A sink that is down for longer than the quick retries last does not cost
// the record: it is kept, with its claim, and tried again, and the sinks that
// have it are left alone.
func TestFailedDeliveryIsTriedAgainLater(t *testing.T) {
	st := newStore()
	down, up := failFirst(10), &recorder{}
	h := start(t, replica{st, "a"}, routesAll("down", "up"), map[string]sink.Sink{"down": down, "up": up}, time.Minute)
	h.submit(crash("crash-1"))

	eventually(t, "the first round to fail", func() bool {
		down.mu.Lock()
		defer down.mu.Unlock()
		return down.calls >= deliveryAttempts
	})
	if c, ok := st.claim("record/crash-1"); !ok || c.done {
		t.Fatalf("after a failed round the claim is %+v (found %v), want held and not done", c, ok)
	}
	eventually(t, "the delivery once the sink is back", func() bool { return down.count() == 1 })
	eventually(t, "the claim to be completed", func() bool {
		c, _ := st.claim("record/crash-1")
		return c.done
	})
	h.stop()
	if up.count() != 1 {
		t.Errorf("the sink that worked got the record %d times, want once", up.count())
	}
	if down.count() != 1 {
		t.Errorf("the sink that recovered got the record %d times, want once", down.count())
	}
}

// The other replica does not step in while the first one is waiting to try
// again: the claim is held through the wait.
func TestRecordWaitingForARetryIsNotDeliveredByTheOtherReplica(t *testing.T) {
	st := newStore()
	var calls atomic.Int32
	down := &recorder{fail: func(int) error {
		if calls.Add(1) <= 8 {
			return errors.New("503 from the sink")
		}
		return nil
	}}
	sinks := map[string]sink.Sink{"down": down}
	slow := func(o *Options) { o.RetryWait = func(int) time.Duration { return 150 * time.Millisecond } }
	a := startWith(t, replica{st, "a"}, routesAll("down"), sinks, 40*time.Millisecond, slow)
	a.submit(crash("crash-1"))
	eventually(t, "the first round to fail", func() bool { return calls.Load() >= deliveryAttempts })

	b := startWith(t, replica{st, "b"}, routesAll("down"), sinks, 40*time.Millisecond, slow)
	b.submit(crash("crash-1"))
	// Longer than the claim TTL, shorter than the wait.
	time.Sleep(100 * time.Millisecond)
	if n := calls.Load(); n != deliveryAttempts {
		t.Fatalf("the sink was called %d times while the record waited, want %d: the other replica stepped in", n, deliveryAttempts)
	}
	eventually(t, "the delivery", func() bool { return down.count() == 1 })
	a.stop()
	b.stop()
	if down.count() != 1 {
		t.Errorf("delivered %d times, want once", down.count())
	}
}

// A throttle window opened for a record must not hold that same record back
// when another replica finishes the job of the one that died.
func TestThrottledRecordSurvivesTheDeathOfItsReplica(t *testing.T) {
	st := newStore()
	routes := []config.Route{{Name: "quiet", Sinks: []string{"out"}, Throttle: config.Duration(time.Hour)}}
	first := crash("crash-1")
	// The dead replica claimed the record and opened the window for it.
	st.claims["record/crash-1"] = &held{holder: "dead", until: time.Now().Add(60 * time.Millisecond)}
	st.claims["throttle/quiet/"+first.GroupKey()] = &held{holder: "dead", owner: "crash-1", until: time.Now().Add(time.Hour), done: true}

	out := &recorder{}
	h := start(t, replica{st, "a"}, routes, map[string]sink.Sink{"out": out}, 60*time.Millisecond)
	h.submit(first)
	h.submit(crash("crash-2"))
	eventually(t, "the takeover", func() bool { return out.count() == 1 })
	eventually(t, "both claims to be completed", func() bool {
		one, _ := st.claim("record/crash-1")
		two, _ := st.claim("record/crash-2")
		return one.done && one.holder == "a" && two.done
	})
	h.stop()
	if out.count() != 1 || out.got[0].ID != "crash-1" {
		t.Errorf("delivered %d records, want only the one the window was opened for", out.count())
	}
}

// One failed attempt must not use the window up and silence the subject.
func TestFailedDeliveryDoesNotSilenceAThrottledSubject(t *testing.T) {
	st := newStore()
	routes := []config.Route{{Name: "quiet", Sinks: []string{"out"}, Throttle: config.Duration(time.Hour)}}
	out := failFirst(deliveryAttempts)
	h := start(t, replica{st, "a"}, routes, map[string]sink.Sink{"out": out}, time.Minute)
	h.submit(crash("crash-1"))
	eventually(t, "the first round to fail", func() bool {
		out.mu.Lock()
		defer out.mu.Unlock()
		return out.calls >= deliveryAttempts
	})
	h.submit(crash("crash-2"))
	h.submit(crash("crash-3"))
	eventually(t, "the record that opened the window", func() bool { return out.count() == 1 })
	h.stop()
	if out.count() != 1 || out.got[0].ID != "crash-1" {
		t.Errorf("delivered %d records, want the one that opened the window", out.count())
	}
}

func TestRecordIsGivenUpAfterRetryFor(t *testing.T) {
	st := newStore()
	out := &recorder{fail: func(int) error { return errors.New("503 from the sink") }}
	h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
		func(o *Options) { o.RetryFor = 60 * time.Millisecond })
	h.submit(crash("crash-1"))
	eventually(t, "the record to be given up", func() bool {
		c, _ := st.claim("record/crash-1")
		return c.done
	})
	h.stop()
	out.mu.Lock()
	calls := out.calls
	out.mu.Unlock()
	if calls < 2*deliveryAttempts {
		t.Errorf("the sink was called %d times, want more than one round before giving up", calls)
	}
}

// A long outage of a sink must not fill the memory with waiting records.
func TestWaitingRecordsAreBounded(t *testing.T) {
	st := newStore()
	out := &recorder{fail: func(int) error { return errors.New("503 from the sink") }}
	h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
		func(o *Options) {
			o.MaxWaiting = 2
			o.RetryWait = func(int) time.Duration { return time.Hour }
		})
	for i := range 6 {
		h.submit(crash(fmt.Sprintf("crash-%d", i)))
	}
	done := func() int {
		n := 0
		for i := range 6 {
			if c, ok := st.claim(fmt.Sprintf("record/crash-%d", i)); ok && c.done {
				n++
			}
		}
		return n
	}
	eventually(t, "the surplus to be given up", func() bool { return done() == 4 })
	h.pipe.mu.Lock()
	waiting := h.pipe.waiting
	h.pipe.mu.Unlock()
	if waiting != 2 {
		t.Errorf("%d records wait, want 2", waiting)
	}
}

// Past the drain timeout nothing more is sent: what is queued was not
// claimed, and writing it out anyway would duplicate what the other replica
// delivers.
func TestNothingIsDeliveredPastTheDrainTimeout(t *testing.T) {
	st := newStore()
	stuck, plain := &recorder{block: make(chan struct{})}, &recorder{}
	h := startWith(t, replica{st, "a"}, routesAll("plain", "stuck"), map[string]sink.Sink{"plain": plain, "stuck": stuck}, time.Minute,
		func(o *Options) {
			o.Workers = 2
			o.DrainTimeout = 80 * time.Millisecond
		})
	for i := range 10 {
		h.submit(crash(fmt.Sprintf("crash-%d", i)))
	}
	eventually(t, "the workers to be busy", func() bool { return plain.count() == 2 })
	h.stop()

	if plain.count() != 2 {
		t.Errorf("%d records were written, want only the 2 that were in flight", plain.count())
	}
	claimed, done := 0, 0
	for i := range 10 {
		if c, ok := st.claim(fmt.Sprintf("record/crash-%d", i)); ok {
			claimed++
			if c.done {
				done++
			}
		}
	}
	if claimed != 2 || done != 0 {
		t.Errorf("%d records claimed, %d marked done; want 2 claimed and left for the other replica", claimed, done)
	}
}

// Records that have logs to fetch do not wait behind the others.
func TestRecordsWithSomethingToFetchGoFirst(t *testing.T) {
	out := &recorder{block: make(chan struct{})}
	h := startWith(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
		func(o *Options) { o.Workers = 1 })
	event := func(id string) *model.Record {
		return &model.Record{ID: id, Kind: model.KindEvent, Namespace: "shop", Reason: "BackOff", Event: &model.Event{Type: "Warning"}}
	}
	h.submit(event("event-0"))
	eventually(t, "the worker to be busy", func() bool {
		out.mu.Lock()
		defer out.mu.Unlock()
		return out.calls == 1
	})
	for i := 1; i <= 5; i++ {
		h.submit(event(fmt.Sprintf("event-%d", i)))
	}
	h.pipe.Submit(h.ctx, crash("crash-1"), func(context.Context, *model.Record) {})
	close(out.block)
	eventually(t, "all records", func() bool { return out.count() == 7 })
	out.mu.Lock()
	defer out.mu.Unlock()
	if out.got[1].ID != "crash-1" {
		order := []string{}
		for _, r := range out.got {
			order = append(order, r.ID)
		}
		t.Errorf("delivery order %v, want the crash right after the record in flight", order)
	}
}

// settlements counts, by record, how often the pipeline said it was settled.
type settlements struct {
	mu sync.Mutex
	n  map[*model.Record]int
}

func (s *settlements) note(rec *model.Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.n == nil {
		s.n = map[*model.Record]int{}
	}
	s.n[rec]++
}

func (s *settlements) of(rec *model.Record) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n[rec]
}

// A record is settled once it is dropped, or there is a claim on it, or
// this replica is finished with it: from then on losing the replica does
// not lose the record. Whoever submitted it is told so, once.
func TestRecordsAreSettledOnce(t *testing.T) {
	never := func(t *testing.T, s *settlements, rec *model.Record, d time.Duration) {
		t.Helper()
		for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
			if s.of(rec) != 0 {
				t.Fatalf("record %s was settled", rec.ID)
			}
		}
	}
	once := func(t *testing.T, s *settlements, recs ...*model.Record) {
		t.Helper()
		for _, rec := range recs {
			eventually(t, "record "+rec.ID+" to be settled", func() bool { return s.of(rec) > 0 })
		}
		time.Sleep(60 * time.Millisecond)
		for _, rec := range recs {
			if n := s.of(rec); n != 1 {
				t.Errorf("record %s was settled %d times, want once", rec.ID, n)
			}
		}
	}
	settling := func(s *settlements) func(*Options) {
		return func(o *Options) { o.OnSettled = s.note }
	}

	t.Run("delivered", func(t *testing.T) {
		var s settlements
		out := &recorder{}
		h := startWith(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute, settling(&s))
		first, again := crash("crash-1"), crash("crash-1")
		h.submit(first)
		h.submit(again)
		eventually(t, "the delivery", func() bool { return out.count() == 1 })
		once(t, &s, first, again)
	})

	t.Run("ignored and unrouted", func(t *testing.T) {
		var s settlements
		st := newStore()
		routes := []config.Route{{Name: "crashes", Match: config.Match{Kinds: []string{"crash"}}, Sinks: []string{"out"}}}
		m := metrics.New("test", nil)
		p := New(Options{
			Router:  route.New(&config.Config{Routes: routes, Ignore: []config.Match{{Namespaces: []string{"quiet"}}}}),
			Claimer: replica{st, "a"}, Sinks: map[string]sink.Sink{"out": &recorder{}}, Metrics: m,
			ClaimTTL: time.Minute, Retention: time.Hour, DrainTimeout: time.Second,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), OnSettled: s.note,
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); p.Run(ctx) }()
		defer func() { cancel(); <-done }()

		ignored := crash("crash-1")
		ignored.Namespace = "quiet"
		unrouted := &model.Record{ID: "event-1", Kind: model.KindEvent, Namespace: "shop", Event: &model.Event{Type: "Warning"}}
		p.Submit(ctx, ignored, nil)
		p.Submit(ctx, unrouted, nil)
		once(t, &s, ignored, unrouted)
		if len(st.claims) != 0 {
			t.Errorf("%d claims were made for records nobody wants", len(st.claims))
		}
	})

	t.Run("another replica has it", func(t *testing.T) {
		var s settlements
		st := newStore()
		other := replica{st, "b"}
		if _, _, err := other.Acquire(context.Background(), "record/crash-held", time.Hour); err != nil {
			t.Fatal(err)
		}
		if _, _, err := other.Acquire(context.Background(), "record/crash-done", time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := other.Complete(context.Background(), "record/crash-done", time.Hour); err != nil {
			t.Fatal(err)
		}
		out := &recorder{}
		h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute, settling(&s))
		held, done := crash("crash-held"), crash("crash-done")
		h.submit(held)
		h.submit(done)
		once(t, &s, held, done)
		if out.count() != 0 {
			t.Errorf("%d records were delivered, want none", out.count())
		}
	})

	t.Run("claimed, and waiting for its sink", func(t *testing.T) {
		var s settlements
		out := &recorder{fail: func(int) error { return errors.New("503 from the sink") }}
		h := startWith(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.RetryWait = func(int) time.Duration { return time.Hour }
			})
		rec := crash("crash-1")
		h.submit(rec)
		once(t, &s, rec)
	})

	t.Run("without a claim, only when it is finished", func(t *testing.T) {
		var s settlements
		st := newStore()
		st.fail = errors.New("api server is down")
		out := &recorder{block: make(chan struct{})}
		h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute, settling(&s))
		rec := crash("crash-1")
		h.submit(rec)
		never(t, &s, rec, 80*time.Millisecond)
		close(out.block)
		eventually(t, "the delivery", func() bool { return out.count() == 1 })
		once(t, &s, rec)
	})

	t.Run("without a claim, waiting for its sink", func(t *testing.T) {
		var s settlements
		st := newStore()
		st.fail = errors.New("api server is down")
		out := &recorder{fail: func(int) error { return errors.New("503 from the sink") }}
		h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.RetryFor = 150 * time.Millisecond
			})
		rec := crash("crash-1")
		h.submit(rec)
		never(t, &s, rec, 80*time.Millisecond)
		// Given up in the end, which finishes it too.
		once(t, &s, rec)
	})

	t.Run("without a claim at first, with one once it can be had", func(t *testing.T) {
		var s settlements
		st := newStore()
		st.fail = errors.New("api server is down")
		var down atomic.Bool
		down.Store(true)
		out := &recorder{fail: func(int) error {
			if down.Load() {
				return errors.New("503 from the sink")
			}
			return nil
		}}
		h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) { o.OnSettled = s.note })
		rec := crash("crash-1")
		h.submit(rec)
		never(t, &s, rec, 80*time.Millisecond)
		// The API server is back: at the next round the record is claimed,
		// and the other replicas know of it, though its sink is still down.
		st.mu.Lock()
		st.fail = nil
		st.mu.Unlock()
		once(t, &s, rec)
		if c, ok := st.claim("record/crash-1"); !ok || c.done || c.holder != "a" {
			t.Fatalf("claim %+v, there: %v; want the record claimed by its replica and not done", c, ok)
		}
		down.Store(false)
		eventually(t, "the delivery", func() bool { return out.count() == 1 })
		eventually(t, "the claim to be done", func() bool { c, _ := st.claim("record/crash-1"); return c.done })
	})

	t.Run("without a claim at first, delivered by another replica since", func(t *testing.T) {
		var s settlements
		st := newStore()
		st.fail = errors.New("api server is down")
		out := &recorder{fail: func(int) error { return errors.New("503 from the sink") }}
		h := startWith(t, replica{st, "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) { o.OnSettled = s.note })
		rec := crash("crash-1")
		h.submit(rec)
		never(t, &s, rec, 80*time.Millisecond)
		other := replica{st, "b"}
		st.mu.Lock()
		st.fail = nil
		st.mu.Unlock()
		if _, _, err := other.Acquire(context.Background(), "record/crash-1", time.Hour); err != nil {
			t.Fatal(err)
		}
		if err := other.Complete(context.Background(), "record/crash-1", time.Hour); err != nil {
			t.Fatal(err)
		}
		once(t, &s, rec)
		// Nothing is tried any more.
		out.mu.Lock()
		calls := out.calls
		out.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		out.mu.Lock()
		defer out.mu.Unlock()
		if out.calls != calls {
			t.Errorf("the sink was tried %d more times for a record that another replica has delivered", out.calls-calls)
		}
	})

	t.Run("stopped while asking for the claim", func(t *testing.T) {
		var s settlements
		c := hanging{entered: make(chan struct{}, 1)}
		h := startWith(t, c, routesAll("out"), map[string]sink.Sink{"out": &recorder{}}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.DrainTimeout = 50 * time.Millisecond
			})
		rec := crash("crash-1")
		h.submit(rec)
		select {
		case <-c.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("the claim was never asked for")
		}
		h.stop()
		if n := s.of(rec); n != 0 {
			t.Errorf("a record without a claim, dropped at shutdown, was settled %d times", n)
		}
	})

	t.Run("stopped while it was being completed", func(t *testing.T) {
		var s settlements
		out := &recorder{}
		// Only a record that has its labels has a route.
		routes := []config.Route{{Name: "payments", Match: config.Match{Labels: map[string]string{"team": "payments"}}, Sinks: []string{"out"}}}
		h := startWith(t, replica{newStore(), "a"}, routes, map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.DrainTimeout = 50 * time.Millisecond
			})
		entered := make(chan struct{})
		rec := &model.Record{ID: "event-1", Kind: model.KindEvent, Namespace: "shop", Event: &model.Event{Type: "Warning"}}
		h.pipe.SubmitIncomplete(h.ctx, rec, func(ctx context.Context, rec *model.Record) {
			close(entered)
			// What it asks for does not come before the replica is stopped.
			<-ctx.Done()
		})
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("the record was never completed")
		}
		h.stop()
		if n := s.of(rec); n != 0 {
			t.Errorf("a record that was judged without what it lacked, at shutdown, was settled %d times", n)
		}
	})

	t.Run("stopped before the queue took it", func(t *testing.T) {
		var s settlements
		p := New(Options{
			Router:  route.New(&config.Config{Routes: routesAll("out")}),
			Claimer: replica{newStore(), "a"}, Sinks: map[string]sink.Sink{"out": &recorder{}}, Metrics: metrics.New("test", nil),
			ClaimTTL: time.Minute, Retention: time.Hour, DrainTimeout: time.Second,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), OnSettled: s.note,
		})
		ctx, cancel := context.WithCancel(context.Background())
		for i := range cap(p.queue) {
			p.Submit(ctx, crash(fmt.Sprintf("crash-%d", i)), nil)
		}
		cancel()
		rec := crash("late")
		p.Submit(ctx, rec, nil)
		if n := s.of(rec); n != 0 {
			t.Errorf("a record that the queue did not take was settled %d times", n)
		}
	})

	t.Run("stopped with it in the queue, and looked at after the time to drain", func(t *testing.T) {
		var s settlements
		out := &recorder{block: make(chan struct{})}
		h := startWith(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.Workers = 1
				o.DrainTimeout = 30 * time.Millisecond
			})
		busy, queued := crash("crash-1"), crash("crash-2")
		h.submit(busy)
		h.submit(queued)
		once(t, &s, busy)
		// The worker comes free only when its time is up, and then takes
		// the record that waited.
		h.stop()
		if n := s.of(queued); n != 0 {
			t.Errorf("a record that was looked at after the time to drain was settled %d times", n)
		}
	})

	t.Run("waiting in the queue", func(t *testing.T) {
		var s settlements
		out := &recorder{block: make(chan struct{})}
		h := startWith(t, replica{newStore(), "a"}, routesAll("out"), map[string]sink.Sink{"out": out}, time.Minute,
			func(o *Options) {
				o.OnSettled = s.note
				o.Workers = 1
				o.DrainTimeout = 50 * time.Millisecond
			})
		busy, queued := crash("crash-1"), crash("crash-2")
		h.submit(busy)
		h.submit(queued)
		once(t, &s, busy)
		never(t, &s, queued, 80*time.Millisecond)
		// Nor when the replica stops over it.
		h.stop()
		if n := s.of(queued); n != 0 {
			t.Errorf("a record that was never looked at was settled %d times", n)
		}
	})
}

// hanging is an API server that does not answer until the caller gives up.
type hanging struct{ entered chan struct{} }

func (h hanging) Acquire(ctx context.Context, _ string, _ time.Duration) (claim.State, time.Duration, error) {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return 0, 0, ctx.Err()
}
func (hanging) Renew(context.Context, string, time.Duration) error    { return nil }
func (hanging) Complete(context.Context, string, time.Duration) error { return nil }
func (hanging) Throttle(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}
