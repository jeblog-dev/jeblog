// Package pipeline takes records from the watchers and gets each of them
// delivered once, no matter how many replicas saw it.
package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/jeblog-dev/jeblog/internal/claim"
	"github.com/jeblog-dev/jeblog/internal/metrics"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/route"
	"github.com/jeblog-dev/jeblog/internal/sink"
)

// Enricher completes a record with data that is expensive to get, such as the
// logs of a crashed container. It runs only for records that are routed
// somewhere, and before the record is claimed, so that every replica holds a
// full copy and can take the record over if the claiming replica dies.
type Enricher func(ctx context.Context, rec *model.Record)

// Completer fills in what the maker of a record did not have at hand, such
// as the pod of an event that got here before the pod did. It runs before
// the record is matched against anything, and so for every record that has
// one, also those that nobody wants: it is for what is cheap to get.
type Completer func(ctx context.Context, rec *model.Record)

// Options configures a Pipeline.
type Options struct {
	Router    *route.Router
	Claimer   claim.Claimer
	Sinks     map[string]sink.Sink
	Metrics   *metrics.Metrics
	Logger    *slog.Logger
	ClaimTTL  time.Duration
	Retention time.Duration
	// SeenTTL is how long record IDs are remembered locally, to avoid asking
	// the API server about a record this replica has already dealt with.
	SeenTTL time.Duration
	// Workers is the number of records processed concurrently.
	Workers int
	// DrainTimeout bounds how long Run keeps working after it is cancelled.
	DrainTimeout time.Duration
	// Backoff returns the wait before retry number attempt (1-based) of a
	// failed delivery. Nil selects the default.
	Backoff func(attempt int) time.Duration
	// RetryFor is how long a record that a sink keeps refusing is kept and
	// tried again before it is given up. Zero selects the default, an hour.
	RetryFor time.Duration
	// RetryWait returns how long to wait after delivery round number round
	// (1-based) failed. Nil selects the default.
	RetryWait func(round int) time.Duration
	// MaxWaiting bounds the records that wait for another round, and so the
	// memory a long outage of a sink can take. Zero selects the default.
	MaxWaiting int
	// OnTakeover, when set, is called with a record this replica is about to
	// deliver in place of the replica that claimed it and did not finish.
	OnTakeover func(rec *model.Record)
	// OnSettled, when set, is called once for every record that was
	// submitted, when it is settled: when the record was dropped, or there
	// is a claim on it for the other replicas to see, or this replica is
	// finished with it. Until then the record is known to this replica
	// only, and lost with it. A record that the replica is stopped over is
	// never settled.
	OnSettled func(rec *model.Record)
}

// Pipeline routes, claims and delivers records.
type Pipeline struct {
	opts Options
	// Two lanes: records that have something to fetch first, and the rest.
	// What is to be fetched, the logs of a crashed container, does not keep,
	// so those records must not wait behind a flood of events.
	urgent chan *item
	queue  chan *item
	seen   *seenSet

	mu      sync.Mutex
	timers  map[*time.Timer]struct{}
	stopped bool
	waiting int
}

type item struct {
	rec *model.Record
	// complete is run once, before anything else is done with the record.
	complete Completer
	enrich   Enricher
	routes   []route.Decision
	// routed is set once the record was routed and enriched.
	routed bool
	// since is when this replica started working on the record.
	since time.Time
	// lost is set once another replica was found holding the record.
	lost bool
	// claimed is set while this replica holds the claim on the record.
	claimed bool
	// targeted is set once it is settled which sinks get the record.
	targeted bool
	// pending are the sinks that still have to get the record.
	pending []string
	// rounds counts the rounds of delivery made.
	rounds int
	// settled is set once OnSettled was called for the record.
	settled bool
}

const (
	deliveryAttempts = 4
	// A replica that lost a claim waits for the winner this many claim TTLs
	// longer than a record may be retried for, then gives up. The winner
	// renews its claim while it works, so this bounds how long a delivery may
	// take, not how long a dead winner is waited for.
	patienceTTLs = 20

	defaultRetryFor   = time.Hour
	defaultMaxWaiting = 500
)

// New returns a pipeline. Call Run to start it.
func New(opts Options) *Pipeline {
	if opts.Workers <= 0 {
		opts.Workers = 8
	}
	if opts.DrainTimeout <= 0 {
		opts.DrainTimeout = 20 * time.Second
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Backoff == nil {
		opts.Backoff = func(attempt int) time.Duration {
			return []time.Duration{time.Second, 3 * time.Second, 10 * time.Second}[min(attempt, 3)-1]
		}
	}
	if opts.RetryFor <= 0 {
		opts.RetryFor = defaultRetryFor
	}
	if opts.RetryWait == nil {
		opts.RetryWait = func(round int) time.Duration {
			return []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}[min(round, 4)-1]
		}
	}
	if opts.MaxWaiting <= 0 {
		opts.MaxWaiting = defaultMaxWaiting
	}
	return &Pipeline{
		opts:   opts,
		urgent: make(chan *item, 1024),
		queue:  make(chan *item, 1024),
		seen:   newSeenSet(opts.SeenTTL),
		timers: map[*time.Timer]struct{}{},
	}
}

// QueueLen returns the number of records waiting to be processed.
func (p *Pipeline) QueueLen() float64 { return float64(len(p.queue) + len(p.urgent)) }

// lane returns the queue an item belongs in.
func (p *Pipeline) lane(it *item) chan *item {
	if it.enrich != nil {
		return p.urgent
	}
	return p.queue
}

// Submit hands a record to the pipeline. A record whose ID was submitted
// before is dropped. Submit blocks when the queue is full, which slows the
// watchers down instead of losing records.
func (p *Pipeline) Submit(ctx context.Context, rec *model.Record, enrich Enricher) {
	p.submit(ctx, &item{rec: rec, enrich: enrich})
}

// SubmitIncomplete is Submit for a record that still lacks something that
// routing goes by. complete is given the record before it is matched
// against the ignore entries and the routes.
func (p *Pipeline) SubmitIncomplete(ctx context.Context, rec *model.Record, complete Completer) {
	p.submit(ctx, &item{rec: rec, complete: complete})
}

func (p *Pipeline) submit(ctx context.Context, it *item) {
	if !p.seen.Add(it.rec.ID) {
		// The record that was submitted first is the one that counts.
		p.settle(it)
		return
	}
	select {
	case p.lane(it) <- it:
	case <-ctx.Done():
	}
}

// Deliver sends a record to the named sinks right away: past the queue, the
// routes and the claims. It is for what jeblog reports about itself, which
// only the reporting replica knows, so there is nobody to coordinate with.
// It returns once the sinks have the record or have given up on it.
func (p *Pipeline) Deliver(ctx context.Context, rec *model.Record, sinks []string) {
	if len(sinks) == 0 {
		return
	}
	log := p.opts.Logger.With("record", rec.ID, "kind", rec.Kind, "namespace", rec.Namespace)
	p.opts.Metrics.Records.WithLabelValues(string(rec.Kind), rec.Namespace, rec.Reason).Inc()
	if failed := p.deliver(ctx, log, rec, sinks); len(failed) > 0 {
		p.abandon(log, failed)
	}
}

// Run processes records until ctx is cancelled, then finishes what is queued,
// within the drain timeout.
func (p *Pipeline) Run(ctx context.Context) {
	// Work must outlive ctx: a record that was claimed has to be delivered.
	workCtx, cancelWork := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelWork()

	var wg sync.WaitGroup
	for range p.opts.Workers {
		wg.Go(func() {
			for {
				// Look at the urgent lane first; select alone would pick at random.
				select {
				case it := <-p.urgent:
					p.process(workCtx, it)
					continue
				default:
				}
				select {
				case it := <-p.urgent:
					p.process(workCtx, it)
				case it := <-p.queue:
					p.process(workCtx, it)
				case <-ctx.Done():
					p.drain(workCtx)
					return
				}
			}
		})
	}

	<-ctx.Done()
	p.stopTimers()
	drained := make(chan struct{})
	go func() { wg.Wait(); close(drained) }()
	select {
	case <-drained:
	case <-time.After(p.opts.DrainTimeout):
		p.opts.Logger.Warn("shutting down with records unfinished; another replica takes them over")
		cancelWork()
		<-drained
	}
}

// drain works off what is queued, until nothing is left or time is up.
func (p *Pipeline) drain(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case it := <-p.urgent:
			p.process(ctx, it)
		case it := <-p.queue:
			p.process(ctx, it)
		default:
			return
		}
	}
}

// settle tells whoever submitted the record that it is settled.
func (p *Pipeline) settle(it *item) {
	if it.settled {
		return
	}
	it.settled = true
	if p.opts.OnSettled != nil {
		p.opts.OnSettled(it.rec)
	}
}

func (p *Pipeline) process(ctx context.Context, it *item) {
	rec := it.rec
	log := p.opts.Logger.With("record", rec.ID, "kind", rec.Kind, "namespace", rec.Namespace)

	if ctx.Err() != nil {
		// Out of time while shutting down. The record is not claimed, or its
		// claim runs out; either way another replica has its own copy.
		return
	}
	if !it.routed {
		if it.complete != nil {
			it.complete(ctx, rec)
			it.complete = nil
			if ctx.Err() != nil {
				// Stopped over it: the record may lack what it was to be
				// judged by, and is not judged, nor settled.
				return
			}
		}
		if p.opts.Router.Ignored(rec) {
			p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "ignored").Inc()
			p.settle(it)
			return
		}
		it.routes = p.opts.Router.Route(rec)
		if len(it.routes) == 0 {
			p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "unrouted").Inc()
			p.settle(it)
			return
		}
		rec.Hint = p.opts.Router.Hint(rec)
		if it.enrich != nil {
			it.enrich(ctx, rec)
		}
		it.routed, it.since = true, time.Now()
	}

	key := "record/" + rec.ID
	switch {
	case it.claimed:
		// Back from waiting for another round. The claim was stretched over
		// the wait; cut it back to its working length.
		if err := p.opts.Claimer.Renew(ctx, key, p.opts.ClaimTTL); errors.Is(err, claim.ErrLost) {
			log.Warn("lost the claim while waiting to try again; another replica has the record")
			return
		}
	case it.targeted:
		// Claiming failed earlier and the record went out without a claim.
		// Ask again: until there is one, the record is known to this
		// replica only.
		state, _, err := p.opts.Claimer.Acquire(ctx, key, p.opts.ClaimTTL)
		if err != nil {
			// Carry on without, as before.
			break
		}
		p.settle(it)
		switch state {
		case claim.Done:
			// Another replica has delivered it meanwhile, to all its sinks.
			p.opts.Metrics.Claims.WithLabelValues(state.String()).Inc()
			p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "peer").Inc()
			return
		case claim.Acquired:
			p.opts.Metrics.Claims.WithLabelValues(state.String()).Inc()
			it.claimed = true
		}
		// With the record in the hands of another replica as well, this
		// one still owes it to the sinks that are left: the other cannot
		// know that some have it, and may be gone before it is done.
	default:
		state, remaining, err := p.opts.Claimer.Acquire(ctx, key, p.opts.ClaimTTL)
		if err != nil {
			if ctx.Err() != nil {
				// Shutting down, which is not the API server being away.
				return
			}
			// Without the API server replicas cannot coordinate. A duplicate
			// is better than a lost record, so deliver anyway.
			log.Warn("claiming failed, delivering without coordination", "error", err)
			p.opts.Metrics.Claims.WithLabelValues("error").Inc()
			break
		}
		// Whatever the answer, there is a claim on the record now, and it
		// stays until the record is delivered: a replica that starts finds it.
		p.settle(it)
		switch state {
		case claim.Done:
			p.opts.Metrics.Claims.WithLabelValues(state.String()).Inc()
			p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "peer").Inc()
			return
		case claim.InProgress:
			p.opts.Metrics.Claims.WithLabelValues(state.String()).Inc()
			if time.Since(it.since) > p.opts.RetryFor+patienceTTLs*p.opts.ClaimTTL {
				log.Warn("another replica has held this record for too long, giving up on it")
				p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "peer").Inc()
				return
			}
			// Keep the record and look again once the claim has run out,
			// unless its holder renews it by then.
			it.lost = true
			p.requeueAfter(ctx, it, max(remaining, p.opts.ClaimTTL/10)+rand.N(p.opts.ClaimTTL/4+1))
			return
		}
		if it.lost {
			log.Info("taking over a record another replica did not finish")
			p.opts.Metrics.Claims.WithLabelValues("takeover").Inc()
			if p.opts.OnTakeover != nil {
				p.opts.OnTakeover(rec)
			}
		} else {
			p.opts.Metrics.Claims.WithLabelValues(state.String()).Inc()
		}
		it.claimed = true
	}

	if !it.targeted {
		it.pending, it.targeted = p.targets(ctx, log, rec, it.routes), true
		if len(it.pending) == 0 {
			p.opts.Metrics.Skipped.WithLabelValues(string(rec.Kind), "throttled").Inc()
			p.complete(ctx, log, it, key)
			return
		}
		p.opts.Metrics.Records.WithLabelValues(string(rec.Kind), rec.Namespace, rec.Reason).Inc()
	}

	stopRenewing := func() {}
	if it.claimed {
		stopRenewing = p.keepRenewing(ctx, log, key)
	}
	it.pending = p.deliver(ctx, log, rec, it.pending)
	stopRenewing()
	it.rounds++

	if len(it.pending) == 0 {
		p.complete(ctx, log, it, key)
		return
	}
	if ctx.Err() != nil || p.isStopped() {
		// The claim is left to run out, and another replica delivers the
		// record: to all its sinks, as it cannot know which ones have it.
		log.Warn("shutting down before every sink took the record; another replica delivers it", "sinks", it.pending)
		return
	}
	if time.Since(it.since) > p.opts.RetryFor {
		p.abandon(log, it.pending)
		p.complete(ctx, log, it, key)
		return
	}

	// Some sink is in trouble. Keep the record, and the claim with it, and
	// try the sinks that are still owed later. The claim is stretched over
	// the wait instead of being renewed all the time: when a sink is down,
	// many records wait.
	wait := p.opts.RetryWait(it.rounds)
	if it.claimed {
		err := p.opts.Claimer.Renew(ctx, key, wait+p.opts.ClaimTTL)
		if errors.Is(err, claim.ErrLost) {
			log.Warn("lost the claim; another replica delivers the record again", "sinks", it.pending)
			return
		}
		if err != nil {
			log.Warn("could not hold the claim while waiting to try again; the record may be delivered twice", "error", err)
		}
	}
	// Once the item waits, another worker may pick it up; do not touch it after.
	pending, rounds := it.pending, it.rounds
	if !p.wait(ctx, it, wait) {
		p.abandon(log, pending)
		p.complete(ctx, log, it, key)
		return
	}
	log.Warn("delivery failed, trying again later", "sinks", pending, "in", wait.String(), "round", rounds)
}

// complete marks the record as dealt with, for every replica.
func (p *Pipeline) complete(ctx context.Context, log *slog.Logger, it *item, key string) {
	// A record that went out without a claim is settled only now.
	p.settle(it)
	if !it.claimed {
		return
	}
	if err := p.opts.Claimer.Complete(ctx, key, p.opts.Retention); err != nil {
		// The claim expires and another replica delivers the record again.
		log.Warn("could not mark the record as delivered; it may be delivered twice", "error", err)
	}
}

// abandon records that the sinks named will not get the record.
func (p *Pipeline) abandon(log *slog.Logger, sinks []string) {
	log.Error("giving up on a record; these sinks did not get it", "sinks", sinks)
	for _, name := range sinks {
		p.opts.Metrics.Deliveries.WithLabelValues(name, "error").Inc()
	}
}

// keepRenewing renews the claim on key until the returned function is called,
// so that a slow delivery is not mistaken for a dead replica.
func (p *Pipeline) keepRenewing(ctx context.Context, log *slog.Logger, key string) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(p.opts.ClaimTTL / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				err := p.opts.Claimer.Renew(ctx, key, p.opts.ClaimTTL)
				if errors.Is(err, claim.ErrLost) {
					log.Warn("lost the claim while delivering; the record may be delivered twice")
					return
				}
				if err != nil && ctx.Err() == nil {
					log.Warn("renewing the claim failed", "error", err)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}

// targets settles which sinks get the record: those of the routes it matched,
// less the routes whose throttle holds it back. It is asked once per record
// and replica; a throttle lets the record that opened its window through
// again, so a replica that takes the record over gets the same answer.
func (p *Pipeline) targets(ctx context.Context, log *slog.Logger, rec *model.Record, routes []route.Decision) []string {
	set := map[string]struct{}{}
	for _, r := range routes {
		if r.Throttle > 0 {
			allowed, err := p.opts.Claimer.Throttle(ctx, "throttle/"+r.Route+"/"+rec.GroupKey(), rec.ID, r.Throttle)
			if err != nil {
				log.Warn("throttling failed, delivering anyway", "route", r.Route, "error", err)
			} else if !allowed {
				p.opts.Metrics.Throttled.WithLabelValues(r.Route).Inc()
				continue
			}
		}
		for _, s := range r.Sinks {
			set[s] = struct{}{}
		}
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// deliver sends the record to the sinks and returns those worth trying
// again: the ones that failed in a way that may pass.
func (p *Pipeline) deliver(ctx context.Context, log *slog.Logger, rec *model.Record, sinks []string) []string {
	failed := make([]bool, len(sinks))
	var wg sync.WaitGroup
	for i, name := range sinks {
		wg.Go(func() {
			err := p.send(ctx, name, rec)
			var permanent *sink.PermanentError
			switch {
			case err == nil:
				p.opts.Metrics.Deliveries.WithLabelValues(name, "success").Inc()
			case errors.As(err, &permanent):
				// Trying again cannot help; the sink is done with the record.
				log.Error("delivery failed for good", "sink", name, "error", err)
				p.opts.Metrics.Deliveries.WithLabelValues(name, "error").Inc()
			default:
				log.Warn("delivery failed", "sink", name, "error", err)
				p.opts.Metrics.Deliveries.WithLabelValues(name, "retry").Inc()
				failed[i] = true
			}
		})
	}
	wg.Wait()

	var again []string
	for i, name := range sinks {
		if failed[i] {
			again = append(again, name)
		}
	}
	return again
}

func (p *Pipeline) send(ctx context.Context, name string, rec *model.Record) error {
	s, ok := p.opts.Sinks[name]
	if !ok {
		return &sink.PermanentError{Err: errors.New("sink is not configured")}
	}
	var err error
	for attempt := 1; ; attempt++ {
		err = s.Send(ctx, rec)
		if err == nil {
			return nil
		}
		var permanent *sink.PermanentError
		if errors.As(err, &permanent) || attempt >= deliveryAttempts || ctx.Err() != nil {
			return err
		}
		wait := p.opts.Backoff(attempt)
		var slow *sink.RetryAfterError
		if errors.As(err, &slow) && slow.After > wait {
			wait = slow.After
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return err
		}
	}
}

func (p *Pipeline) isStopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopped
}

// wait puts the item back in the queue after d, to try its sinks again. It
// reports false when too many records are waiting already.
func (p *Pipeline) wait(ctx context.Context, it *item, d time.Duration) bool {
	p.mu.Lock()
	if p.waiting >= p.opts.MaxWaiting {
		p.mu.Unlock()
		return false
	}
	p.waiting++
	p.mu.Unlock()
	p.after(ctx, it, d, func() {
		p.mu.Lock()
		p.waiting--
		p.mu.Unlock()
	})
	return true
}

// requeueAfter puts the item back in the queue after d.
func (p *Pipeline) requeueAfter(ctx context.Context, it *item, d time.Duration) {
	p.after(ctx, it, d, func() {})
}

func (p *Pipeline) after(ctx context.Context, it *item, d time.Duration, fired func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		// Shutting down: whatever claim there is on the record runs out, and
		// another replica, which has its own copy, picks the record up.
		return
	}
	var t *time.Timer
	t = time.AfterFunc(d, func() {
		fired()
		p.mu.Lock()
		delete(p.timers, t)
		stopped := p.stopped
		p.mu.Unlock()
		if stopped {
			return
		}
		select {
		case p.lane(it) <- it:
		case <-ctx.Done():
		}
	})
	p.timers[t] = struct{}{}
}

func (p *Pipeline) stopTimers() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = true
	for t := range p.timers {
		t.Stop()
	}
	p.timers = map[*time.Timer]struct{}{}
}

// seenSet remembers record IDs for a while.
type seenSet struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
	pruned  time.Time
}

func newSeenSet(ttl time.Duration) *seenSet {
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	return &seenSet{ttl: ttl, entries: map[string]time.Time{}, pruned: time.Now()}
}

// Add records the ID and reports whether it was new.
func (s *seenSet) Add(id string) bool {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.pruned) > s.ttl/2 {
		for k, t := range s.entries {
			if now.Sub(t) > s.ttl {
				delete(s.entries, k)
			}
		}
		s.pruned = now
	}
	if t, ok := s.entries[id]; ok && now.Sub(t) <= s.ttl {
		return false
	}
	s.entries[id] = now
	return true
}
