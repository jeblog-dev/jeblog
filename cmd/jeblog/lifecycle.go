package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/pipeline"
	"github.com/jeblog-dev/jeblog/internal/presence"
)

// reporter tells the log and the lifecycle sinks what happens to jeblog
// itself: that the service came up and, in debug mode, what each replica does.
type reporter struct {
	cfg       *config.Config
	log       *slog.Logger
	pipe      *pipeline.Pipeline
	namespace string
	identity  string

	// Reports must get out while the replica shuts down, so they do not use
	// the context of the replica; finish bounds them instead.
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

func newReporter(ctx context.Context, cfg *config.Config, log *slog.Logger, pipe *pipeline.Pipeline, namespace, identity string) *reporter {
	r := &reporter{cfg: cfg, log: log, pipe: pipe, namespace: namespace, identity: identity}
	r.ctx, r.cancel = context.WithCancel(context.WithoutCancel(ctx))
	return r
}

// debug reports whether the doings of single replicas go to the sinks.
func (r *reporter) debug() bool {
	return r.cfg.Lifecycle.Debug && len(r.cfg.Lifecycle.Sinks) > 0
}

// started reports how this replica, which has been up since up, came to run.
func (r *reporter) started(start presence.Start, up time.Time) {
	now := time.Now()
	if !start.Service {
		msg := fmt.Sprintf("Replica %s started and joined jeblog", r.identity)
		if !start.Since.IsZero() {
			msg += ", which has been running since " + stamp(start.Since)
		}
		if start.Peer != "" {
			msg += " (replica " + start.Peer + " is alive)"
		}
		msg += "."
		r.log.Info("joined the running replicas", "peer", start.Peer, "runningSince", start.Since)
		if r.debug() {
			r.send(r.record(now, model.ReasonReplicaStarted, msg, model.Lifecycle{RunningSince: start.Since}))
		}
		if start.Updated {
			r.updated(start, now)
		}
		return
	}

	maxAge := r.cfg.MaxAge.D()
	msg := fmt.Sprintf("jeblog %s started. ", version)
	switch gap := up.Sub(start.LastSeen); {
	case start.LastSeen.IsZero():
		msg += fmt.Sprintf("There is no trace of an earlier run. It looks back %s: crashes and events from that time that the cluster still shows are reported now.",
			short(maxAge))
	case gap <= maxAge:
		msg += fmt.Sprintf("No replica had been running for %s, since %s. It looks back %s, so crashes and events from the outage that the cluster still shows are reported now.",
			short(gap), stamp(start.LastSeen), short(maxAge))
	default:
		msg += fmt.Sprintf("No replica had been running for %s, since %s. It looks back %s only, so what happened between %s and %s was not reported.",
			short(gap), stamp(start.LastSeen), short(maxAge), stamp(start.LastSeen), stamp(up.Add(-maxAge)))
	}
	detail := model.Lifecycle{DownSince: start.LastSeen}
	if before := start.Before.Version; before != "" && before != version {
		msg += fmt.Sprintf(" The version before was %s.", before)
		detail.PreviousVersion = before
	}
	r.log.Info("the service started: no replica was running", "downSince", start.LastSeen)
	r.send(r.record(now, model.ReasonServiceStarted, msg, detail))
}

// updated reports that this replica is the first of a rolling update: it
// runs another version, or the same with another configuration, than the
// replicas it joined.
func (r *reporter) updated(start presence.Start, now time.Time) {
	before := start.Before
	detail := model.Lifecycle{RunningSince: start.Since}
	// A digest that is missing on either side says nothing about a change.
	detail.ConfigChanged = before.Config != "" && r.cfg.Digest() != "" && before.Config != r.cfg.Digest()
	var msg string
	switch {
	case before.Version == "":
		msg = fmt.Sprintf("jeblog %s is being rolled out; the replicas that were running did not say which version they are.", version)
	case before.Version != version:
		detail.PreviousVersion = before.Version
		msg = fmt.Sprintf("jeblog is being updated from %s to %s", before.Version, version)
		if detail.ConfigChanged {
			msg += ", with a changed configuration"
		}
		msg += "."
	default:
		msg = fmt.Sprintf("jeblog %s is being rolled out with a changed configuration.", version)
	}
	msg += fmt.Sprintf(" Replica %s is the first; the others are replaced one after another, and no record is lost on the way.", r.identity)
	r.log.Info("a rolling update has begun", "from", before.Version, "to", version, "configChanged", detail.ConfigChanged)
	r.send(r.record(now, model.ReasonServiceUpdated, msg, detail))
}

// stopping reports that this replica was told to stop.
func (r *reporter) stopping() {
	if !r.debug() {
		return
	}
	msg := fmt.Sprintf("Replica %s was told to stop and is finishing its deliveries. Whatever it leaves unfinished, another replica takes over within about %s.",
		r.identity, short(r.cfg.HA.ClaimTTL.D()))
	r.send(r.record(time.Now(), model.ReasonReplicaStopping, msg, model.Lifecycle{}))
}

// takenOver reports that this replica delivers a record in place of the
// replica that claimed it.
func (r *reporter) takenOver(rec *model.Record) {
	if !r.debug() {
		return
	}
	name := rec.Pod
	if name == "" && rec.Event != nil {
		name = rec.Event.Object
	}
	msg := fmt.Sprintf("Replica %s delivers the %s %s of %s/%s in place of the replica that claimed it and stopped renewing the claim.",
		r.identity, rec.Kind, rec.Reason, rec.Namespace, name)
	r.send(r.record(time.Now(), model.ReasonRecordTakenOver, msg, model.Lifecycle{Record: rec.ID}))
}

func (r *reporter) record(now time.Time, reason, message string, detail model.Lifecycle) *model.Record {
	// The identity is the name of the pod and a suffix that tells its processes apart.
	pod, _, _ := strings.Cut(r.identity, "_")
	detail.Replica = r.identity
	detail.Version = version
	return &model.Record{
		ID:        fmt.Sprintf("lifecycle/%s/%s/%d", reason, r.identity, now.UnixNano()),
		Kind:      model.KindLifecycle,
		Time:      now,
		Cluster:   r.cfg.Cluster,
		Namespace: r.namespace,
		Pod:       pod,
		Reason:    reason,
		Message:   message,
		Lifecycle: &detail,
	}
}

func (r *reporter) send(rec *model.Record) {
	if len(r.cfg.Lifecycle.Sinks) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.wg.Go(func() {
		ctx, cancel := context.WithTimeout(r.ctx, time.Minute)
		defer cancel()
		r.pipe.Deliver(ctx, rec, r.cfg.Lifecycle.Sinks)
	})
}

// finish waits for the reports that are on their way, for at most patience,
// and accepts no more.
func (r *reporter) finish(patience time.Duration) {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()

	done := make(chan struct{})
	go func() { r.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(patience):
		r.cancel()
		<-done
	}
	r.cancel()
}

func stamp(t time.Time) string {
	return t.UTC().Format("2006-01-02 15:04:05 UTC")
}

// short formats a duration without the zero units time.Duration prints:
// "10m" instead of "10m0s".
func short(d time.Duration) string {
	s := d.Round(time.Second).String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}
