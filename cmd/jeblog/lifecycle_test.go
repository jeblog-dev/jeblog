package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/metrics"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/pipeline"
	"github.com/jeblog-dev/jeblog/internal/presence"
	"github.com/jeblog-dev/jeblog/internal/sink"
)

func lifecycleConfig(t *testing.T, debug string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ha:
  claimTTL: 5s
lifecycle:
  sinks: [stdout]
  debug: `+debug+`
routes:
  - name: all
    sinks: [stdout]
sinks:
  - name: stdout
    type: stdout
`), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func reasons(recs []model.Record) map[string][]model.Record {
	out := map[string][]model.Record{}
	for _, r := range recs {
		out[r.Reason] = append(out[r.Reason], r)
	}
	return out
}

// Two replicas come up together on a cluster where jeblog never ran: the
// start of the service is announced once, whatever the number of replicas.
func TestServiceStartIsReportedOnce(t *testing.T) {
	cfg := lifecycleConfig(t, "true")
	client := fake.NewSimpleClientset()
	ctx, cancel := context.WithCancel(context.Background())
	out := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	var wg sync.WaitGroup
	for _, id := range []string{"jeblog-a_1f", "jeblog-b_2e"} {
		wg.Go(func() {
			if err := serve(ctx, log, cfg, client, "jeblog", "jeblog", id, out); err != nil {
				t.Errorf("%s: %v", id, err)
			}
		})
	}
	stop := func() { cancel(); wg.Wait() }
	defer stop()

	// The second replica learns that it joined from the first heartbeat of
	// the other one, a third of the claim TTL after the start.
	deadline := time.Now().Add(10 * time.Second)
	for len(out.records(t)) < 2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	stop()

	by := reasons(out.records(t))
	if n := len(by[model.ReasonServiceStarted]); n != 1 {
		t.Fatalf("the start of the service was reported %d times, want once: %+v", n, by)
	}
	started := by[model.ReasonServiceStarted][0]
	if started.Kind != model.KindLifecycle || started.Namespace != "jeblog" || started.Cluster != "test" ||
		started.Lifecycle == nil || !started.Lifecycle.DownSince.IsZero() ||
		!strings.Contains(started.Message, "no trace of an earlier run") {
		t.Errorf("unexpected service start: %+v", started)
	}
	if n := len(by[model.ReasonReplicaStarted]); n != 1 {
		t.Fatalf("%d replicas reported joining, want 1: %+v", n, by)
	}
	joined := by[model.ReasonReplicaStarted][0]
	if joined.Lifecycle.Replica == started.Lifecycle.Replica {
		t.Errorf("replica %s reports both starting the service and joining it", joined.Lifecycle.Replica)
	}
	if joined.Pod != "jeblog-a" && joined.Pod != "jeblog-b" {
		t.Errorf("pod = %q, want the pod name without the process suffix", joined.Pod)
	}
	if n := len(by[model.ReasonReplicaStopping]); n != 2 {
		t.Errorf("%d replicas reported stopping, want 2", n)
	}
}

// Without debug the sinks hear about the service, not about single replicas.
func TestReplicasAreQuietWithoutDebug(t *testing.T) {
	cfg := lifecycleConfig(t, "false")
	out := &syncBuffer{}
	sinks, err := sink.Build(cfg, out)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pipe := pipeline.New(pipeline.Options{Sinks: sinks, Metrics: metrics.New("test", nil), Logger: log})
	r := newReporter(context.Background(), cfg, log, pipe, "jeblog", "jeblog-a_1f")

	now := time.Now()
	r.started(presence.Start{Peer: "jeblog-b_2e", Since: now.Add(-time.Hour)}, now)
	r.takenOver(&model.Record{ID: "crash/1", Kind: model.KindCrash, Namespace: "shop", Pod: "checkout-0", Reason: "OOMKilled"})
	r.stopping()
	r.started(presence.Start{Service: true, LastSeen: now.Add(-4 * time.Minute)}, now)
	r.finish(5 * time.Second)

	recs := out.records(t)
	if len(recs) != 1 || recs[0].Reason != model.ReasonServiceStarted {
		t.Fatalf("got %+v, want only the start of the service", recs)
	}
	if !recs[0].Lifecycle.DownSince.Equal(now.Add(-4 * time.Minute)) {
		t.Errorf("downSince = %v", recs[0].Lifecycle.DownSince)
	}
}

func TestStartMessageSaysWhatWasMissed(t *testing.T) {
	cfg := lifecycleConfig(t, "true")
	out := &syncBuffer{}
	sinks, err := sink.Build(cfg, out)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	pipe := pipeline.New(pipeline.Options{Sinks: sinks, Metrics: metrics.New("test", nil), Logger: log})
	up := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	message := func(start presence.Start) string {
		t.Helper()
		before := len(out.records(t))
		r := newReporter(context.Background(), cfg, log, pipe, "jeblog", "jeblog-a_1f")
		r.started(start, up)
		r.finish(5 * time.Second)
		recs := out.records(t)
		if len(recs) != before+1 {
			t.Fatalf("got %d new records, want 1", len(recs)-before)
		}
		return recs[len(recs)-1].Message
	}

	// Shorter than maxAge (10m): everything is caught up on.
	short := message(presence.Start{Service: true, LastSeen: up.Add(-4*time.Minute - 12*time.Second)})
	if !strings.Contains(short, "for 4m12s, since 2026-03-01 11:55:48 UTC") || strings.Contains(short, "was not reported") {
		t.Errorf("short outage: %q", short)
	}
	// Longer: the message names the window that was lost.
	long := message(presence.Start{Service: true, LastSeen: up.Add(-3 * time.Hour)})
	if !strings.Contains(long, "for 3h, since 2026-03-01 09:00:00 UTC") ||
		!strings.Contains(long, "between 2026-03-01 09:00:00 UTC and 2026-03-01 11:50:00 UTC was not reported") {
		t.Errorf("long outage: %q", long)
	}
	takeover := func() string {
		r := newReporter(context.Background(), cfg, log, pipe, "jeblog", "jeblog-a_1f")
		r.takenOver(&model.Record{ID: "crash/1", Kind: model.KindCrash, Namespace: "shop", Pod: "checkout-0", Reason: "OOMKilled"})
		r.finish(5 * time.Second)
		recs := out.records(t)
		last := recs[len(recs)-1]
		if last.Lifecycle.Record != "crash/1" {
			t.Errorf("the takeover does not name the record: %+v", last.Lifecycle)
		}
		return last.Message
	}()
	if !strings.Contains(takeover, "the crash OOMKilled of shop/checkout-0") {
		t.Errorf("takeover: %q", takeover)
	}
}

func TestShort(t *testing.T) {
	for d, want := range map[time.Duration]string{
		10 * time.Minute:               "10m",
		3 * time.Hour:                  "3h",
		4*time.Minute + 12*time.Second: "4m12s",
		90 * time.Minute:               "1h30m",
		30 * time.Second:               "30s",
		1500 * time.Millisecond:        "2s",
	} {
		if got := short(d); got != want {
			t.Errorf("short(%v) = %q, want %q", d, got, want)
		}
	}
}
