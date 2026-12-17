package main

import (
	"context"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/presence"
)

func catchUpConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ignore:
  - kinds: [event]
    reasons: [FailedScheduling]
    podYoungerThan: 5m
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

// unscheduled is what the scheduler said at some time about a pod that fits
// on no node.
func unscheduled(pod string, at time.Time) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: pod + ".18a", UID: types.UID("ev-" + pod)},
		InvolvedObject: corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: "shop", Name: pod,
			UID: types.UID("uid-" + pod)},
		Type: "Warning", Reason: "FailedScheduling", Message: "0/14 nodes are available: 14 Insufficient cpu.",
		EventTime: metav1.NewMicroTime(at), ReportingController: "default-scheduler",
	}
}

func awaitLog(t *testing.T, logged *syncBuffer, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(logged.String(), what) {
		if time.Now().After(deadline) {
			t.Fatalf("the log never said %q:\n%s", what, logged.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// An event that a running replica dropped, as that of a pod's first minutes,
// stays dropped when another replica starts, as in a rolling update. The
// pod of a job that ran for a minute is gone by then, and with it what the
// event was dropped for; judged again, it would be reported.
func TestStartingReplicaLeavesAloneWhatARunningOneSaw(t *testing.T) {
	cfg := catchUpConfig(t)
	client := newCluster()
	ctx := context.Background()
	out := &syncBuffer{}

	running, _ := replicaNamed(t, cfg, client, out, "replica-old")
	awaitLog(t, running, "watching")

	// Two minutes ago, as far as the event says; well within maxAge.
	then := time.Now().Add(-2 * time.Minute)
	runner := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "runner-abc", UID: "uid-runner-abc",
		CreationTimestamp: metav1.NewTime(then.Add(-time.Second))}}
	if _, err := client.CoreV1().Pods("shop").Create(ctx, runner, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // the pod gets to the cache
	if _, err := client.CoreV1().Events("shop").Create(ctx, unscheduled("runner-abc", then), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if recs := out.records(t); len(recs) != 0 {
		t.Fatalf("the running replica delivered %+v, want the event dropped", recs)
	}

	// The job is done and its pod is cleaned up.
	if err := client.CoreV1().Pods("shop").Delete(ctx, "runner-abc", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	// The running replica has said that it is alive.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, err := client.CoordinationV1().Leases("jeblog").Get(ctx, presence.LeaseName("jeblog"), metav1.GetOptions{})
		if err == nil {
			break
		}
		if !apierrors.IsNotFound(err) || time.Now().After(deadline) {
			t.Fatalf("no heartbeat: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	starting, _ := replicaNamed(t, cfg, client, out, "replica-new")
	awaitLog(t, starting, "watching")
	time.Sleep(500 * time.Millisecond)
	if recs := out.records(t); len(recs) != 0 {
		t.Fatalf("the starting replica delivered %+v, want nothing", recs)
	}
}

// What happened while no replica was running is caught up on, and only that.
func TestStartCatchesUpOnTheOutageOnly(t *testing.T) {
	now := time.Now()
	events := []*corev1.Event{
		unscheduled("before", now.Add(-6*time.Minute)),
		unscheduled("during", now.Add(-2*time.Minute)),
		unscheduled("long-ago", now.Add(-20*time.Minute)),
	}
	cases := []struct {
		name string
		// lastAlive is how long ago a replica renewed the heartbeat; zero
		// is no heartbeat at all.
		lastAlive time.Duration
		want      []string
	}{
		{"down for four minutes", 4 * time.Minute, []string{"during"}},
		{"never ran", 0, []string{"before", "during"}},
		// Further back than maxAge nothing is looked at, however long the outage.
		{"down for an hour", time.Hour, []string{"before", "during"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := newCluster()
			ctx := context.Background()
			if tc.lastAlive > 0 {
				renewed, seconds, holder := metav1.NewMicroTime(now.Add(-tc.lastAlive)), int32(30), "replica-old"
				lease := &coordinationv1.Lease{
					ObjectMeta: metav1.ObjectMeta{Namespace: "jeblog", Name: presence.LeaseName("jeblog")},
					Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &renewed,
						AcquireTime: &renewed, LeaseDurationSeconds: &seconds},
				}
				if _, err := client.CoordinationV1().Leases("jeblog").Create(ctx, lease, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			for _, ev := range events {
				if _, err := client.CoreV1().Events("shop").Create(ctx, ev.DeepCopy(), metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			out := &syncBuffer{}
			logged, stop := replica(t, catchUpConfig(t), client, out)
			awaitLog(t, logged, "watching")
			awaitRecords(t, out, len(tc.want))
			stop()

			var got []string
			for _, r := range out.records(t) {
				got = append(got, r.Pod)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("delivered events about %v, want %v", got, tc.want)
			}
			for _, pod := range tc.want {
				found := false
				for _, g := range got {
					found = found || g == pod
				}
				if !found {
					t.Errorf("delivered events about %v, want %v", got, tc.want)
				}
			}
		})
	}
}
