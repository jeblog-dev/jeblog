package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	apiwatch "k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"

	"github.com/jeblog-dev/jeblog/internal/claim"
	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/presence"
)

func catchUpConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ha:
  claimTTL: 5s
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

// hookConfig delivers everything to a webhook, so that a test can make
// the sink fail or be slow.
func hookConfig(t *testing.T, hook string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ha:
  claimTTL: 5s
routes:
  - name: all
    sinks: [hook]
sinks:
  - name: hook
    type: slack
    slack:
      webhookURL: `+hook+`
`), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// failed is a warning about a deployment, so that no pod plays a part.
func failed(name string, at time.Time) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "about-" + name, UID: types.UID("ev-" + name)},
		InvolvedObject: corev1.ObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Namespace: "shop", Name: name,
			UID: types.UID("uid-" + name)},
		Type: "Warning", Reason: "Failed", Message: "it failed",
		Count: 1, FirstTimestamp: metav1.NewTime(at), LastTimestamp: metav1.NewTime(at),
	}
}

func written(t *testing.T, client *cluster, ev *corev1.Event) *corev1.Event {
	t.Helper()
	made, err := client.CoreV1().Events(ev.Namespace).Create(context.Background(), ev, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if made.ResourceVersion == "" {
		t.Fatal("the event was written without a resource version")
	}
	return made
}

// marks returns what the replicas have said in the heartbeat.
func marks(client *cluster) map[string]presence.Mark {
	out := map[string]presence.Mark{}
	lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), presence.LeaseName("jeblog"), metav1.GetOptions{})
	if err == nil {
		_ = json.Unmarshal([]byte(lease.Annotations["jeblog.dev/events-settled"]), &out)
	}
	return out
}

func upTo(client *cluster, identity string) int64 {
	n, _ := strconv.ParseInt(marks(client)[identity].UpTo, 10, 64)
	return n
}

// awaitMark waits until the replica says that it has settled the events up
// to the given one.
func awaitMark(t *testing.T, client *cluster, identity string, ev *corev1.Event) {
	t.Helper()
	want, _ := strconv.ParseInt(ev.ResourceVersion, 10, 64)
	for deadline := time.Now().Add(15 * time.Second); upTo(client, identity) < want; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("replica %s never said that it had settled the events up to %d: %+v", identity, want, marks(client))
		}
	}
}

// leftBehind is the heartbeat as an earlier run left it at some time, with
// what its replica had said of the events by then.
func leftBehind(t *testing.T, client *cluster, at time.Time, said map[string]presence.Mark) {
	t.Helper()
	renewed, seconds, holder := metav1.NewMicroTime(at), int32(5), "replica-old"
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "jeblog", Name: presence.LeaseName("jeblog")},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &renewed,
			AcquireTime: &renewed, LeaseDurationSeconds: &seconds},
	}
	if said != nil {
		data, err := json.Marshal(said)
		if err != nil {
			t.Fatal(err)
		}
		lease.Annotations = map[string]string{"jeblog.dev/events-settled": string(data)}
	}
	if _, err := client.CoordinationV1().Leases("jeblog").Create(context.Background(), lease, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func deliveredPods(t *testing.T, out *syncBuffer) []string {
	t.Helper()
	var got []string
	for _, r := range out.records(t) {
		got = append(got, r.Pod)
	}
	slices.Sort(got)
	return got
}

// An event that a running replica dropped, as that of a pod's first minutes,
// stays dropped when another replica starts, as in a rolling update. The
// pod of a job that ran for a minute is gone by then, and with it what the
// event was dropped for; judged again, it would be reported.
func TestStartingReplicaLeavesAloneWhatARunningOneSettled(t *testing.T) {
	t.Parallel()
	for name, age := range map[string]time.Duration{
		"an event of two minutes ago": 2 * time.Minute,
		"an event of a moment ago":    0,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := catchUpConfig(t)
			client := newCluster()
			ctx := context.Background()
			out := &syncBuffer{}

			running, _ := replicaNamed(t, cfg, client, out, "replica-old")
			awaitLog(t, running, "watching")
			// It says how far it has come once it has joined.
			for deadline := time.Now().Add(15 * time.Second); len(marks(client)) == 0; time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the running replica never said how far it had come")
				}
			}

			then := time.Now().Add(-age)
			runner := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "runner-abc", UID: "uid-runner-abc",
				CreationTimestamp: metav1.NewTime(then.Add(-time.Second))}}
			if _, err := client.CoreV1().Pods("shop").Create(ctx, runner, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond) // the pod gets to the cache
			ev := written(t, client, unscheduled("runner-abc", then))
			// Dropped, and said to be dealt with. That a replica which
			// starts waits for this word is held by
			// TestClaimsAreReadAfterTheMarks.
			awaitMark(t, client, "replica-old", ev)
			if recs := out.records(t); len(recs) != 0 {
				t.Fatalf("the running replica delivered %+v, want the event dropped", recs)
			}
			// The job is done and its pod is cleaned up.
			if err := client.CoreV1().Pods("shop").Delete(ctx, "runner-abc", metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}

			starting, _ := replicaNamed(t, cfg, client, out, "replica-new")
			awaitLog(t, starting, "watching")
			// The new replica vouches for the same events in turn, without
			// having been sent another one.
			awaitMark(t, client, "replica-new", ev)
			time.Sleep(300 * time.Millisecond)
			if recs := out.records(t); len(recs) != 0 {
				t.Fatalf("delivered %+v, want nothing.\nthe log of the starting replica:\n%s", recs, starting.String())
			}
			if log := starting.String(); !strings.Contains(log, "settledByAnotherReplica=1") || !strings.Contains(log, "judged=0") {
				t.Errorf("the starting replica does not say that it left the event alone:\n%s", log)
			}
		})
	}
}

// Without a word from a replica that ran, everything that maxAge allows is
// looked at: on the first start, after a version that said nothing, and
// when the replicas that ran collected fewer types of events.
func TestStartLooksBackTheWholeOfMaxAgeWhenNobodyHasSettledAnything(t *testing.T) {
	now := time.Now()
	for name, left := range map[string]func(t *testing.T, client *cluster, version string){
		"never ran": func(*testing.T, *cluster, string) {},
		"a heartbeat that says nothing of the events": func(t *testing.T, client *cluster, _ string) {
			leftBehind(t, client, now.Add(-4*time.Minute), nil)
		},
		"a replica that collected other events": func(t *testing.T, client *cluster, version string) {
			leftBehind(t, client, now.Add(-4*time.Minute), map[string]presence.Mark{
				"replica-old": {UpTo: version, Types: []string{"Normal"}, At: now.Add(-4 * time.Minute)},
			})
		},
		"what was said cannot be read": func(t *testing.T, client *cluster, _ string) {
			leftBehind(t, client, now.Add(-4*time.Minute), nil)
			lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), presence.LeaseName("jeblog"), metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			lease.Annotations = map[string]string{"jeblog.dev/events-settled": `{"replica-old": 7}`}
			if _, err := client.CoordinationV1().Leases("jeblog").Update(context.Background(), lease, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := newCluster()
			written(t, client, unscheduled("before", now.Add(-6*time.Minute)))
			last := written(t, client, unscheduled("during", now.Add(-2*time.Minute)))
			// Further back than maxAge nothing is looked at.
			written(t, client, unscheduled("long-ago", now.Add(-20*time.Minute)))
			left(t, client, last.ResourceVersion)

			out := &syncBuffer{}
			logged, stop := replica(t, catchUpConfig(t), client, out)
			awaitLog(t, logged, "watching")
			awaitRecords(t, out, 2)
			stop()
			if got, want := deliveredPods(t, out), []string{"before", "during"}; !slices.Equal(got, want) {
				t.Fatalf("delivered events about %v, want %v", got, want)
			}
		})
	}
}

// When what the other replicas have done cannot be read, nothing is taken
// for dealt with.
func TestStartLooksBackTheWholeOfMaxAgeWhenThePastCannotBeRead(t *testing.T) {
	now := time.Now()
	for name, resource := range map[string]string{"the heartbeat": "get", "the claims": "list"} {
		t.Run(name, func(t *testing.T) {
			client := newCluster()
			before := written(t, client, unscheduled("before", now.Add(-6*time.Minute)))
			leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
				"replica-old": {UpTo: before.ResourceVersion, Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
			})
			var failing atomic.Bool
			failing.Store(true)
			client.PrependReactor(resource, "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
				if failing.Load() {
					return true, nil, errors.New("the API server is away")
				}
				return false, nil, nil
			})

			out := &syncBuffer{}
			logged, _ := replica(t, catchUpConfig(t), client, out)
			awaitLog(t, logged, "could not tell what the running replicas have dealt with")
			failing.Store(false)
			awaitLog(t, logged, "watching")
			awaitRecords(t, out, 1)
			if got, want := deliveredPods(t, out), []string{"before"}; !slices.Equal(got, want) {
				t.Fatalf("delivered events about %v, want %v", got, want)
			}
		})
	}
}

// An event written while no replica ran is reported whatever time it
// bears, because it was written after what the replica that ran had said.
// The scheduler writes the final count of a series six to twelve minutes
// after the last occurrence, with the time of that occurrence.
func TestStartCatchesUpOnWhatWasWrittenDuringAnOutage(t *testing.T) {
	cfg := catchUpConfig(t)
	client := newCluster()
	out := &syncBuffer{}
	now := time.Now()

	// Seen by the replica that ran, and dropped or delivered by it.
	written(t, client, unscheduled("before", now.Add(-6*time.Minute)))
	again := written(t, client, unscheduled("again", now.Add(-5*time.Minute)))
	leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
		"replica-old": {UpTo: again.ResourceVersion, Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
	})
	// Written during the outage, about what happened before it.
	late := unscheduled("late", now.Add(-25*time.Minute))
	late.Series = &corev1.EventSeries{Count: 37, LastObservedTime: metav1.NewMicroTime(now.Add(-7 * time.Minute))}
	written(t, client, late)
	// And an event that the replica that ran had seen occurred again while
	// nobody was there: as it stands now, nobody has seen it.
	again.Series = &corev1.EventSeries{Count: 2, LastObservedTime: metav1.NewMicroTime(now.Add(-3 * time.Minute))}
	if _, err := client.CoreV1().Events("shop").Update(context.Background(), again, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	logged, stop := replica(t, cfg, client, out)
	awaitLog(t, logged, "watching")
	awaitRecords(t, out, 2)
	stop()
	if got, want := deliveredPods(t, out), []string{"again", "late"}; !slices.Equal(got, want) {
		t.Fatalf("delivered events about %v, want %v: what was written during the outage and that only.\nlog:\n%s", got, want, logged.String())
	}
}

// The versions of the events start over when their store is put back or
// replaced, and then say nothing: what a replica said before does not hold
// for an event that bears a later time than its word.
func TestWhatWasSaidDoesNotCoverWhatOccurredLater(t *testing.T) {
	cfg := catchUpConfig(t)
	client := newCluster()
	out := &syncBuffer{}
	now := time.Now()

	leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
		"replica-old": {UpTo: "40000", Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
	})
	written(t, client, unscheduled("before", now.Add(-3*time.Minute)))
	written(t, client, unscheduled("after", now.Add(-time.Minute)))

	logged, stop := replica(t, cfg, client, out)
	awaitLog(t, logged, "watching")
	awaitRecords(t, out, 1)
	stop()
	if got, want := deliveredPods(t, out), []string{"after"}; !slices.Equal(got, want) {
		t.Fatalf("delivered events about %v, want %v", got, want)
	}
}

// A hard kill: the replica that ran had claimed records, said that it had
// settled their events, and died. Its claims are all that is left of them.
func TestStartTakesOverWhatADeadReplicaHadClaimed(t *testing.T) {
	cfg := catchUpConfig(t)
	client := newCluster()
	ctx := context.Background()
	out := &syncBuffer{}
	now := time.Now()

	written(t, client, unscheduled("dropped", now.Add(-4*time.Minute)))
	claimed := written(t, client, unscheduled("claimed", now.Add(-3*time.Minute)))
	// Its replica had been trying for longer than maxAge.
	old := written(t, client, unscheduled("claimed-long-ago", now.Add(-30*time.Minute)))
	delivered := written(t, client, unscheduled("delivered", now.Add(-3*time.Minute)))
	leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
		"replica-old": {UpTo: delivered.ResourceVersion, Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
	})
	dead := claim.NewLeases(client.CoordinationV1().Leases("jeblog"), "jeblog", "replica-old")
	for _, ev := range []*corev1.Event{claimed, old, delivered} {
		key := "record/event/" + string(ev.UID) + "/1"
		if state, _, err := dead.Acquire(ctx, key, time.Second); err != nil || state != claim.Acquired {
			t.Fatalf("claiming: %v, %v", state, err)
		}
		if ev == delivered {
			if err := dead.Complete(ctx, key, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
	}
	time.Sleep(1100 * time.Millisecond) // the claims run out

	logged, _ := replica(t, cfg, client, out)
	awaitLog(t, logged, "watching")
	awaitRecords(t, out, 2)
	if got, want := deliveredPods(t, out), []string{"claimed", "claimed-long-ago"}; !slices.Equal(got, want) {
		t.Fatalf("delivered events about %v, want %v: the records that were claimed and not delivered, and those only", got, want)
	}
}

// A sink is in trouble while jeblog is rolled out, for instance because the
// rollout is what fixes it. The record waits for its sink at the old
// replica, which has said that it settled the event, and is stopped. The
// claim tells the new replica that the record is still owed.
func TestRolloutWhileASinkIsDown(t *testing.T) {
	t.Parallel()
	for name, occur := range map[string]func(t *testing.T, client *cluster){
		"an event": func(t *testing.T, client *cluster) {
			// A minute ago by its own account, written now: well within maxAge.
			ev := written(t, client, failed("checkout", time.Now().Add(-time.Minute)))
			awaitMark(t, client, "replica-old", ev)
		},
		// The sink has been down for longer than maxAge reaches back: the
		// crash is not one that a starting replica would report by itself.
		"a crash from before maxAge": func(t *testing.T, client *cluster) {
			pod := crashedPod("shop", "crashed", "c://crashed", 1)
			pod.Status.ContainerStatuses[0].LastTerminationState.Terminated.FinishedAt = metav1.NewTime(time.Now().Add(-3 * time.Hour))
			if _, err := client.CoreV1().Pods("shop").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var down atomic.Bool
			down.Store(true)
			var refused, taken atomic.Int32
			hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if down.Load() {
					refused.Add(1)
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				taken.Add(1)
				fmt.Fprint(w, "ok")
			}))
			defer hook.Close()

			cfg := hookConfig(t, hook.URL)
			client := newCluster()
			out := &syncBuffer{}
			running, stopRunning := replicaNamed(t, cfg, client, out, "replica-old")
			awaitLog(t, running, "watching")

			occur(t, client)
			for deadline := time.Now().Add(10 * time.Second); refused.Load() == 0; time.Sleep(20 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the running replica never tried to deliver the record")
				}
			}

			// The rollout: a new replica comes up, then the old one is stopped.
			starting, _ := replicaNamed(t, cfg, client, out, "replica-new")
			awaitLog(t, starting, "watching")
			stopRunning()

			// The sink is back.
			down.Store(false)
			for deadline := time.Now().Add(90 * time.Second); taken.Load() == 0; time.Sleep(100 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatalf("the record was never delivered: the sink refused it %d times while it was down, "+
						"and no replica offered it again after the old one was stopped.\nold replica:\n%s\nnew replica:\n%s",
						refused.Load(), running.String(), starting.String())
				}
			}
		})
	}
}

// The claims cannot be read when a replica starts. It starts all the same,
// and says what it cannot do; of the crashes only when it collects them.
func TestStartWithoutTheClaims(t *testing.T) {
	t.Parallel()
	const warning = "a crash older than maxAge that was claimed and not delivered is not taken up"
	for name, crashes := range map[string]bool{"crashes are collected": true, "crashes are not collected": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := catchUpConfig(t)
			cfg.Crashes.Enabled = crashes
			client := newCluster()
			client.PrependReactor("list", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("etcdserver: request timed out")
			})
			logged, _ := replicaNamed(t, cfg, client, &syncBuffer{}, "replica-a")
			awaitLog(t, logged, "watching")
			if said := strings.Contains(logged.String(), warning); said != crashes {
				t.Errorf("said that old crashes are not taken up: %v, want %v\n%s", said, crashes, logged.String())
			}
			if !strings.Contains(logged.String(), "looking back the whole of maxAge") {
				t.Errorf("did not say that it looks at all the events:\n%s", logged.String())
			}
		})
	}
}

// A burst of events, a sink that takes them one a second as Slack does, and
// a rollout before the burst is worked off. The old replica is given its
// time to drain and leaves the rest: what it had not got to, it has not
// said to be settled, so the new replica has all of it.
func TestRolloutDuringABacklog(t *testing.T) {
	t.Parallel()
	const burst = 45
	var mu sync.Mutex
	got := map[string]bool{}
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		for i := range burst {
			if name := fmt.Sprintf("burst-%02d", i); strings.Contains(string(body), name) {
				got[name] = true
			}
		}
		mu.Unlock()
		fmt.Fprint(w, "ok")
	}))
	defer hook.Close()
	delivered := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(got)
	}

	cfg := hookConfig(t, hook.URL)
	client := newCluster()
	out := &syncBuffer{}
	running, stopRunning := replicaNamed(t, cfg, client, out, "replica-old")
	awaitLog(t, running, "watching")

	at := time.Now().Add(-time.Minute)
	var last *corev1.Event
	for i := range burst {
		last = written(t, client, failed(fmt.Sprintf("burst-%02d", i), at))
	}
	// Long enough for the old replica to say what it can, were it to say
	// too much.
	time.Sleep(4 * time.Second)
	if n, want := upTo(client, "replica-old"), last.ResourceVersion; delivered() < burst-8 && strconv.FormatInt(n, 10) == want {
		t.Fatalf("the old replica says it has settled the events up to %s with %d of %d delivered", want, delivered(), burst)
	}

	starting, _ := replicaNamed(t, cfg, client, out, "replica-new")
	awaitLog(t, starting, "watching")
	stopRunning()
	afterDrain := delivered()

	for deadline := time.Now().Add(90 * time.Second); delivered() < burst; time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d events were delivered (%d by the time the old replica had drained); the rest are lost.\nnew replica:\n%s",
				delivered(), burst, afterDrain, starting.String())
		}
	}
}

// The other way of listing, as a watch that begins with what is there,
// tells as of which version the list is in the bookmark that ends it.
func TestListEnds(t *testing.T) {
	source := apiwatch.NewFakeWithOptions(apiwatch.FakeOptions{ChannelSize: 8})
	var listed []string
	w := listEnds(source, func(resourceVersion string) { listed = append(listed, resourceVersion) })
	defer w.Stop()

	bookmark := func(version string, annotations map[string]string) *corev1.Event {
		return &corev1.Event{ObjectMeta: metav1.ObjectMeta{ResourceVersion: version, Annotations: annotations}}
	}
	source.Add(failed("a", time.Now()))
	source.Action(apiwatch.Bookmark, bookmark("90", nil))
	source.Action(apiwatch.Bookmark, bookmark("100", map[string]string{metav1.InitialEventsAnnotationKey: "true"}))
	source.Modify(failed("a", time.Now()))
	source.Action(apiwatch.Bookmark, bookmark("120", nil))

	var kinds []apiwatch.EventType
	for range 5 {
		select {
		case ev := <-w.ResultChan():
			kinds = append(kinds, ev.Type)
			if ev.Type == apiwatch.Modified && !slices.Equal(listed, []string{"100"}) {
				t.Fatalf("told of the lists %v by the time the first event after the list came, want 100", listed)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("the watch passed on %v and then nothing", kinds)
		}
	}
	if want := []apiwatch.EventType{apiwatch.Added, apiwatch.Bookmark, apiwatch.Bookmark, apiwatch.Modified, apiwatch.Bookmark}; !slices.Equal(kinds, want) {
		t.Errorf("the watch passed on %v, want everything: %v", kinds, want)
	}
	if !slices.Equal(listed, []string{"100"}) {
		t.Errorf("told of the lists %v, want the one that the bookmark ended", listed)
	}
}

// handOver asks, as a replica that is about to start does, what the
// replicas before it have left.
func handOver(t *testing.T, client *cluster, ttl time.Duration) (func(string, time.Time) bool, func(string) bool) {
	t.Helper()
	heartbeat := presence.New(client.CoordinationV1().Leases("jeblog"), "jeblog", "replica-new", ttl).
		Settling([]string{"Warning"}, func() string { return "" }, time.Hour)
	leases := claim.NewLeases(client.CoordinationV1().Leases("jeblog"), "jeblog", "replica-new")
	return handedOver(context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil)), heartbeat, leases, "jeblog", ttl)
}

// say writes what a running replica says of the events into the heartbeat.
func say(client *cluster, upTo string) {
	ctx := context.Background()
	lease, err := client.CoordinationV1().Leases("jeblog").Get(ctx, presence.LeaseName("jeblog"), metav1.GetOptions{})
	if err != nil {
		return
	}
	data, _ := json.Marshal(map[string]presence.Mark{"replica-old": {UpTo: upTo, Types: []string{"Warning"}, At: time.Now()}})
	lease.Annotations["jeblog.dev/events-settled"] = string(data)
	_, _ = client.CoordinationV1().Leases("jeblog").Update(ctx, lease, metav1.UpdateOptions{})
}

// leaseReads returns the reads of the Leases that were made, in order.
func leaseReads(client *cluster) (verbs []string) {
	for _, a := range client.Actions() {
		if a.GetResource().Resource == "leases" && (a.GetVerb() == "get" || a.GetVerb() == "list") {
			verbs = append(verbs, a.GetVerb())
		}
	}
	return verbs
}

// A replica that runs says again how far it has come with every heartbeat.
// One that starts waits for that word, and lists the claims only after its
// last look at it: a claim on an event that the word covers was there when
// the word was written, and so is in a list made afterwards.
func TestClaimsAreReadAfterTheMarks(t *testing.T) {
	t.Parallel()
	client := newCluster()
	now := time.Now()
	leftBehind(t, client, now, map[string]presence.Mark{
		"replica-old": {UpTo: "50", Types: []string{"Warning"}, At: now},
	})
	go func() {
		time.Sleep(600 * time.Millisecond)
		say(client, "60")
	}()
	client.ClearActions()
	began := time.Now()
	settled, unfinished := handOver(t, client, 5*time.Second)
	if settled == nil || unfinished == nil {
		t.Fatal("nothing was handed over")
	}
	if !settled("60", now.Add(-time.Minute)) {
		t.Fatal("what the running replica said while this one waited was not read")
	}
	if took := time.Since(began); took > 2*time.Second {
		t.Errorf("waited %v, though the running replica had spoken after 600ms", took)
	}
	reads := leaseReads(client)
	if n := len(reads); n < 3 || reads[n-1] != "list" || slices.Index(reads, "list") != n-1 {
		t.Fatalf("reads of the leases: %v; want the heartbeat read more than once, and then the claims listed", reads)
	}
}

// With nobody running there is nothing to wait for: what was said last
// stands. The wait is counted from that word, not from the start.
func TestStartDoesNotWaitForAWordThatWillNotCome(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		said time.Duration
		most time.Duration
	}{
		// A replica that ran would have spoken again within a third of the TTL.
		"said longer ago than a running replica lets pass": {4 * time.Second, time.Second},
		"said long ago":     {time.Minute, time.Second},
		"said a moment ago": {0, 4 * time.Second},
		// By a replica whose clock is ahead of this one's, and which is gone.
		"said at a time that has not come": {-20 * time.Second, 4 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			client := newCluster()
			at := time.Now().Add(-c.said)
			leftBehind(t, client, at, map[string]presence.Mark{"replica-old": {UpTo: "50", Types: []string{"Warning"}, At: at}})
			began := time.Now()
			settled, unfinished := handOver(t, client, 5*time.Second)
			took := time.Since(began)
			if settled == nil || unfinished == nil || !settled("50", at.Add(-time.Minute)) {
				t.Fatal("what was said last does not stand")
			}
			if took > c.most || c.said <= 0 && took < 2*time.Second {
				t.Errorf("waited %v", took)
			}
		})
	}
}

// The word of a running replica comes a third of the TTL after the one
// before, and a little later than that for the time it takes to write.
// The replica that starts looks once more when its wait is over, or it
// would miss the word by the time between two looks.
func TestStartLooksOnceMoreWhenTheWaitIsOver(t *testing.T) {
	t.Parallel()
	const ttl = 5 * time.Second
	client := newCluster()
	now := time.Now()
	leftBehind(t, client, now, map[string]presence.Mark{"replica-old": {UpTo: "50", Types: []string{"Warning"}, At: now}})
	// Every look between the first and the last comes to nothing.
	var gets atomic.Int32
	var saying atomic.Bool
	first := make(chan struct{})
	over := now.Add(ttl/3 + time.Second - 50*time.Millisecond)
	client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if gets.Add(1) == 1 {
			close(first)
			return false, nil, nil
		}
		if saying.Load() || time.Now().After(over) {
			return false, nil, nil
		}
		return true, nil, errors.New("etcdserver: request timed out")
	})
	go func() {
		// Only after the first look, whenever that comes.
		<-first
		time.Sleep(100 * time.Millisecond)
		saying.Store(true)
		say(client, "60")
		saying.Store(false)
	}()
	settled, unfinished := handOver(t, client, ttl)
	if settled == nil || unfinished == nil || !settled("60", now.Add(-time.Minute)) {
		t.Fatalf("the word that came during the wait was not read at its end (%d reads)", gets.Load())
	}
}

// One read that fails while the replica waits does not undo what it has
// read: taking nothing for dealt with would bring back what was dropped.
func TestAFailedReadWhileWaitingLeavesWhatWasRead(t *testing.T) {
	t.Parallel()
	client := newCluster()
	now := time.Now()
	leftBehind(t, client, now, map[string]presence.Mark{"replica-old": {UpTo: "50", Types: []string{"Warning"}, At: now}})
	var gets atomic.Int32
	client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		if gets.Add(1) == 2 {
			return true, nil, errors.New("etcdserver: request timed out")
		}
		return false, nil, nil
	})
	settled, unfinished := handOver(t, client, 5*time.Second)
	if settled == nil || unfinished == nil || !settled("50", now.Add(-time.Minute)) {
		t.Fatalf("one failed read out of %d undid what had been read", gets.Load())
	}
}

// An event is taken for dealt with when any replica has said so, and only
// by what can be compared.
func TestSettledGoesByAnyMarkThatCoversTheEvent(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	t.Run("any mark", func(t *testing.T) {
		client := newCluster()
		leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
			"gone": {UpTo: "200", Types: []string{"Warning"}, At: now.Add(-3 * time.Minute)},
			"ran":  {UpTo: "150", Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
		})
		settled, _ := handOver(t, client, 5*time.Second)
		if settled == nil {
			t.Fatal("no marks were read")
		}
		for _, c := range []struct {
			version string
			ago     time.Duration
			want    bool
		}{
			{"180", 4 * time.Minute, true},   // by the earlier word
			{"140", 150 * time.Second, true}, // by the later word
			{"150", 2 * time.Minute, true},   // at the very version and time of a word
			{"200", 3 * time.Minute, true},
			{"201", 4 * time.Minute, false},   // written after either
			{"180", 170 * time.Second, false}, // occurred after the word that would cover it
			{"151", 150 * time.Second, false},
		} {
			if got := settled(c.version, now.Add(-c.ago)); got != c.want {
				t.Errorf("an event of version %s that occurred %v ago: settled %v, want %v", c.version, c.ago, got, c.want)
			}
		}
	})
	t.Run("versions that cannot be compared", func(t *testing.T) {
		client := newCluster()
		leftBehind(t, client, now.Add(-2*time.Minute), map[string]presence.Mark{
			"odd": {UpTo: "abc", Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
			"ran": {UpTo: "150", Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
		})
		settled, _ := handOver(t, client, 5*time.Second)
		if settled == nil {
			t.Fatal("no marks were read")
		}
		for _, version := range []string{"", "0", "abc", "160"} {
			if settled(version, now.Add(-5*time.Minute)) {
				t.Errorf("an event of version %q is taken for settled", version)
			}
		}
	})
	t.Run("claims without marks", func(t *testing.T) {
		client := newCluster()
		dead := claim.NewLeases(client.CoordinationV1().Leases("jeblog"), "jeblog", "replica-old")
		if _, _, err := dead.Acquire(context.Background(), "record/event/ev-x/1", time.Second); err != nil {
			t.Fatal(err)
		}
		settled, unfinished := handOver(t, client, 5*time.Second)
		if settled != nil {
			t.Error("something is taken for settled without a mark")
		}
		if unfinished == nil || !unfinished("event/ev-x/1") || unfinished("event/ev-y/1") {
			t.Error("the claim that is not done was not found without a mark")
		}
	})
}

// streaming is a fake API server that can stream the list an informer
// starts with, as a real one does: the objects that are there, then the
// bookmark that ends the list.
type streaming struct{ *cluster }

func (streaming) IsWatchListSemanticsUnSupported() bool { return false }

func newStreaming(t *testing.T) streaming {
	client := newCluster()
	client.PrependWatchReactor("*", func(action k8stesting.Action) (bool, apiwatch.Interface, error) {
		asked, ok := action.(k8stesting.WatchActionImpl)
		if !ok || asked.ListOptions.SendInitialEvents == nil || !*asked.ListOptions.SendInitialEvents {
			return false, nil, nil
		}
		var kind string
		var bookmark metav1.Object
		switch action.GetResource().Resource {
		case "pods":
			kind, bookmark = "Pod", &corev1.Pod{}
		case "events":
			kind, bookmark = "Event", &corev1.Event{}
		case "horizontalpodautoscalers":
			kind, bookmark = "HorizontalPodAutoscaler", &autoscalingv2.HorizontalPodAutoscaler{}
		default:
			t.Errorf("a streamed list of %s was asked for", action.GetResource().Resource)
			return false, nil, nil
		}
		// The watch first, so that nothing falls between it and the list.
		// Not through the client: it is locked while it asks its reactors.
		inner, err := client.Tracker().Watch(action.GetResource(), action.GetNamespace(), asked.ListOptions)
		if err != nil {
			return true, nil, err
		}
		list, err := client.Tracker().List(action.GetResource(), action.GetResource().GroupVersion().WithKind(kind), action.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		as, err := meta.ListAccessor(list)
		if err != nil {
			return true, nil, err
		}
		n := meta.LenList(list)
		bookmark.SetResourceVersion(as.GetResourceVersion())
		bookmark.SetAnnotations(map[string]string{metav1.InitialEventsAnnotationKey: "true"})

		ch := make(chan apiwatch.Event)
		proxy := apiwatch.NewProxyWatcher(ch)
		go func() {
			defer inner.Stop()
			send := func(ev apiwatch.Event) bool {
				select {
				case ch <- ev:
					return true
				case <-proxy.StopChan():
					return false
				}
			}
			for sent := 0; ; sent++ {
				if sent == n && !send(apiwatch.Event{Type: apiwatch.Bookmark, Object: bookmark.(runtime.Object)}) {
					return
				}
				select {
				case ev := <-inner.ResultChan():
					if !send(ev) {
						return
					}
				case <-proxy.StopChan():
					return
				}
			}
		}()
		return true, proxy, nil
	})
	return streaming{client}
}

// Against an API server that streams the list, which is what a real one
// does for this client, the replica is told the version of the list by the
// bookmark that ends it: it leaves alone what was settled, says how far it
// has come, and goes on saying so as the watch brings more.
func TestStreamedListTellsHowFarTheReplicaHasCome(t *testing.T) {
	t.Parallel()
	cfg := catchUpConfig(t)
	client := newStreaming(t)
	out := &syncBuffer{}
	now := time.Now()

	before := written(t, client.cluster, unscheduled("before", now.Add(-6*time.Minute)))
	leftBehind(t, client.cluster, now.Add(-2*time.Minute), map[string]presence.Mark{
		"replica-old": {UpTo: before.ResourceVersion, Types: []string{"Warning"}, At: now.Add(-2 * time.Minute)},
	})
	late := written(t, client.cluster, unscheduled("late", now.Add(-time.Minute)))

	ctx, cancel := context.WithCancel(context.Background())
	logged := &syncBuffer{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := serve(ctx, slog.New(slog.NewTextHandler(logged, nil)), cfg, client, "jeblog", "jeblog", "replica-new", out); err != nil {
			t.Errorf("serve: %v", err)
		}
	}()
	defer func() { cancel(); <-done }()

	awaitLog(t, logged, "watching")
	awaitRecords(t, out, 1)
	if got := deliveredPods(t, out); !slices.Equal(got, []string{"late"}) {
		t.Fatalf("delivered events about %v, want the one written after the mark.\nlog:\n%s", got, logged.String())
	}
	// It vouches for the list it was streamed, and for what the watch
	// brings after it.
	awaitMark(t, client.cluster, "replica-new", late)
	awaitMark(t, client.cluster, "replica-new", written(t, client.cluster, unscheduled("next", time.Now())))
	// What the replica that is gone said two minutes ago is kept: it has
	// something to tell for as long as maxAge reaches back.
	if _, kept := marks(client.cluster)["replica-old"]; !kept {
		t.Errorf("the word of the replica that ran before is gone: %+v", marks(client.cluster))
	}
}

// A crash is settled by the pipeline as well, and is none of the events'
// business: the count of what is unsettled stays right after one.
func TestCrashesDoNotCountAsEvents(t *testing.T) {
	t.Parallel()
	cfg := catchUpConfig(t)
	client := newCluster()
	ctx := context.Background()
	out := &syncBuffer{}
	logged, _ := replicaNamed(t, cfg, client, out, "replica-a")
	awaitLog(t, logged, "watching")

	ev := written(t, client, failed("checkout", time.Now()))
	awaitMark(t, client, "replica-a", ev)
	if _, err := client.CoreV1().Pods("shop").Create(ctx, crashedPod("shop", "crashed", "c://crashed", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	awaitRecords(t, out, 2)
	// Something else about the event changes: no record, and the replica
	// has seen the events up to there.
	ev.Labels = map[string]string{"touched": "yes"}
	touched, err := client.CoreV1().Events("shop").Update(ctx, ev, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	awaitMark(t, client, "replica-a", touched)
	// And an event that makes a record is vouched for only with its record.
	awaitMark(t, client, "replica-a", written(t, client, failed("cart", time.Now())))
	awaitRecords(t, out, 3)
}

// A single replica that is stopped says how far it came, so that the one
// that replaces it does not judge again what was dropped a moment before.
func TestStoppedReplicaSaysHowFarItCame(t *testing.T) {
	t.Parallel()
	cfg := catchUpConfig(t)
	client := newCluster()
	ctx := context.Background()
	out := &syncBuffer{}

	running, stopRunning := replicaNamed(t, cfg, client, out, "replica-old")
	awaitLog(t, running, "watching")
	for deadline := time.Now().Add(15 * time.Second); len(marks(client)) == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the running replica never said how far it had come")
		}
	}
	// Right after a heartbeat, so that the next one is some way off.
	said := marks(client)["replica-old"].At
	for deadline := time.Now().Add(15 * time.Second); !marks(client)["replica-old"].At.After(said); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the running replica never said again how far it had come")
		}
	}
	now := time.Now()
	runner := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "runner-abc", UID: "uid-runner-abc",
		CreationTimestamp: metav1.NewTime(now.Add(-time.Second))}}
	if _, err := client.CoreV1().Pods("shop").Create(ctx, runner, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // the pod gets to the cache
	ev := written(t, client, unscheduled("runner-abc", now))
	time.Sleep(300 * time.Millisecond) // the event is dropped
	stopRunning()
	if version, _ := strconv.ParseInt(ev.ResourceVersion, 10, 64); upTo(client, "replica-old") < version {
		t.Fatalf("the stopped replica left %+v, want its last word to cover the event of version %d", marks(client), version)
	}
	if err := client.CoreV1().Pods("shop").Delete(ctx, "runner-abc", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	starting, _ := replicaNamed(t, cfg, client, out, "replica-new")
	awaitLog(t, starting, "watching")
	awaitMark(t, client, "replica-new", ev)
	time.Sleep(300 * time.Millisecond)
	if recs := out.records(t); len(recs) != 0 {
		t.Fatalf("delivered %+v, want nothing.\nthe log of the starting replica:\n%s", recs, starting.String())
	}
}
