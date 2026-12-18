package watch

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

var now = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

type submitted struct {
	rec    *model.Record
	enrich func(context.Context, *model.Record)
}

func newCrashes(t *testing.T, pods ...*corev1.Pod) (*Crashes, *[]submitted) {
	t.Helper()
	c, got, _, _ := newCrashesOn(t, pods...)
	return c, got
}

// newCrashesOn also returns the pod cache and the API the watcher reads from.
func newCrashesOn(t *testing.T, pods ...*corev1.Pod) (*Crashes, *[]submitted, cache.Indexer, *fake.Clientset) {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	client := fake.NewClientset()
	for _, p := range pods {
		if err := indexer.Add(p); err != nil {
			t.Fatal(err)
		}
		if _, err := client.CoreV1().Pods(p.Namespace).Create(context.Background(), p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	var got []submitted
	return &Crashes{
		Cluster: "test",
		Config:  config.Crashes{Enabled: true, TailLines: 10, LimitBytes: 1024},
		MaxAge:  10 * time.Minute,
		Client:  client.CoreV1(),
		Pods:    corelisters.NewPodLister(indexer),
		Submit: func(rec *model.Record, enrich func(context.Context, *model.Record)) {
			got = append(got, submitted{rec, enrich})
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:    func() time.Time { return now },
	}, &got, indexer, client
}

func terminated(id string, exit int32, ago time.Duration) *corev1.ContainerStateTerminated {
	return &corev1.ContainerStateTerminated{
		ContainerID: id,
		ExitCode:    exit,
		Reason:      "Error",
		StartedAt:   metav1.NewTime(now.Add(-ago - time.Minute)),
		FinishedAt:  metav1.NewTime(now.Add(-ago)),
	}
}

func pod(statuses ...corev1.ContainerStatus) *corev1.Pod {
	controller := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "shop", Name: "checkout-7d9f8-abcde", UID: "uid-1",
			Labels:          map[string]string{"app": "checkout", "pod-template-hash": "7d9f8"},
			OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "checkout-7d9f8", Controller: &controller}},
		},
		Spec:   corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{ContainerStatuses: statuses},
	}
}

func TestObserveRestartedContainer(t *testing.T) {
	p := pod(corev1.ContainerStatus{
		Name:                 "app",
		RestartCount:         3,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("containerd://old", 137, time.Minute)},
	})
	p.Status.ContainerStatuses[0].LastTerminationState.Terminated.Reason = "OOMKilled"
	c, got := newCrashes(t, p)
	c.Observe(p)

	if len(*got) != 1 {
		t.Fatalf("submitted %d records, want 1", len(*got))
	}
	rec := (*got)[0].rec
	if rec.ID != "crash/uid-1/app/containerd://old" {
		t.Errorf("ID = %q", rec.ID)
	}
	if rec.Kind != model.KindCrash || rec.Namespace != "shop" || rec.Pod != p.Name || rec.Container != "app" ||
		rec.Node != "node-1" || rec.Workload != "Deployment/checkout" || rec.Reason != "OOMKilled" || rec.Cluster != "test" {
		t.Errorf("unexpected record: %+v", rec)
	}
	if rec.Crash.ExitCode != 137 || rec.Crash.RestartCount != 3 || rec.Crash.InitContainer {
		t.Errorf("unexpected crash: %+v", rec.Crash)
	}

	(*got)[0].enrich(context.Background(), rec)
	if rec.Crash.Logs != "fake logs" || rec.Crash.LogsError != "" {
		t.Errorf("logs = %q, error = %q", rec.Crash.Logs, rec.Crash.LogsError)
	}
}

func TestObserveIsStableAcrossRestartOfTheSameTermination(t *testing.T) {
	// First the container is seen dead, then restarted: the same termination
	// moves from state to lastState and must keep its ID.
	dead := pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("containerd://a", 1, time.Second)}})
	restarted := pod(corev1.ContainerStatus{Name: "app", RestartCount: 1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("containerd://a", 1, time.Second)}})
	c, got := newCrashes(t)
	c.Observe(dead)
	c.Observe(restarted)
	if len(*got) != 2 || (*got)[0].rec.ID != (*got)[1].rec.ID {
		t.Fatalf("the same termination must produce the same ID: %+v", *got)
	}
}

func TestObserveCrashLoopReportsBothTerminations(t *testing.T) {
	p := pod(corev1.ContainerStatus{Name: "app", RestartCount: 2,
		State:                corev1.ContainerState{Terminated: terminated("containerd://b", 1, time.Second)},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("containerd://a", 1, time.Minute)}})
	c, got := newCrashes(t)
	c.Observe(p)
	if len(*got) != 2 || (*got)[0].rec.ID == (*got)[1].rec.ID {
		t.Fatalf("want two distinct records, got %+v", *got)
	}
}

func TestObserveSkips(t *testing.T) {
	deleted := metav1.NewTime(now)
	cases := map[string]*corev1.Pod{
		"clean exit": pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("c://a", 0, time.Second)}}),
		"too old":    pod(corev1.ContainerStatus{Name: "app", LastTerminationState: corev1.ContainerState{Terminated: terminated("c://a", 1, time.Hour)}}),
		"running":    pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}),
		"being deleted": func() *corev1.Pod {
			p := pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("c://a", 143, time.Second)}})
			p.DeletionTimestamp = &deleted
			return p
		}(),
	}
	for name, p := range cases {
		t.Run(name, func(t *testing.T) {
			c, got := newCrashes(t)
			c.Observe(p)
			if len(*got) != 0 {
				t.Fatalf("submitted %d records, want none", len(*got))
			}
		})
	}
}

func TestObserveCleanExitsWhenAsked(t *testing.T) {
	c, got := newCrashes(t)
	c.Config.IncludeCleanExits = true
	c.Observe(pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("c://a", 0, time.Second)}}))
	if len(*got) != 1 {
		t.Fatalf("submitted %d records, want 1", len(*got))
	}
}

func TestObserveInitContainer(t *testing.T) {
	p := pod()
	p.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: "migrate",
		State: corev1.ContainerState{Terminated: terminated("c://init", 2, time.Second)}}}
	c, got := newCrashes(t)
	c.Observe(p)
	if len(*got) != 1 || !(*got)[0].rec.Crash.InitContainer || (*got)[0].rec.Container != "migrate" {
		t.Fatalf("unexpected records: %+v", *got)
	}
}

func TestLocate(t *testing.T) {
	status := corev1.ContainerStatus{Name: "app",
		State:                corev1.ContainerState{Terminated: terminated("c://current", 1, time.Second)},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("c://previous", 1, time.Minute)}}
	p := pod(status)
	c, _ := newCrashes(t, p)
	rec := &model.Record{Namespace: p.Namespace, Pod: p.Name, Container: "app", Crash: &model.Crash{}}

	cases := []struct {
		id   string
		want instance
	}{
		{"c://current", instanceCurrent},
		{"c://previous", instancePrevious},
		{"c://two-restarts-ago", instanceGone},
	}
	for _, tc := range cases {
		if got := c.locate(rec, p.UID, tc.id); got != tc.want {
			t.Errorf("locate(%s) = %v, want %v", tc.id, got, tc.want)
		}
	}
	// A pod that was replaced by another of the same name is a different pod.
	if got := c.locate(rec, "other-uid", "c://current"); got != instanceMissing {
		t.Errorf("locate on a replaced pod = %v, want missing", got)
	}
	gone := &model.Record{Namespace: p.Namespace, Pod: "deleted", Container: "app", Crash: &model.Crash{}}
	if got := c.locate(gone, p.UID, "c://current"); got != instanceMissing {
		t.Errorf("locate on a deleted pod = %v, want missing", got)
	}
}

// A pod of the same name is not the pod that crashed: asking for its logs by
// name would put the logs of the wrong pod into the record.
func TestLogsOfAReplacedPodAreNotFetched(t *testing.T) {
	replacement := pod(corev1.ContainerStatus{Name: "app", RestartCount: 1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("c://of-the-new-pod", 1, time.Second)}})
	replacement.UID = "uid-2"
	c, _, _, client := newCrashesOn(t, replacement)
	requests := 0
	client.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "log" {
			requests++
		}
		return false, nil, nil
	})
	rec := &model.Record{Namespace: replacement.Namespace, Pod: replacement.Name, Container: "app", Crash: &model.Crash{}}

	c.fetchLogs(context.Background(), rec, "uid-1", "c://of-the-old-pod")
	if rec.Crash.Logs != "" || !strings.Contains(rec.Crash.LogsError, "pod was deleted") {
		t.Errorf("logs = %q, error = %q; want no logs and the reason", rec.Crash.Logs, rec.Crash.LogsError)
	}
	if requests != 0 {
		t.Errorf("the API was asked %d times for the logs of a pod that is not the one that crashed", requests)
	}
}

// A pod deleted right after its logs were read does not take them with it.
func TestLogsReadBeforeThePodWentAwayAreKept(t *testing.T) {
	p := pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("c://a", 1, time.Second)}})
	c, _, indexer, client := newCrashesOn(t, p)
	requests := 0
	client.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "log" {
			requests++
			// The pod leaves the cache while its logs are on the way.
			if err := indexer.Delete(p); err != nil {
				t.Error(err)
			}
		}
		return false, nil, nil
	})
	rec := &model.Record{Namespace: p.Namespace, Pod: p.Name, Container: "app", Crash: &model.Crash{}}

	c.fetchLogs(context.Background(), rec, p.UID, "c://a")
	if rec.Crash.Logs != "fake logs" || rec.Crash.LogsError != "" {
		t.Errorf("logs = %q, error = %q; want the logs that were read", rec.Crash.Logs, rec.Crash.LogsError)
	}
	if requests != 1 {
		t.Errorf("the logs were requested %d times, want once", requests)
	}
}

// While jeblog runs, a termination is reported when it appears, once, and
// however long ago it happened: the handler may be late, the crash is not old.
func TestChangedReportsWhatIsNew(t *testing.T) {
	running := pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}})
	crashed := pod(corev1.ContainerStatus{Name: "app",
		State: corev1.ContainerState{Terminated: terminated("c://a", 1, 3*time.Hour)}})
	restarted := pod(corev1.ContainerStatus{Name: "app", RestartCount: 1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("c://a", 1, 3*time.Hour)}})
	again := pod(corev1.ContainerStatus{Name: "app", RestartCount: 1,
		State:                corev1.ContainerState{Terminated: terminated("c://b", 1, time.Second)},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("c://a", 1, 3*time.Hour)}})
	c, got := newCrashes(t)

	c.Changed(running, crashed)
	if len(*got) != 1 || (*got)[0].rec.ID != "crash/uid-1/app/c://a" {
		t.Fatalf("a crash that waited three hours for its turn was not reported: %+v", *got)
	}
	c.Changed(crashed, restarted) // the same termination, moved to lastState
	c.Changed(restarted, restarted)
	if len(*got) != 1 {
		t.Fatalf("a termination that was there before was reported again: %d records", len(*got))
	}
	c.Changed(restarted, again)
	if len(*got) != 2 || (*got)[1].rec.ID != "crash/uid-1/app/c://b" {
		t.Fatalf("the second crash was not reported: %+v", *got)
	}
	// A pod that shows up crashed, with nothing to compare it to.
	c.Changed(nil, crashed)
	if len(*got) != 3 {
		t.Fatalf("a pod that appeared with a terminated container was not reported")
	}
}

// A crash that a replica claimed and did not deliver is taken up by one
// that starts, however long ago it was: nothing else would deliver it once
// the other replica is gone.
func TestOldCrashThatIsClaimedAndNotDeliveredIsTakenUp(t *testing.T) {
	old := func(name string) *corev1.Pod {
		p := pod(corev1.ContainerStatus{Name: "app", RestartCount: 2, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", ContainerID: "c://" + name,
				FinishedAt: metav1.NewTime(now.Add(-3 * time.Hour))}}})
		p.Name, p.UID = name, types.UID("uid-"+name)
		return p
	}
	c, got := newCrashes(t)
	var asked []string
	c.Unfinished = func(id string) bool {
		asked = append(asked, id)
		return strings.Contains(id, "uid-owed")
	}
	c.Observe(old("owed"))
	c.Observe(old("done"))
	if len(*got) != 1 || (*got)[0].rec.Pod != "owed" {
		t.Fatalf("%d records, want the one of the crash that is claimed and not delivered", len(*got))
	}
	if len(asked) != 2 {
		t.Errorf("asked about %v, want both crashes", asked)
	}

	// A crash within MaxAge is reported whatever the claims say.
	c, got = newCrashes(t)
	c.Unfinished = func(string) bool { return false }
	recent := old("recent")
	recent.Status.ContainerStatuses[0].State.Terminated.FinishedAt = metav1.NewTime(now.Add(-time.Minute))
	c.Observe(recent)
	if len(*got) != 1 {
		t.Errorf("%d records for a crash of a minute ago, want 1", len(*got))
	}
}

// The kubelet reports a container it lost track of as terminated without
// saying when. Such a termination must get old like any other, or it would
// be reported again after every restart of jeblog.
func TestTerminationWithoutAFinishTimeGetsOld(t *testing.T) {
	unknown := func(lost time.Duration) *corev1.Pod {
		p := pod(corev1.ContainerStatus{Name: "app", RestartCount: 2, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "ContainerStatusUnknown"}}})
		p.CreationTimestamp = metav1.NewTime(now.Add(-48 * time.Hour))
		p.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodScheduled, LastTransitionTime: metav1.NewTime(now.Add(-48 * time.Hour))},
			{Type: corev1.PodReady, LastTransitionTime: metav1.NewTime(now.Add(-lost))},
		}
		return p
	}
	c, got := newCrashes(t)

	c.Observe(unknown(3 * time.Hour))
	if len(*got) != 0 {
		t.Fatalf("a termination from three hours ago was reported at startup: %+v", (*got)[0].rec)
	}
	c.Observe(unknown(time.Minute))
	if len(*got) != 1 {
		t.Fatalf("submitted %d records, want 1", len(*got))
	}
	rec := (*got)[0].rec
	if rec.ID != "crash/uid-1/app/restart-2" {
		t.Errorf("ID = %q, want one that tells the restarts apart", rec.ID)
	}
	if !rec.Time.Equal(now.Add(-time.Minute)) || !rec.Crash.FinishedAt.IsZero() {
		t.Errorf("time = %v, finishedAt = %v; want the time the pod last changed and no made-up finish time", rec.Time, rec.Crash.FinishedAt)
	}

	// After the restart the same termination is the previous instance.
	restarted := unknown(time.Minute)
	cs := &restarted.Status.ContainerStatuses[0]
	cs.LastTerminationState, cs.State, cs.RestartCount = cs.State, corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, 3
	c.Observe(restarted)
	if len(*got) != 2 || (*got)[1].rec.ID != rec.ID {
		t.Errorf("the same termination changed its ID after the restart: %+v", *got)
	}
}

func TestLogsThatAreGoneAreReportedAsSuch(t *testing.T) {
	p := pod(corev1.ContainerStatus{Name: "app",
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("c://newer", 1, time.Second)}})
	c, _ := newCrashes(t, p)
	failures := 0
	c.OnLogError = func() { failures++ }
	rec := &model.Record{Namespace: p.Namespace, Pod: p.Name, Container: "app", Crash: &model.Crash{}}

	c.fetchLogs(context.Background(), rec, p.UID, "c://older")
	if rec.Crash.Logs != "" || !strings.Contains(rec.Crash.LogsError, "restarted again") || failures != 1 {
		t.Errorf("logs = %q, error = %q, failures = %d", rec.Crash.Logs, rec.Crash.LogsError, failures)
	}
}

func TestReadTail(t *testing.T) {
	cases := []struct {
		name, in string
		limit    int
		want     string
	}{
		{"short", "one\ntwo\n", 100, "one\ntwo\n"},
		{"empty", "", 100, ""},
		{"cut on a line boundary", "first line\nsecond line\nthird\n", 16, "third\n"},
		{"one long line keeps its end", strings.Repeat("x", 50) + "END", 10, "xxxxxxxEND"},
		{"invalid utf-8", "ok\xff\n", 100, "ok�\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readTail(strings.NewReader(tc.in), tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("readTail = %q, want %q", got, tc.want)
			}
		})
	}

	// Much more than the limit, in small reads.
	var big strings.Builder
	for i := range 100000 {
		big.WriteString("line ")
		big.WriteString(strings.Repeat("y", i%7))
		big.WriteString("\n")
	}
	big.WriteString("the end\n")
	got, err := readTail(iotestOneByte{strings.NewReader(big.String())}, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) > 4096 || !strings.HasSuffix(got, "the end\n") || !strings.HasPrefix(got, "line ") {
		t.Errorf("unexpected tail (%d bytes): %.40q ... %.20q", len(got), got, got[len(got)-20:])
	}
}

type iotestOneByte struct{ r io.Reader }

func (o iotestOneByte) Read(p []byte) (int, error) {
	if len(p) > 7 {
		p = p[:7]
	}
	return o.r.Read(p)
}

func TestWorkload(t *testing.T) {
	yes := true
	owned := func(kind, name string, labels map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{Kind: kind, Name: name, Controller: &yes}}}}
	}
	cases := []struct {
		pod  *corev1.Pod
		want string
	}{
		{owned("ReplicaSet", "checkout-7d9f8", map[string]string{"pod-template-hash": "7d9f8"}), "Deployment/checkout"},
		{owned("ReplicaSet", "standalone", nil), "ReplicaSet/standalone"},
		{owned("ReplicaSet", "other-name", map[string]string{"pod-template-hash": "7d9f8"}), "ReplicaSet/other-name"},
		{owned("StatefulSet", "db", nil), "StatefulSet/db"},
		{owned("DaemonSet", "agent", nil), "DaemonSet/agent"},
		{owned("Job", "backup-29384", nil), "Job/backup-29384"},
		{&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "bare"}}, "Pod/bare"},
		{&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", OwnerReferences: []metav1.OwnerReference{{Kind: "Node", Name: "n"}}}}, "Pod/p"},
		// The mirror pod of a static pod is controlled by its node.
		{owned("Node", "cp-1", nil), "Pod/p"},
	}
	for _, tc := range cases {
		if got := Workload(tc.pod); got != tc.want {
			t.Errorf("Workload = %q, want %q", got, tc.want)
		}
	}
}

// A pod that Kubernetes took down as a whole did not crash, whatever exit
// codes its containers left behind.
func TestDisruptedPodsAreNotCrashes(t *testing.T) {
	stopped := func() *corev1.Pod {
		return pod(corev1.ContainerStatus{Name: "app", State: corev1.ContainerState{Terminated: terminated("c://a", 137, time.Second)}})
	}
	cases := map[string]func(*corev1.Pod){
		"evicted through the API": func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "EvictionByEvictionAPI"}}
		},
		"preempted": func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "PreemptionByScheduler"}}
		},
		"evicted by the kubelet": func(p *corev1.Pod) {
			p.Status.Phase, p.Status.Reason = corev1.PodFailed, "Evicted"
			p.Status.Message = "The node was low on resource: memory."
		},
		"node shutdown": func(p *corev1.Pod) {
			p.Status.Phase, p.Status.Reason = corev1.PodFailed, "Terminated"
		},
	}
	for name, disrupt := range cases {
		t.Run(name, func(t *testing.T) {
			p := stopped()
			disrupt(p)
			c, got := newCrashes(t)
			c.Observe(p)
			c.Changed(stopped(), p)
			if len(*got) != 0 {
				t.Fatalf("reported as a crash: %+v", (*got)[0].rec)
			}

			c.Config.IncludeDisruptions = true
			c.Observe(p)
			if len(*got) != 1 {
				t.Fatalf("submitted %d records when asked for disruptions, want 1", len(*got))
			}
			if msg := (*got)[0].rec.Message; !strings.HasPrefix(msg, "Kubernetes stopped the pod on purpose (") {
				t.Errorf("message = %q, want it to say that this was no crash", msg)
			}
		})
	}

	// These are failures and stay reported.
	for name, mark := range map[string]func(*corev1.Pod){
		"a crash":           func(*corev1.Pod) {},
		"a job out of time": func(p *corev1.Pod) { p.Status.Phase, p.Status.Reason = corev1.PodFailed, "DeadlineExceeded" },
		"a condition that is off": func(p *corev1.Pod) {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionFalse}}
		},
	} {
		p := stopped()
		mark(p)
		c, got := newCrashes(t)
		c.Observe(p)
		if len(*got) != 1 {
			t.Errorf("%s: submitted %d records, want 1", name, len(*got))
		}
	}
}

// The kubelet stops the sidecars of a pod once its main containers are done.
func TestSidecarStoppedWithItsPodIsNotACrash(t *testing.T) {
	always := corev1.ContainerRestartPolicyAlways
	job := func(phase corev1.PodPhase) *corev1.Pod {
		p := pod()
		p.Spec.InitContainers = []corev1.Container{{Name: "proxy", RestartPolicy: &always}, {Name: "migrate"}}
		p.Status.Phase = phase
		p.Status.InitContainerStatuses = []corev1.ContainerStatus{
			{Name: "proxy", State: corev1.ContainerState{Terminated: terminated("c://proxy", 143, time.Second)}},
		}
		return p
	}
	c, got := newCrashes(t)
	c.Observe(job(corev1.PodSucceeded))
	c.Observe(job(corev1.PodFailed))
	if len(*got) != 0 {
		t.Fatalf("a sidecar stopped with its pod was reported: %+v", (*got)[0].rec)
	}
	// A sidecar that dies while the pod runs did crash.
	c.Observe(job(corev1.PodRunning))
	if len(*got) != 1 {
		t.Fatalf("a sidecar that died under a running pod was not reported")
	}
	// So did an ordinary init container, in a pod that failed because of it.
	failed := job(corev1.PodFailed)
	failed.Status.InitContainerStatuses[0].Name = "migrate"
	c.Observe(failed)
	if len(*got) != 2 {
		t.Fatalf("a failed init container was not reported")
	}
	c.Config.IncludeDisruptions = true
	c.Observe(job(corev1.PodSucceeded))
	if len(*got) != 3 {
		t.Fatalf("the stopped sidecar was not reported when asked for")
	}
}
