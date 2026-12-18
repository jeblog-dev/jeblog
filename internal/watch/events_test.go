package watch

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/route"
)

func newEvents(t *testing.T, types []string, pods ...*corev1.Pod) (*Events, *[]*model.Record) {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, p := range pods {
		if err := indexer.Add(p); err != nil {
			t.Fatal(err)
		}
	}
	var got []*model.Record
	return &Events{
		Cluster: "test",
		Config:  config.Events{Enabled: true, Types: types},
		MaxAge:  10 * time.Minute,
		Pods:    corelisters.NewPodLister(indexer),
		Submit: func(rec *model.Record, _ func(context.Context, *model.Record)) {
			got = append(got, rec)
		},
		Now: func() time.Time { return now },
	}, &got
}

func backOff(count int32, ago time.Duration) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "checkout.17a", UID: "ev-1"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: "shop", Name: "checkout-7d9f8-abcde",
			UID: "uid-1", FieldPath: "spec.containers{app}"},
		Type:           "Warning",
		Reason:         "BackOff",
		Message:        "Back-off restarting failed container",
		Count:          count,
		FirstTimestamp: metav1.NewTime(now.Add(-time.Hour)),
		LastTimestamp:  metav1.NewTime(now.Add(-ago)),
		Source:         corev1.EventSource{Component: "kubelet", Host: "node-9"},
	}
}

func TestObservePodEvent(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"}, pod())
	e.Observe(backOff(4, time.Second))

	if len(*got) != 1 {
		t.Fatalf("submitted %d records, want 1", len(*got))
	}
	rec := (*got)[0]
	if rec.ID != "event/ev-1/4" || rec.Kind != model.KindEvent || rec.Namespace != "shop" || rec.Reason != "BackOff" {
		t.Errorf("unexpected record: %+v", rec)
	}
	if rec.Pod != "checkout-7d9f8-abcde" || rec.Container != "app" || rec.Workload != "Deployment/checkout" ||
		rec.Node != "node-1" || rec.Labels["app"] != "checkout" {
		t.Errorf("the event was not attributed to its pod: %+v", rec)
	}
	if rec.Event.Type != "Warning" || rec.Event.Object != "Pod/checkout-7d9f8-abcde" || rec.Event.Count != 4 || rec.Event.Source != "kubelet" {
		t.Errorf("unexpected event: %+v", rec.Event)
	}
}

func TestObserveEventRepeatsGetNewIDs(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.Observe(backOff(4, time.Minute))
	e.Observe(backOff(4, time.Minute))
	e.Observe(backOff(5, time.Second))
	if len(*got) != 3 || (*got)[0].ID != (*got)[1].ID || (*got)[1].ID == (*got)[2].ID {
		t.Fatalf("an unchanged event keeps its ID, a repeated one gets a new one: %+v", *got)
	}
	// Without the pod in the cache the event still gets through.
	if (*got)[0].Workload != "Pod/checkout-7d9f8-abcde" || (*got)[0].Node != "node-9" {
		t.Errorf("unexpected record: %+v", (*got)[0])
	}
}

func TestObserveEventSkips(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	normal := backOff(1, time.Second)
	normal.Type = "Normal"
	e.Observe(normal)
	e.Observe(backOff(1, time.Hour))
	if len(*got) != 0 {
		t.Fatalf("submitted %d records, want none", len(*got))
	}
}

// versioned returns the event as it stands at a resource version.
func versioned(ev *corev1.Event, resourceVersion string) *corev1.Event {
	ev.ResourceVersion = resourceVersion
	return ev
}

// What a replica that was running has settled is not reported by one that
// starts afterwards. It still counts towards how often the event occurs.
func TestObserveSkipsWhatARunningReplicaSettled(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.Settled = func(resourceVersion string, last time.Time) bool {
		return resourceVersion == "100" && last.Equal(now.Add(-2*time.Minute))
	}

	before := versioned(noMetrics("a", 3, 4*time.Minute, 2*time.Minute), "100")
	e.Observe(before)
	if len(*got) != 0 {
		t.Fatalf("submitted %d records for what was settled, want none", len(*got))
	}
	// Written later, whatever time it bears.
	after := versioned(noMetrics("b", 1, 3*time.Minute, 3*time.Minute), "101")
	e.Observe(after)
	if len(*got) != 1 || (*got)[0].ID != "event/b/1" {
		t.Fatalf("submitted %+v, want the event that nobody has settled", *got)
	}
	if n := (*got)[0].Event.Occurred(now, 5*time.Minute); n != 4 {
		t.Errorf("counted %d occurrences, want the three that were settled and this one", n)
	}

	// Once jeblog runs, an event is news whenever it is read.
	e.Changed(before, versioned(noMetrics("a", 4, 4*time.Minute, 90*time.Second), "100"))
	if len(*got) != 2 {
		t.Errorf("an occurrence read while running was not reported: %+v", *got)
	}
}

// A record that a replica set out to deliver, and that nobody is known to
// have delivered, is made again: whoever has it may be gone. Neither its
// age nor what was said of the event stands in the way.
func TestObserveKeepsWhatIsClaimedAndNotDelivered(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.Settled = func(string, time.Time) bool { return true }
	e.Unfinished = func(id string) bool { return id == "event/claimed/2" || id == "event/old/1" }

	e.Observe(versioned(noMetrics("dropped", 1, time.Minute, time.Minute), "7"))
	e.Observe(versioned(noMetrics("claimed", 2, 2*time.Minute, time.Minute), "8"))
	// Older than maxAge: its replica has been trying for long.
	e.Observe(versioned(noMetrics("old", 1, 40*time.Minute, 40*time.Minute), "3"))
	// The claim is on an earlier occurrence; this one has been dealt with.
	e.Observe(versioned(noMetrics("claimed-before", 3, 2*time.Minute, time.Minute), "9"))
	e.Unfinished = nil
	e.Settled = nil
	e.Observe(versioned(noMetrics("too-old", 1, 40*time.Minute, 40*time.Minute), "2"))

	var ids []string
	for _, rec := range *got {
		ids = append(ids, rec.ID)
	}
	if want := []string{"event/claimed/2", "event/old/1"}; !slices.Equal(ids, want) {
		t.Errorf("submitted %v, want %v", ids, want)
	}
}

// At the moment a record is handed to the pipeline it is counted already,
// and the version of its event is not said to be reached yet: the pipeline
// may settle it at once, as it does a record it has had before, and the
// heartbeat may ask at any time.
func TestRecordIsCountedBeforeItIsHandedOver(t *testing.T) {
	e, _ := newEvents(t, []string{"Warning"})
	type seen struct {
		id        string
		unsettled int
		upTo      string
	}
	var at []seen
	e.Submit = func(rec *model.Record, _ func(context.Context, *model.Record)) {
		at = append(at, seen{rec.ID, e.Unsettled(), e.SettledUpTo()})
		e.Done()
	}
	handler := e.Handler().(cache.ResourceEventHandlerDetailedFuncs)
	e.Listed("100")
	// The first event after the list sees to it that the list is reported.
	first := versioned(noMetrics("a", 1, time.Minute, time.Minute), "110")
	handler.AddFunc(first, false)
	handler.UpdateFunc(first, versioned(noMetrics("a", 2, time.Minute, 0), "120"))

	want := []seen{{"event/a/1", 1, "100"}, {"event/a/2", 1, "110"}}
	if !slices.Equal(at, want) {
		t.Fatalf("when the records were handed over: %+v, want %+v", at, want)
	}
	if e.Unsettled() != 0 || e.SettledUpTo() != "120" {
		t.Errorf("%d unsettled, settled up to %q; want 0 and 120", e.Unsettled(), e.SettledUpTo())
	}
}

// What became of the events that were there is said once, in the log.
func TestStartedSaysWhatBecameOfTheEventsThatWereThere(t *testing.T) {
	var logged strings.Builder
	e, got := newEvents(t, []string{"Warning"})
	e.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	e.Settled = func(resourceVersion string, _ time.Time) bool { return resourceVersion == "7" }
	e.Unfinished = func(id string) bool { return id == "event/claimed/1" }
	handler := e.Handler().(cache.ResourceEventHandlerDetailedFuncs)
	handler.AddFunc(versioned(noMetrics("dropped", 1, time.Minute, time.Minute), "7"), true)
	handler.AddFunc(versioned(noMetrics("claimed", 1, time.Minute, time.Minute), "7"), true)
	handler.AddFunc(versioned(noMetrics("old", 1, time.Hour, time.Hour), "8"), true)
	handler.AddFunc(versioned(noMetrics("new", 1, time.Minute, time.Minute), "9"), true)
	handler.AddFunc(versioned(noMetrics("newer", 1, time.Minute, time.Minute), "10"), true)
	e.Started()
	e.Started()
	if len(*got) != 3 {
		t.Fatalf("submitted %d records, want 3", len(*got))
	}
	for _, want := range []string{"found=5", "judged=2", "settledByAnotherReplica=1", "claimedAndNotDelivered=1", "olderThanMaxAge=1"} {
		if strings.Count(logged.String(), want) != 1 {
			t.Errorf("the log does not say %s once:\n%s", want, logged.String())
		}
	}
}

// The watcher says how far it has come only for what the pipeline has
// settled, and only once the events that were there have been handed over.
func TestEventsSayHowFarTheyHaveCome(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	handler := e.Handler().(cache.ResourceEventHandlerDetailedFuncs)

	e.Listed("100")
	handler.AddFunc(versioned(noMetrics("a", 1, time.Minute, time.Minute), "90"), true)
	handler.AddFunc(versioned(noMetrics("b", 1, time.Minute, time.Minute), "40"), true)
	normal := versioned(noMetrics("n", 1, time.Minute, time.Minute), "95")
	normal.Type = "Normal"
	handler.AddFunc(normal, true)
	if upTo := e.SettledUpTo(); upTo != "" {
		t.Fatalf("settled up to %q before the list was handed over", upTo)
	}
	e.Started()
	if len(*got) != 2 || e.Unsettled() != 2 || e.SettledUpTo() != "" {
		t.Fatalf("%d records, %d unsettled, settled up to %q; want two records that nobody has settled",
			len(*got), e.Unsettled(), e.SettledUpTo())
	}
	e.Done()
	if upTo := e.SettledUpTo(); upTo != "" {
		t.Fatalf("settled up to %q with a record of the list unsettled", upTo)
	}
	e.Done()
	if upTo := e.SettledUpTo(); upTo != "100" {
		t.Fatalf("settled up to %q, want the version of the list", upTo)
	}

	// An event that makes no record moves it on; one that does, when its
	// record is settled.
	other := versioned(noMetrics("n", 2, time.Minute, 0), "110")
	other.Type = "Normal"
	handler.UpdateFunc(normal, other)
	if upTo := e.SettledUpTo(); upTo != "110" {
		t.Fatalf("settled up to %q, want 110", upTo)
	}
	handler.AddFunc(versioned(noMetrics("c", 1, 0, 0), "120"), false)
	if upTo := e.SettledUpTo(); upTo != "110" || e.Unsettled() != 1 {
		t.Fatalf("settled up to %q with %d unsettled, want 110 and one", upTo, e.Unsettled())
	}
	e.Done()
	if upTo := e.SettledUpTo(); upTo != "120" {
		t.Fatalf("settled up to %q, want 120", upTo)
	}
}

// A replica that can no longer tell how far it has come says so, once:
// nothing else shows it, and the replicas that start after it judge again
// what it has dealt with.
func TestEventsSayWhenTheyCanNoLongerTell(t *testing.T) {
	e, _ := newEvents(t, []string{"Warning"})
	var logged strings.Builder
	e.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	e.Listed("1000")
	e.Started()
	if e.SettledUpTo() != "1000" || strings.Contains(logged.String(), "WARN") {
		t.Fatalf("settled up to %q, logged %q", e.SettledUpTo(), logged.String())
	}
	// The store of the events was put back.
	e.Listed("50")
	e.Listed("60")
	e.Done()
	if e.SettledUpTo() != "" {
		t.Errorf("settled up to %q after the versions went back", e.SettledUpTo())
	}
	if n := strings.Count(logged.String(), "no longer says how far it has come"); n != 1 || !strings.Contains(logged.String(), "went back") {
		t.Errorf("said %d times that it can no longer tell, want once and why:\n%s", n, logged.String())
	}
	if e.Unsettled() != 0 {
		t.Errorf("%d records unsettled, want none", e.Unsettled())
	}
}

func TestObserveEventAboutOtherObjects(t *testing.T) {
	e, got := newEvents(t, []string{"Warning", "Normal"})

	node := backOff(1, time.Second)
	node.InvolvedObject = corev1.ObjectReference{Kind: "Node", Name: "node-3"}
	node.Namespace = "default"
	e.Observe(node)

	series := backOff(0, time.Hour)
	series.UID = "ev-2"
	series.InvolvedObject = corev1.ObjectReference{Kind: "Deployment", Namespace: "shop", Name: "checkout"}
	series.LastTimestamp = metav1.Time{}
	series.Series = &corev1.EventSeries{Count: 7, LastObservedTime: metav1.NewMicroTime(now.Add(-time.Second))}
	e.Observe(series)

	if len(*got) != 2 {
		t.Fatalf("submitted %d records, want 2", len(*got))
	}
	if r := (*got)[0]; r.Node != "node-3" || r.Namespace != "default" || r.Event.Object != "Node/node-3" || r.GroupKey() == "" {
		t.Errorf("node event: %+v", r)
	}
	if r := (*got)[1]; r.Workload != "Deployment/checkout" || r.Event.Count != 7 || r.ID != "event/ev-2/7" {
		t.Errorf("series event: %+v", r)
	}
}

func TestFieldSelector(t *testing.T) {
	one, _ := newEvents(t, []string{"Warning"})
	both, _ := newEvents(t, []string{"Warning", "Normal"})
	if one.FieldSelector() != "type=Warning" || both.FieldSelector() != "" {
		t.Errorf("selectors: %q, %q", one.FieldSelector(), both.FieldSelector())
	}
}

// While jeblog runs, an event is reported when it occurs, once, and however
// late it is processed.
func TestChangedEventReportsEachOccurrenceOnce(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"}, pod())

	e.Changed(nil, backOff(1, 3*time.Hour))
	if len(*got) != 1 {
		t.Fatalf("an event that waited three hours for its turn was not reported")
	}
	// The object changes without the event occurring again.
	relabelled := backOff(1, 3*time.Hour)
	relabelled.Labels = map[string]string{"touched": "yes"}
	e.Changed(backOff(1, 3*time.Hour), relabelled)
	if len(*got) != 1 {
		t.Fatalf("an event that did not occur again was reported again")
	}
	e.Changed(backOff(1, 3*time.Hour), backOff(2, time.Second))
	if len(*got) != 2 || (*got)[1].Event.Count != 2 || (*got)[0].ID == (*got)[1].ID {
		t.Fatalf("the second occurrence was not reported as a record of its own: %+v", *got)
	}
}

// The kubelet reports about a static pod under the hash of its manifest, not
// under the UID of the mirror pod.
func TestEventAboutAStaticPodFindsItsMirrorPod(t *testing.T) {
	yes := true
	mirror := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "kube-system", Name: "kube-apiserver-cp-1", UID: "mirror-uid",
			Labels:          map[string]string{"component": "kube-apiserver"},
			Annotations:     map[string]string{"kubernetes.io/config.mirror": "manifest-hash", "kubernetes.io/config.hash": "manifest-hash"},
			OwnerReferences: []metav1.OwnerReference{{Kind: "Node", Name: "cp-1", Controller: &yes}},
		},
		Spec: corev1.PodSpec{NodeName: "cp-1"},
	}
	e, got := newEvents(t, []string{"Warning"}, mirror)
	ev := backOff(1, time.Second)
	ev.InvolvedObject = corev1.ObjectReference{Kind: "Pod", Namespace: "kube-system", Name: mirror.Name, UID: "manifest-hash"}
	e.Observe(ev)

	if len(*got) != 1 {
		t.Fatalf("submitted %d records, want 1", len(*got))
	}
	rec := (*got)[0]
	if rec.Workload != "Pod/kube-apiserver-cp-1" || rec.Node != "cp-1" || rec.Labels["component"] != "kube-apiserver" {
		t.Errorf("workload = %q, node = %q, labels = %v; want those of the mirror pod", rec.Workload, rec.Node, rec.Labels)
	}

	// A pod of the same name that is another pod stays unattributed.
	ev.InvolvedObject.UID = "some-older-pod"
	ev.UID = "ev-2"
	e.Observe(ev)
	if rec := (*got)[1]; rec.Labels != nil {
		t.Errorf("an event about another pod of the same name got the labels of this one: %+v", rec)
	}
}

// Records say since when their pod has been on its node, which is what
// podYoungerThan goes by.
func TestRecordsSayHowLongThePodHasBeenOnItsNode(t *testing.T) {
	created := now.Add(-20 * time.Minute)
	scheduled := now.Add(-time.Minute)

	// A pod that waited for a node: old by its creation, new on the node.
	waited := pod()
	waited.Annotations = map[string]string{"example.com/team": "payments"}
	waited.CreationTimestamp = metav1.NewTime(created)
	waited.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(now)},
		{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(scheduled)},
	}
	e, got := newEvents(t, []string{"Warning"}, waited)
	e.Observe(backOff(1, time.Second))
	if len(*got) != 1 || !(*got)[0].PodSince.Equal(scheduled) {
		t.Errorf("records = %+v, want one dated from the scheduling of the pod", *got)
	}
	// The annotations of the pod come along, for routes to match on, and
	// stay out of what is delivered.
	if (*got)[0].Annotations["example.com/team"] != "payments" {
		t.Errorf("annotations = %v, want those of the pod", (*got)[0].Annotations)
	}
	if out, err := json.Marshal((*got)[0]); err != nil || strings.Contains(string(out), "payments") {
		t.Errorf("delivered record = %s (%v), want it without the annotations", out, err)
	}

	// A pod that has no node yet is dated from its creation.
	pending := pod()
	pending.CreationTimestamp = metav1.NewTime(created)
	pending.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(scheduled)},
	}
	e, got = newEvents(t, []string{"Warning"}, pending)
	e.Observe(backOff(1, time.Second))
	if len(*got) != 1 || !(*got)[0].PodSince.Equal(created) {
		t.Errorf("records = %+v, want one dated from the creation of the pod", *got)
	}

	// Without the pod nothing is known, and nothing is made up.
	e, got = newEvents(t, []string{"Warning"})
	e.Observe(backOff(1, time.Second))
	if len(*got) != 1 || !(*got)[0].PodSince.IsZero() {
		t.Errorf("records = %+v, want one without a date for the pod", *got)
	}

	// Crashes carry it too.
	crashed := pod(corev1.ContainerStatus{
		Name:                 "app",
		RestartCount:         1,
		State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminated("containerd://old", 1, time.Minute)},
	})
	crashed.Status.Conditions = waited.Status.Conditions
	crashed.Annotations = waited.Annotations
	c, crashes := newCrashes(t, crashed)
	c.Observe(crashed)
	if len(*crashes) != 1 || (*crashes)[0].rec.Annotations["example.com/team"] != "payments" {
		t.Errorf("crashes = %+v, want one with the annotations of the pod", *crashes)
	}
	if len(*crashes) != 1 || !(*crashes)[0].rec.PodSince.Equal(scheduled) {
		t.Errorf("crashes = %+v, want one dated from the scheduling of the pod", *crashes)
	}
}

// cluster makes the watcher ask for the pods its cache does not have. It
// returns what was asked for and, for each record, the completion it was
// handed over with, nil for a record that needed none.
func cluster(e *Events, pods ...*corev1.Pod) (asked *[]string, completions *[]func(context.Context, *model.Record)) {
	asked, completions = new([]string), new([]func(context.Context, *model.Record))
	e.Fetch = func(_ context.Context, namespace, name string) (*corev1.Pod, error) {
		*asked = append(*asked, namespace+"/"+name)
		for _, p := range pods {
			if p.Namespace == namespace && p.Name == name {
				return p, nil
			}
		}
		return nil, apierrors.NewNotFound(corev1.Resource("pods"), name)
	}
	submit := e.Submit
	e.Submit = func(rec *model.Record, enrich func(context.Context, *model.Record)) {
		*completions = append(*completions, nil)
		submit(rec, enrich)
	}
	e.SubmitIncomplete = func(rec *model.Record, complete func(context.Context, *model.Record)) {
		*completions = append(*completions, complete)
		submit(rec, nil)
	}
	return asked, completions
}

// unschedulable is what the scheduler says, in the second in which a pod is
// made, when the pod fits on no node. It uses the newer events API: no
// count and no first or last time, only the time of the event.
func unschedulable(p *corev1.Pod) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:          metav1.ObjectMeta{Namespace: p.Namespace, Name: p.Name + ".18a", UID: types.UID("ev-" + p.Name)},
		InvolvedObject:      corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: p.Namespace, Name: p.Name, UID: p.UID},
		Type:                "Warning",
		Reason:              "FailedScheduling",
		Message:             "0/14 nodes are available: 14 Insufficient cpu.",
		EventTime:           metav1.NewMicroTime(p.CreationTimestamp.Add(300 * time.Millisecond)),
		ReportingController: "default-scheduler",
	}
}

// A pod that was made a moment ago is not in the cache yet when the first
// event about it is read. The record is completed from the cluster before
// it is matched, so that an event of a pod's first minutes is known as one.
func TestEventAboutAPodTheCacheDoesNotHaveYet(t *testing.T) {
	waiting := config.Match{Kinds: []string{"event"}, Reasons: []string{"FailedScheduling"},
		PodYoungerThan: config.Duration(5 * time.Minute)}
	fresh := pod()
	fresh.Name, fresh.UID = "runner-abc", "uid-runner"
	fresh.CreationTimestamp = metav1.NewTime(now.Add(-time.Second))
	fresh.Spec.NodeName = ""

	e, got := newEvents(t, []string{"Warning"})
	asked, completions := cluster(e, fresh)
	e.Changed(nil, unschedulable(fresh))

	if len(*got) != 1 || (*completions)[0] == nil {
		t.Fatalf("submitted %d records, want one with something to complete", len(*got))
	}
	rec := (*got)[0]
	if !rec.PodSince.IsZero() || rec.Labels != nil || rec.Workload != "Pod/runner-abc" || rec.Pod != "runner-abc" {
		t.Errorf("before it is completed: %+v", rec)
	}
	if len(*asked) != 0 {
		t.Errorf("asked for %v while reading the event; that waits until the record is worked on", *asked)
	}
	if route.Matches(waiting, rec, time.UTC) {
		t.Error("a record without its pod is taken for one of a young pod")
	}

	(*completions)[0](context.Background(), rec)
	if len(*asked) != 1 || (*asked)[0] != "shop/runner-abc" {
		t.Errorf("asked for %v, want the pod once", *asked)
	}
	if !rec.PodSince.Equal(fresh.CreationTimestamp.Time) || rec.Labels["app"] != "checkout" ||
		rec.Workload != "Deployment/checkout" || rec.Node != "" {
		t.Errorf("after it is completed: %+v", rec)
	}
	if !route.Matches(waiting, rec, time.UTC) {
		t.Error("the event of a pod that was made a second ago is not dropped by podYoungerThan")
	}

	// The same pod, still without a node after ten minutes, is reported.
	late := unschedulable(fresh)
	late.UID, late.EventTime = "ev-late", metav1.NewMicroTime(fresh.CreationTimestamp.Add(10*time.Minute))
	e.Changed(nil, late)
	rec = (*got)[1]
	(*completions)[1](context.Background(), rec)
	if rec.PodSince.IsZero() || route.Matches(waiting, rec, time.UTC) {
		t.Errorf("the event of a pod that has waited ten minutes is dropped: %+v", rec)
	}
}

func TestEventAboutAPodThatIsNotThere(t *testing.T) {
	gone := pod()
	gone.Name, gone.UID = "gone", "uid-gone"
	replaced := pod()
	replaced.Name, replaced.UID = "web-0", "uid-new"

	cases := []struct {
		name  string
		about *corev1.Pod
		asks  int
	}{
		{"deleted", gone, 1},
		{"another pod has its name", func() *corev1.Pod { p := replaced.DeepCopy(); p.UID = "uid-old"; return p }(), 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, got := newEvents(t, []string{"Warning"})
			asked, completions := cluster(e, replaced)
			e.Changed(nil, unschedulable(tc.about))
			rec := (*got)[0]
			if (*completions)[0] == nil {
				t.Fatal("nothing to complete")
			}
			(*completions)[0](context.Background(), rec)
			if len(*asked) != tc.asks {
				t.Errorf("asked %d times, want %d", len(*asked), tc.asks)
			}
			// As before: reported, with nothing of a pod.
			if !rec.PodSince.IsZero() || rec.Labels != nil || rec.Workload != "Pod/"+tc.about.Name {
				t.Errorf("unexpected record: %+v", rec)
			}
		})
	}

	// A cluster that does not answer in time leaves the record as it is.
	e, got := newEvents(t, []string{"Warning"})
	_, completions := cluster(e)
	e.Fetch = func(ctx context.Context, _, _ string) (*corev1.Pod, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	e.Changed(nil, unschedulable(gone))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	(*completions)[0](ctx, (*got)[0])
	if !(*got)[0].PodSince.IsZero() {
		t.Errorf("unexpected record: %+v", (*got)[0])
	}
}

// The cluster is asked only when there is something to ask.
func TestPodsAreFetchedOnlyWhenTheCacheLacksThem(t *testing.T) {
	known := pod()
	e, got := newEvents(t, []string{"Warning"}, known)
	asked, completions := cluster(e, known)

	// A pod the cache has.
	e.Changed(nil, backOff(1, time.Second))
	// Not a pod at all.
	e.Changed(nil, noMetrics("a", 1, 0, 0))
	for i, c := range *completions {
		if c != nil {
			t.Errorf("record %d has something to complete: %+v", i, (*got)[i])
		}
	}

	// A pod that got into the cache while its record waited for its turn.
	late := pod()
	late.Name, late.UID = "late", "uid-late"
	late.CreationTimestamp = metav1.NewTime(now.Add(-time.Second))
	e.Changed(nil, unschedulable(late))
	if (*completions)[2] == nil {
		t.Fatal("nothing to complete for a pod that is not in the cache")
	}
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(late); err != nil {
		t.Fatal(err)
	}
	e.Pods = corelisters.NewPodLister(indexer)
	(*completions)[2](context.Background(), (*got)[2])
	if len(*asked) != 0 {
		t.Errorf("asked for %v, though the cache had every pod in the end", *asked)
	}
	if (*got)[2].Workload != "Deployment/checkout" || (*got)[2].PodSince.IsZero() {
		t.Errorf("unexpected record: %+v", (*got)[2])
	}

	// Without a way to ask, or to hand the question on, nothing changes.
	e, got = newEvents(t, []string{"Warning"})
	e.Changed(nil, unschedulable(late))
	if len(*got) != 1 || (*got)[0].Workload != "Pod/late" {
		t.Errorf("unexpected records: %+v", *got)
	}
}
