package watch

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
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
