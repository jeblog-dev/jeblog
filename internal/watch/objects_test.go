package watch

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/route"
)

// known returns caches of all the kinds with these objects in them.
func known(t *testing.T, objects ...*metav1.PartialObjectMetadata) Objects {
	t.Helper()
	out := Objects{}
	for _, k := range ObjectKinds {
		out[k.Kind] = cache.NewStore(cache.MetaNamespaceKeyFunc)
	}
	for _, o := range objects {
		if err := out[o.Kind].Add(o); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func object(apiVersion, kind, name, uid string, labels map[string]string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: apiVersion, Kind: kind},
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: name, UID: types.UID(uid), Labels: labels,
			Annotations: map[string]string{"example.com/team": "payments"}},
	}
}

// about returns a warning about an object of the namespace shop.
func about(apiVersion, kind, name, uid string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: "shop", Name: name + ".17a", UID: types.UID("ev-" + kind + "-" + name)},
		InvolvedObject: corev1.ObjectReference{APIVersion: apiVersion, Kind: kind, Namespace: "shop", Name: name, UID: types.UID(uid)},
		Type:           "Warning",
		Reason:         "Failed",
		Message:        "it failed",
		Count:          1,
		FirstTimestamp: metav1.NewTime(now.Add(-time.Second)),
		LastTimestamp:  metav1.NewTime(now.Add(-time.Second)),
	}
}

// An event about a workload goes where the labels of the workload send it,
// as an event about a pod goes by the labels of the pod.
func TestEventsAboutWorkloadsCarryTheirLabels(t *testing.T) {
	team := map[string]string{"team": "payments"}
	byLabel := config.Match{Labels: team}
	byAnnotation := config.Match{Annotations: map[string]string{"example.com/team": "payments"}}

	cases := []struct {
		apiVersion, kind string
	}{
		{"apps/v1", "Deployment"},
		{"apps/v1", "ReplicaSet"},
		{"apps/v1", "StatefulSet"},
		{"apps/v1", "DaemonSet"},
		{"batch/v1", "Job"},
		{"batch/v1", "CronJob"},
		{"autoscaling/v2", "HorizontalPodAutoscaler"},
		// The version an event names is the one its sender uses.
		{"autoscaling/v1", "HorizontalPodAutoscaler"},
		// And some senders name none.
		{"", "Deployment"},
	}
	if len(cases) < len(ObjectKinds) {
		t.Fatalf("%d kinds are looked up, %d are tested", len(ObjectKinds), len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.kind+" "+tc.apiVersion, func(t *testing.T) {
			e, got := newEvents(t, []string{"Warning"})
			e.Objects = known(t, object(tc.apiVersion, tc.kind, "checkout", "uid-1", team))
			e.Changed(nil, about(tc.apiVersion, tc.kind, "checkout", "uid-1"))

			rec := (*got)[0]
			if rec.Labels["team"] != "payments" || rec.Annotations["example.com/team"] != "payments" {
				t.Errorf("labels = %v, annotations = %v, want those of the object", rec.Labels, rec.Annotations)
			}
			if rec.Workload != tc.kind+"/checkout" || rec.Pod != "" {
				t.Errorf("workload = %q, pod = %q", rec.Workload, rec.Pod)
			}
			if !route.Matches(byLabel, rec, time.UTC) || !route.Matches(byAnnotation, rec, time.UTC) {
				t.Error("the record does not match by the labels and annotations of the object")
			}
		})
	}
}

// What an event is about may be gone when the event is read, or never have
// been looked up. The event is reported all the same.
func TestEventsAboutObjectsThatAreNotFoundCarryNoLabels(t *testing.T) {
	team := map[string]string{"team": "payments"}
	objects := known(t,
		object("batch/v1", "Job", "replaced", "uid-new", team),
		object("batch/v1", "Job", "report", "uid-1", team))
	cases := []struct {
		name    string
		objects Objects
		ev      *corev1.Event
	}{
		{"a job that was cleaned up", objects, about("batch/v1", "Job", "backup-28381", "uid-1")},
		{"a job whose name another one has taken", objects, about("batch/v1", "Job", "replaced", "uid-old")},
		{"a kind of the same name in another group", objects, about("batch.example.com/v1alpha1", "Job", "report", "uid-1")},
		{"a kind that is not looked up", objects, about("example.com/v1", "Widget", "report", "uid-1")},
		{"a kind that could not be read", Objects{}, about("batch/v1", "Job", "report", "uid-1")},
		{"nothing to look in", nil, about("batch/v1", "Job", "report", "uid-1")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, got := newEvents(t, []string{"Warning"})
			e.Objects = tc.objects
			e.Changed(nil, tc.ev)

			if len(*got) != 1 {
				t.Fatalf("submitted %d records, want 1", len(*got))
			}
			rec := (*got)[0]
			if rec.Labels != nil || rec.Annotations != nil {
				t.Errorf("labels = %v, annotations = %v, want none", rec.Labels, rec.Annotations)
			}
			if rec.Workload != tc.ev.InvolvedObject.Kind+"/"+tc.ev.InvolvedObject.Name || rec.Reason != "Failed" {
				t.Errorf("unexpected record: %+v", rec)
			}
			if route.Matches(config.Match{Labels: team}, rec, time.UTC) {
				t.Error("a record without labels matches by a label")
			}
		})
	}

	// A sender that names no UID is taken at its word.
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = objects
	e.Changed(nil, about("batch/v1", "Job", "report", ""))
	if (*got)[0].Labels["team"] != "payments" {
		t.Errorf("labels = %v, want those of the job", (*got)[0].Labels)
	}
}

// The labels of a pod stay those of the pod.
func TestEventsAboutPodsKeepTheLabelsOfThePod(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"}, pod())
	e.Objects = known(t, object("apps/v1", "Deployment", "checkout", "uid-d", map[string]string{"team": "payments"}))
	e.Observe(backOff(1, time.Second))
	if rec := (*got)[0]; rec.Labels["app"] != "checkout" || rec.Labels["team"] != "" {
		t.Errorf("labels = %v, want those of the pod", rec.Labels)
	}
}
