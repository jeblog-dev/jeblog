package watch

import (
	"maps"
	"testing"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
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

// scaler returns an autoscaler, as it is read from the cluster, of the
// object named by apiVersion, kind and name.
func scaler(apiVersion, kind, name string, labels map[string]string) *autoscalingv2.HorizontalPodAutoscaler {
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "keda-hpa-checkout", UID: "uid-hpa", Labels: labels,
			Annotations: map[string]string{"example.com/made-by": "keda"}},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: apiVersion, Kind: kind, Name: name}},
	}
}

// An autoscaler that a tool made is labelled as the tool sees fit. It
// speaks for what it scales, so the labels of that come with its own.
func TestAutoscalerHasTheLabelsOfWhatItScales(t *testing.T) {
	keda := map[string]string{"app.kubernetes.io/managed-by": "keda-operator", "scaledobject.keda.sh/name": "checkout"}
	team := map[string]string{"team": "payments", "app.kubernetes.io/managed-by": "Helm"}
	both := map[string]string{"team": "payments", "app.kubernetes.io/managed-by": "keda-operator", "scaledobject.keda.sh/name": "checkout"}

	deployment := object("apps/v1", "Deployment", "checkout", "uid-d", team)
	statefulSet := object("apps/v1", "StatefulSet", "checkout", "uid-s", team)
	elsewhere := object("apps/v1", "Deployment", "checkout", "uid-e", team)
	elsewhere.Namespace = "blog"
	unlabelled := object("apps/v1", "Deployment", "plain", "uid-p", nil)
	unlabelled.Annotations = nil

	cases := []struct {
		name            string
		hpa             *autoscalingv2.HorizontalPodAutoscaler
		others          []*metav1.PartialObjectMetadata
		want            map[string]string
		wantAnnotations map[string]string
	}{
		{"a deployment", scaler("apps/v1", "Deployment", "checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment}, both,
			map[string]string{"example.com/team": "payments", "example.com/made-by": "keda"}},
		{"a stateful set", scaler("apps/v1", "StatefulSet", "checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment, statefulSet}, both,
			map[string]string{"example.com/team": "payments", "example.com/made-by": "keda"}},
		{"a target named without a version", scaler("", "Deployment", "checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment}, both,
			map[string]string{"example.com/team": "payments", "example.com/made-by": "keda"}},
		{"an autoscaler without labels", scaler("apps/v1", "Deployment", "checkout", nil),
			[]*metav1.PartialObjectMetadata{deployment}, team,
			map[string]string{"example.com/team": "payments", "example.com/made-by": "keda"}},
		{"a target without labels", scaler("apps/v1", "Deployment", "plain", keda),
			[]*metav1.PartialObjectMetadata{unlabelled}, keda,
			map[string]string{"example.com/made-by": "keda"}},
		{"a target that is gone", scaler("apps/v1", "Deployment", "checkout", keda),
			nil, keda, map[string]string{"example.com/made-by": "keda"}},
		{"a target in another namespace only", scaler("apps/v1", "Deployment", "checkout", keda),
			[]*metav1.PartialObjectMetadata{elsewhere}, keda, map[string]string{"example.com/made-by": "keda"}},
		{"a target of a kind that is not looked up", scaler("argoproj.io/v1alpha1", "Rollout", "checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment}, keda, map[string]string{"example.com/made-by": "keda"}},
		{"a target of the same kind in another group", scaler("example.com/v1", "Deployment", "checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment}, keda, map[string]string{"example.com/made-by": "keda"}},
		{"an autoscaler of an autoscaler", scaler("autoscaling/v2", "HorizontalPodAutoscaler", "keda-hpa-checkout", keda),
			[]*metav1.PartialObjectMetadata{deployment}, keda, map[string]string{"example.com/made-by": "keda"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, got := newEvents(t, []string{"Warning"})
			e.Objects = known(t, tc.others...)
			if err := e.Objects[Autoscaler].Add(tc.hpa); err != nil {
				t.Fatal(err)
			}
			before := maps.Clone(tc.hpa.Labels)
			e.Changed(nil, about("autoscaling/v2", Autoscaler, "keda-hpa-checkout", "uid-hpa"))

			rec := (*got)[0]
			if !maps.Equal(rec.Labels, tc.want) {
				t.Errorf("labels = %v, want %v", rec.Labels, tc.want)
			}
			if !maps.Equal(rec.Annotations, tc.wantAnnotations) {
				t.Errorf("annotations = %v, want %v", rec.Annotations, tc.wantAnnotations)
			}
			if rec.Workload != "HorizontalPodAutoscaler/keda-hpa-checkout" {
				t.Errorf("workload = %q", rec.Workload)
			}
			// What is in the caches is read by others and stays as it is.
			if !maps.Equal(tc.hpa.Labels, before) || len(team) != 2 || team["app.kubernetes.io/managed-by"] != "Helm" {
				t.Errorf("the labels in the caches were written to: %v, %v", tc.hpa.Labels, team)
			}
		})
	}

	// The team of the deployment sends the events of its autoscaler the same way.
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t, deployment)
	if err := e.Objects[Autoscaler].Add(scaler("apps/v1", "Deployment", "checkout", keda)); err != nil {
		t.Fatal(err)
	}
	e.Changed(nil, about("autoscaling/v2", Autoscaler, "keda-hpa-checkout", "uid-hpa"))
	if !route.Matches(config.Match{Labels: map[string]string{"team": "payments"}}, (*got)[0], time.UTC) {
		t.Error("the event of the autoscaler does not match by the team of its deployment")
	}
}
