package watch

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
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

// fetching makes e complete its records as the pipeline would, with these
// objects in the cluster and not in the caches. It returns what was asked
// for and the completions, one per record, nil for a record that had none.
func fetching(e *Events, objects ...metav1.Object) (*[]string, *[]func(context.Context, *model.Record)) {
	var asked []string
	var completions []func(context.Context, *model.Record)
	submit := e.Submit
	e.Submit = func(rec *model.Record, enrich func(context.Context, *model.Record)) {
		completions = append(completions, nil)
		submit(rec, enrich)
	}
	e.SubmitIncomplete = func(rec *model.Record, complete func(context.Context, *model.Record)) {
		completions = append(completions, complete)
		submit(rec, nil)
	}
	e.FetchObject = func(_ context.Context, kind, namespace, name string) (metav1.Object, error) {
		asked = append(asked, kind+"/"+namespace+"/"+name)
		for _, o := range objects {
			if o.GetNamespace() == namespace && o.GetName() == name {
				return o, nil
			}
		}
		return nil, errors.New("not found")
	}
	return &asked, &completions
}

// The first event about a new Job or ReplicaSet gets here before the object
// does. Its record is completed before it is matched, like that of a pod.
func TestEventAboutAnObjectTheCachesDoNotHaveYet(t *testing.T) {
	quiet := config.Match{Labels: map[string]string{"team": "quiet"}}
	job := object("batch/v1", "Job", "report-1", "uid-job", map[string]string{"team": "quiet"})

	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t)
	asked, completions := fetching(e, job)
	e.Changed(nil, about("batch/v1", "Job", "report-1", "uid-job"))

	if len(*got) != 1 || (*completions)[0] == nil {
		t.Fatalf("submitted %d records, want one with something to complete", len(*got))
	}
	rec := (*got)[0]
	if len(*asked) != 0 || rec.Labels != nil || rec.Workload != "Job/report-1" {
		t.Errorf("before it is completed: asked for %v, record %+v", *asked, rec)
	}
	(*completions)[0](context.Background(), rec)
	if len(*asked) != 1 || (*asked)[0] != "Job/shop/report-1" {
		t.Errorf("asked for %v, want the job once", *asked)
	}
	if !route.Matches(quiet, rec, time.UTC) || rec.Annotations["example.com/team"] != "payments" {
		t.Errorf("after it is completed: %+v, want the labels and annotations of the job", rec)
	}

	// The cache has caught up by the time the record is worked on: nothing
	// is asked for.
	e.Changed(nil, about("batch/v1", "Job", "report-2", "uid-2"))
	if err := e.Objects["Job"].Add(object("batch/v1", "Job", "report-2", "uid-2", map[string]string{"team": "quiet"})); err != nil {
		t.Fatal(err)
	}
	(*completions)[1](context.Background(), (*got)[1])
	if len(*asked) != 1 || !route.Matches(quiet, (*got)[1], time.UTC) {
		t.Errorf("asked for %v, record %+v; want the labels from the cache", *asked, (*got)[1])
	}

	// An object that is in the cache when its event is read needs nothing.
	e.Changed(nil, about("batch/v1", "Job", "report-2", "uid-2"))
	if (*completions)[2] != nil || !route.Matches(quiet, (*got)[2], time.UTC) {
		t.Errorf("an event about a cached object: completion %v, record %+v", (*completions)[2] != nil, (*got)[2])
	}
}

func TestEventAboutAnObjectThatIsNotThere(t *testing.T) {
	for name, tc := range map[string]struct {
		cluster metav1.Object
		ev      *corev1.Event
		asks    int
	}{
		"gone":                {nil, about("batch/v1", "Job", "report-1", "uid-job"), 1},
		"another of the name": {object("batch/v1", "Job", "report-1", "uid-other", map[string]string{"team": "quiet"}), about("batch/v1", "Job", "report-1", "uid-job"), 1},
	} {
		e, got := newEvents(t, []string{"Warning"})
		e.Objects = known(t)
		var objects []metav1.Object
		if tc.cluster != nil {
			objects = append(objects, tc.cluster)
		}
		asked, completions := fetching(e, objects...)
		e.Changed(nil, tc.ev)
		if (*completions)[0] == nil {
			t.Fatalf("%s: nothing to complete", name)
		}
		(*completions)[0](context.Background(), (*got)[0])
		if rec := (*got)[0]; len(*asked) != tc.asks || rec.Labels != nil || rec.Annotations != nil {
			t.Errorf("%s: asked for %v, record %+v; want it without labels", name, *asked, rec)
		}
	}

	// Kinds that are not looked up are not asked for either.
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t)
	asked, completions := fetching(e)
	e.Changed(nil, about("argoproj.io/v1alpha1", "Rollout", "checkout", "uid-r"))
	e.Changed(nil, about("example.com/v1", "Job", "checkout", "uid-j"))
	e.Objects = Objects{}
	e.Changed(nil, about("batch/v1", "Job", "report-1", "uid-job"))
	if len(*got) != 3 || (*completions)[0] != nil || (*completions)[1] != nil || (*completions)[2] != nil || len(*asked) != 0 {
		t.Errorf("events about kinds that are not looked up: %d records, asked for %v", len(*got), *asked)
	}
}

// A new workload and its autoscaler: the autoscaler is in the cache, what
// it scales is not yet.
func TestAutoscalerWhoseTargetTheCachesDoNotHaveYet(t *testing.T) {
	deployment := object("apps/v1", "Deployment", "checkout", "uid-d", map[string]string{"team": "payments", "tier": "web"})
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t)
	if err := e.Objects[Autoscaler].Add(scaler("apps/v1", "Deployment", "checkout", map[string]string{"tier": "scaling"})); err != nil {
		t.Fatal(err)
	}
	asked, completions := fetching(e, deployment)
	e.Changed(nil, about("autoscaling/v2", Autoscaler, "keda-hpa-checkout", "uid-hpa"))
	if (*completions)[0] == nil {
		t.Fatal("nothing to complete, though what the autoscaler scales is not in the caches")
	}
	rec := (*got)[0]
	(*completions)[0](context.Background(), rec)
	if len(*asked) != 1 || (*asked)[0] != "Deployment/shop/checkout" {
		t.Errorf("asked for %v, want the deployment once", *asked)
	}
	if rec.Labels["team"] != "payments" || rec.Labels["tier"] != "scaling" {
		t.Errorf("labels %v, want those of the deployment under those of the autoscaler", rec.Labels)
	}
}

// An event that leaves out the namespace of what it is about is about
// something in its own namespace, and is looked up there.
func TestEventThatDoesNotSayTheNamespaceOfItsObject(t *testing.T) {
	d := object("apps/v1", "Deployment", "checkout", "uid-1", map[string]string{"team": "payments"})
	d.Namespace = "default"
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t, d)
	ev := about("apps/v1", "Deployment", "checkout", "uid-1")
	ev.Namespace, ev.InvolvedObject.Namespace = "default", ""
	e.Changed(nil, ev)
	if rec := (*got)[0]; rec.Namespace != "default" || rec.Labels["team"] != "payments" {
		t.Errorf("record %+v, want it in default with the labels of the deployment", rec)
	}
}

// A pod or an object that cannot be read, for want of the permission for
// one, is said once for its kind, and one that is gone is not said at all.
func TestWhatCannotBeReadIsSaidOnce(t *testing.T) {
	var logged strings.Builder
	e, got := newEvents(t, []string{"Warning"})
	e.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	e.Objects = known(t)
	_, completions := fetching(e)
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "batch", Resource: "jobs"}, "report", errors.New("no"))
	gone := apierrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, "report")
	failure := error(gone)
	e.FetchObject = func(context.Context, string, string, string) (metav1.Object, error) { return nil, failure }

	for i, name := range []string{"report-1", "report-2", "report-3"} {
		if i > 0 {
			failure = forbidden
		}
		e.Changed(nil, about("batch/v1", "Job", name, "uid-"+name))
		(*completions)[i](context.Background(), (*got)[i])
		if i == 0 && logged.Len() != 0 {
			t.Fatalf("a job that is gone was taken for one that cannot be read:\n%s", logged.String())
		}
	}
	if n := strings.Count(logged.String(), "could not read what an event is about"); n != 1 ||
		!strings.Contains(logged.String(), "kind=Job") || !strings.Contains(logged.String(), "forbidden") {
		t.Errorf("said %d times that jobs cannot be read, want once, with the reason:\n%s", n, logged.String())
	}

	// The same for a pod, which is asked for another way.
	logged.Reset()
	e.Fetch = func(context.Context, string, string) (*corev1.Pod, error) {
		return nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "checkout", errors.New("no"))
	}
	for i, name := range []string{"checkout-1", "checkout-2"} {
		e.Changed(nil, about("v1", "Pod", name, "uid-"+name))
		(*completions)[3+i](context.Background(), (*got)[3+i])
	}
	if n := strings.Count(logged.String(), "could not read what an event is about"); n != 1 || !strings.Contains(logged.String(), "kind=Pod") {
		t.Errorf("said %d times that pods cannot be read, want once:\n%s", n, logged.String())
	}
}

// An autoscaler whose target is not there, as with FailedGetScale, is read
// from the cache when its event comes. By the time the record is completed
// the autoscaler may be gone as well; the record keeps what it had.
func TestCompletionKeepsWhatTheRecordHad(t *testing.T) {
	e, got := newEvents(t, []string{"Warning"})
	e.Objects = known(t)
	hpa := scaler("apps/v1", "Deployment", "checkout", map[string]string{"team": "payments"})
	if err := e.Objects[Autoscaler].Add(hpa); err != nil {
		t.Fatal(err)
	}
	_, completions := fetching(e)
	e.Changed(nil, about("autoscaling/v2", Autoscaler, "keda-hpa-checkout", "uid-hpa"))
	rec := (*got)[0]
	if rec.Labels["team"] != "payments" || (*completions)[0] == nil {
		t.Fatalf("labels %v, completed later: %v; want the labels of the autoscaler and the record completed later",
			rec.Labels, (*completions)[0] != nil)
	}
	if err := e.Objects[Autoscaler].Delete(hpa); err != nil {
		t.Fatal(err)
	}
	(*completions)[0](context.Background(), rec)
	if rec.Labels["team"] != "payments" || rec.Annotations["example.com/made-by"] != "keda" {
		t.Errorf("the record lost what it had of its autoscaler: %v, %v", rec.Labels, rec.Annotations)
	}
}
