package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
	"github.com/jeblog-dev/jeblog/internal/watch"
)

func objectsConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ignore:
  - labels: {team: quiet}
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

func labelled(apiVersion, kind, name, team string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta: metav1.TypeMeta{APIVersion: apiVersion, Kind: kind},
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: name, UID: types.UID("uid-" + name),
			Labels: map[string]string{"team": team}},
	}
}

// autoscaler returns an autoscaler of a deployment, labelled the way KEDA
// labels the ones it makes, and with a team when one is given.
func autoscaler(name, deployment, team string) *autoscalingv2.HorizontalPodAutoscaler {
	labels := map[string]string{"app.kubernetes.io/managed-by": "keda-operator"}
	if team != "" {
		labels["team"] = team
	}
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: name, UID: types.UID("uid-" + name), Labels: labels},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: deployment},
			MaxReplicas:    10,
		},
	}
}

func warning(apiVersion, kind, name string) *corev1.Event {
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "about-" + name, UID: types.UID("ev-" + name)},
		InvolvedObject: corev1.ObjectReference{APIVersion: apiVersion, Kind: kind, Namespace: "shop", Name: name,
			UID: types.UID("uid-" + name)},
		Type: "Warning", Reason: "Failed", Message: "it failed",
		Count: 1, LastTimestamp: metav1.Now(),
	}
}

// replica runs one replica until the test ends or stop is called, and
// returns what it logged.
func replica(t *testing.T, cfg *config.Config, client *cluster, out *syncBuffer) (logged *syncBuffer, stop func()) {
	t.Helper()
	return replicaNamed(t, cfg, client, out, "replica-a")
}

func replicaNamed(t *testing.T, cfg *config.Config, client *cluster, out *syncBuffer, identity string) (logged *syncBuffer, stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	logged = &syncBuffer{}
	log := slog.New(slog.NewTextHandler(logged, nil))
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := serve(ctx, log, cfg, client, "jeblog", "jeblog", identity, out); err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	stop = sync.OnceFunc(func() { cancel(); wg.Wait() })
	t.Cleanup(stop)
	return logged, stop
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func awaitRecords(t *testing.T, out *syncBuffer, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(out.records(t)) < want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // anything that should not come would show up now
}

// An event about a workload or an autoscaler is matched by the labels of
// that object, and delivered with them. An autoscaler has those of what it
// scales as well.
func TestEventsGoByTheLabelsOfWhatTheyAreAbout(t *testing.T) {
	client := newCluster(
		labelled("apps/v1", "Deployment", "checkout", "payments"),
		labelled("apps/v1", "Deployment", "search", "quiet"),
	)
	for _, hpa := range []*autoscalingv2.HorizontalPodAutoscaler{
		autoscaler("keda-hpa-checkout", "checkout", ""),
		autoscaler("keda-hpa-search", "search", ""),
		autoscaler("own", "checkout", "quiet"),
	} {
		if _, err := client.AutoscalingV2().HorizontalPodAutoscalers("shop").Create(context.Background(), hpa, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	out := &syncBuffer{}
	_, stop := replica(t, objectsConfig(t), client, out)

	for _, ev := range []*corev1.Event{
		warning("apps/v1", "Deployment", "checkout"),
		warning("autoscaling/v2", "HorizontalPodAutoscaler", "keda-hpa-checkout"),
		// Ignored by the team of the deployment it scales.
		warning("autoscaling/v2", "HorizontalPodAutoscaler", "keda-hpa-search"),
		// Ignored by its own team, whatever that of its deployment.
		warning("autoscaling/v2", "HorizontalPodAutoscaler", "own"),
		// Cleaned up before its event was read.
		warning("batch/v1", "Job", "backup-28381"),
	} {
		if _, err := client.CoreV1().Events("shop").Create(context.Background(), ev, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	awaitRecords(t, out, 3)
	stop()

	by := map[string]model.Record{}
	for _, r := range out.records(t) {
		by[r.Workload] = r
	}
	if len(by) != 3 {
		t.Fatalf("delivered records about %d objects, want 3: %+v", len(by), by)
	}
	if r, ok := by["HorizontalPodAutoscaler/keda-hpa-checkout"]; !ok || r.Labels["team"] != "payments" ||
		r.Labels["app.kubernetes.io/managed-by"] != "keda-operator" {
		t.Errorf("the event about the autoscaler: %+v, want it with its labels and those of its deployment", r)
	}
	if r, ok := by["Deployment/checkout"]; !ok || r.Labels["team"] != "payments" {
		t.Errorf("the event about the deployment: %+v, want it with the labels of the deployment", r)
	}
	if r, ok := by["Job/backup-28381"]; !ok || r.Labels != nil {
		t.Errorf("the event about the job that is gone: %+v, want it without labels", r)
	}
}

// Without the permission to read those objects jeblog starts as fast as
// ever, says so once, and reports events without labels.
func TestStartDoesNotWaitForWhatItMayNotRead(t *testing.T) {
	client := newCluster(labelled("apps/v1", "Deployment", "checkout", "quiet"))
	refuse := func(action clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(action.GetResource().GroupResource(), "", errors.New("not allowed"))
	}
	client.objects.PrependReactor("list", "*", refuse)
	client.PrependReactor("list", "horizontalpodautoscalers", refuse)
	out := &syncBuffer{}
	started := time.Now()
	logged, stop := replica(t, objectsConfig(t), client, out)

	if _, err := client.CoreV1().Events("shop").Create(context.Background(),
		warning("apps/v1", "Deployment", "checkout"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	awaitRecords(t, out, 1)
	if took := time.Since(started); took > objectsTimeout/2 {
		t.Errorf("the first record took %s", took)
	}
	// Long enough for the lists to have been tried again.
	time.Sleep(1500 * time.Millisecond)
	stop()

	recs := out.records(t)
	if len(recs) != 1 || recs[0].Workload != "Deployment/checkout" || recs[0].Labels != nil {
		t.Fatalf("delivered %+v, want the event about the deployment without labels", recs)
	}
	log := logged.String()
	for _, kind := range watch.ObjectKinds {
		if n := strings.Count(log, "resource="+kind.Resource.GroupResource().String()+" "); n != 1 {
			t.Errorf("%d warnings about %s, want 1", n, kind.Resource.Resource)
		}
	}
	if !strings.Contains(log, "level=WARN") || !strings.Contains(log, "carry no labels") {
		t.Errorf("the log does not say what is missing:\n%s", log)
	}
}

// An API server that does not answer holds the start up only so long.
func TestStartWaitsForObjectsOnlySoLong(t *testing.T) {
	client := newCluster()
	logged := &bytes.Buffer{}
	log := slog.New(slog.NewTextHandler(logged, nil))
	var caches []*objectCache
	for _, kind := range watch.ObjectKinds[:2] {
		c, err := newObjectCache(log, client, kind)
		if err != nil {
			t.Fatal(err)
		}
		caches = append(caches, c)
	}
	// Never run, so never filled.
	started := time.Now()
	awaitObjects(context.Background(), log, caches, 100*time.Millisecond)
	if took := time.Since(started); took < 100*time.Millisecond || took > 5*time.Second {
		t.Errorf("waited %s, want about 100ms", took)
	}
	if !strings.Contains(logged.String(), "Deployment") || !strings.Contains(logged.String(), "ReplicaSet") {
		t.Errorf("the log does not name what was not waited for:\n%s", logged.String())
	}

	// A cancelled start does not wait at all.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started = time.Now()
	awaitObjects(ctx, log, caches, time.Minute)
	if took := time.Since(started); took > 5*time.Second {
		t.Errorf("waited %s after being cancelled", took)
	}
}

// Only what a record can use is kept of an object.
func TestSlim(t *testing.T) {
	obj := &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name:   "checkout",
		Labels: map[string]string{"team": "payments"},
		Annotations: map[string]string{
			"example.com/team": "payments",
			lastApplied:        `{"apiVersion":"apps/v1","kind":"Deployment"}`,
		},
		ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
	}}
	got, err := slim(obj)
	if err != nil || got != any(obj) {
		t.Fatalf("slim = %v, %v", got, err)
	}
	if obj.ManagedFields != nil || len(obj.Annotations) != 1 || obj.Annotations["example.com/team"] != "payments" ||
		obj.Labels["team"] != "payments" {
		t.Errorf("unexpected object: %+v", obj.ObjectMeta)
	}
	bare := &metav1.PartialObjectMetadata{}
	if _, err := slim(bare); err != nil || bare.Annotations != nil {
		t.Errorf("an object without annotations: %+v, %v", bare, err)
	}

	// Of an autoscaler, what it scales is kept too, and nothing else.
	hpa := autoscaler("keda-hpa-checkout", "checkout", "payments")
	hpa.Annotations = map[string]string{lastApplied: "{}"}
	min := int32(2)
	hpa.Spec.MinReplicas = &min
	hpa.Spec.Metrics = []autoscalingv2.MetricSpec{{Type: autoscalingv2.ResourceMetricSourceType}}
	hpa.Status = autoscalingv2.HorizontalPodAutoscalerStatus{CurrentReplicas: 3, DesiredReplicas: 4,
		Conditions: []autoscalingv2.HorizontalPodAutoscalerCondition{{Type: autoscalingv2.ScalingActive}}}
	if _, err := slim(hpa); err != nil {
		t.Fatal(err)
	}
	want := autoscalingv2.HorizontalPodAutoscalerSpec{
		ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "checkout"}}
	if !reflect.DeepEqual(hpa.Spec, want) || !reflect.DeepEqual(hpa.Status, autoscalingv2.HorizontalPodAutoscalerStatus{}) {
		t.Errorf("spec = %+v, status = %+v, want only what is scaled", hpa.Spec, hpa.Status)
	}
	if hpa.Labels["team"] != "payments" || len(hpa.Annotations) != 0 || hpa.Name != "keda-hpa-checkout" {
		t.Errorf("unexpected metadata: %+v", hpa.ObjectMeta)
	}
}

// The scheduler says that a pod fits nowhere in the second in which the
// pod is made, and the event is read before the pod is in the cache. The
// pod is asked for, and the event is seen for what it is: one of a pod's
// first minutes, which the configuration drops.
func TestEventOfAPodThatIsNotInTheCacheYet(t *testing.T) {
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

	// A pod that the cluster has and the watch has not brought yet: it is
	// there for whoever asks for it by name, and in no list.
	created := time.Now().Add(-time.Second)
	fresh := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "shop", Name: "runner-abc", UID: "uid-runner-abc",
		CreationTimestamp: metav1.NewTime(created), Labels: map[string]string{"team": "ci"},
	}}
	client := newCluster()
	var asked sync.Map
	client.PrependReactor("get", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		name := action.(clienttesting.GetAction).GetName()
		asked.Store(name, true)
		if name == fresh.Name {
			return true, fresh, nil
		}
		return false, nil, nil
	})
	out := &syncBuffer{}
	_, stop := replica(t, cfg, client, out)

	unschedulable := func(pod string, at time.Time) *corev1.Event {
		return &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: pod + ".18a", UID: types.UID("ev-" + pod)},
			InvolvedObject: corev1.ObjectReference{APIVersion: "v1", Kind: "Pod", Namespace: "shop", Name: pod,
				UID: types.UID("uid-" + pod)},
			Type: "Warning", Reason: "FailedScheduling", Message: "0/14 nodes are available: 14 Insufficient cpu.",
			EventTime: metav1.NewMicroTime(at), ReportingController: "default-scheduler",
		}
	}
	for _, ev := range []*corev1.Event{
		unschedulable("runner-abc", created.Add(200*time.Millisecond)),
		// Deleted before its event was read: reported, as nothing says how old it was.
		unschedulable("gone", created),
	} {
		if _, err := client.CoreV1().Events("shop").Create(context.Background(), ev, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	awaitRecords(t, out, 1)
	stop()

	recs := out.records(t)
	if len(recs) != 1 || recs[0].Pod != "gone" || !recs[0].PodSince.IsZero() || recs[0].Labels != nil {
		t.Fatalf("delivered %+v, want only the event about the pod that is gone", recs)
	}
	for _, name := range []string{"runner-abc", "gone"} {
		if _, ok := asked.Load(name); !ok {
			t.Errorf("the cluster was not asked for the pod %s", name)
		}
	}
}
