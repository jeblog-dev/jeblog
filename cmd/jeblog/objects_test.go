package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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
	"k8s.io/client-go/tools/cache"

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

// makes an object of a kind that is read as metadata exist in the cluster.
type fakeCreator interface {
	CreateFake(obj *metav1.PartialObjectMetadata, opts metav1.CreateOptions, subresources ...string) (*metav1.PartialObjectMetadata, error)
}

func create(t *testing.T, client *cluster, kind watch.ObjectKind, obj *metav1.PartialObjectMetadata) {
	t.Helper()
	if _, err := client.objects.Resource(kind.Resource).Namespace(obj.Namespace).(fakeCreator).CreateFake(obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func kindOf(t *testing.T, name string) watch.ObjectKind {
	t.Helper()
	for _, k := range watch.ObjectKinds {
		if k.Kind == name {
			return k
		}
	}
	t.Fatalf("no kind %s is looked up", name)
	return watch.ObjectKind{}
}

// The first event about a new object and the object come on two watches,
// and the event can be first. It is still judged by the labels of its
// object.
func TestEventThatOvertakesItsObject(t *testing.T) {
	ctx := context.Background()
	client := newCluster()
	out := &syncBuffer{}
	logged, stop := replica(t, objectsConfig(t), client, out)
	awaitLog(t, logged, "watching")

	const n = 300
	replicaSets := kindOf(t, "ReplicaSet")
	for i := range n {
		name := fmt.Sprintf("checkout-%d", i)
		create(t, client, replicaSets, labelled("apps/v1", "ReplicaSet", name, "quiet"))
		if _, err := client.CoreV1().Events("shop").Create(ctx, warning("apps/v1", "ReplicaSet", name), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	// One that is not quiet, to see that the others were worked off.
	if _, err := client.CoreV1().Events("shop").Create(ctx, warning("apps/v1", "ReplicaSet", "loud"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	awaitRecords(t, out, 1)
	stop()
	recs := out.records(t)
	if len(recs) != 1 || recs[0].Workload != "ReplicaSet/loud" {
		t.Errorf("%d records were delivered, want only the one about the replica set that is not quiet; of %d events about "+
			"replica sets labelled team=quiet some were judged without their labels", len(recs), n)
	}
}

// The caches hold every kind that is looked up, under the name the API
// knows it by, and without what is of no use in them.
func TestObjectCachesHoldEveryKindSlim(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	managed := []metav1.ManagedFieldsEntry{{Manager: "kubectl", Operation: metav1.ManagedFieldsOperationApply}}
	// Written out once more: the fakes take any name for a resource, the
	// API server only these.
	resources := map[string]string{
		"Deployment": "apps/v1 deployments", "ReplicaSet": "apps/v1 replicasets", "StatefulSet": "apps/v1 statefulsets",
		"DaemonSet": "apps/v1 daemonsets", "Job": "batch/v1 jobs", "CronJob": "batch/v1 cronjobs",
		"HorizontalPodAutoscaler": "autoscaling/v2 horizontalpodautoscalers",
	}
	if len(resources) != len(watch.ObjectKinds) {
		t.Errorf("%d kinds are looked up, %d are known here", len(watch.ObjectKinds), len(resources))
	}
	for _, kind := range watch.ObjectKinds {
		if got := kind.Resource.GroupVersion().String() + " " + kind.Resource.Resource; got != resources[kind.Kind] {
			t.Errorf("%s is read as %q, want %q", kind.Kind, got, resources[kind.Kind])
		}
		client := newCluster()
		meta := metav1.ObjectMeta{Namespace: "shop", Name: "checkout", UID: "uid-1", Labels: map[string]string{"team": "payments"},
			Annotations:   map[string]string{lastApplied: `{"a":"long story"}`, "example.com/team": "payments"},
			ManagedFields: managed}
		if kind.Kind == watch.Autoscaler {
			min := int32(2)
			hpa := &autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: meta, Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
				ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "checkout"},
				MinReplicas:    &min, MaxReplicas: 9}}
			if _, err := client.AutoscalingV2().HorizontalPodAutoscalers("shop").Create(context.Background(), hpa, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		} else {
			create(t, client, kind, &metav1.PartialObjectMetadata{
				TypeMeta:   metav1.TypeMeta{APIVersion: kind.Resource.GroupVersion().String(), Kind: kind.Kind},
				ObjectMeta: meta})
		}

		c, err := newObjectCache(log, client, kind)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go c.informer.RunWithContext(ctx)
		if !cache.WaitForCacheSync(ctx.Done(), c.informer.HasSynced) {
			t.Fatalf("%s: the cache did not fill", kind.Kind)
		}
		item, ok, _ := c.informer.GetStore().GetByKey("shop/checkout")
		cancel()
		if !ok {
			t.Errorf("%s: the object is not in the cache; is %q what the API calls the kind?", kind.Kind, kind.Resource.Resource)
			continue
		}
		obj := item.(metav1.Object)
		if obj.GetLabels()["team"] != "payments" || obj.GetAnnotations()["example.com/team"] != "payments" || obj.GetUID() != "uid-1" {
			t.Errorf("%s: cached as %+v, want its labels, annotations and UID", kind.Kind, obj)
		}
		if obj.GetManagedFields() != nil || obj.GetAnnotations()[lastApplied] != "" {
			t.Errorf("%s: cached with its managed fields or the last applied configuration", kind.Kind)
		}
		if hpa, ok := obj.(*autoscalingv2.HorizontalPodAutoscaler); ok &&
			(hpa.Spec.ScaleTargetRef.Name != "checkout" || hpa.Spec.MinReplicas != nil || hpa.Spec.MaxReplicas != 0) {
			t.Errorf("the autoscaler is cached with the spec %+v, want only what it scales", hpa.Spec)
		}

		// And one that the cache does not have is read from the cluster.
		if got, err := c.fetch(context.Background(), client, "shop", "checkout"); err != nil || got == nil || got.GetLabels()["team"] != "payments" {
			t.Errorf("%s: fetched %v, %v; want the object", kind.Kind, got, err)
		}
		if got, err := c.fetch(context.Background(), client, "shop", "gone"); err == nil || got != nil {
			t.Errorf("%s: fetched %v, %v for an object that is not there", kind.Kind, got, err)
		}
	}
}

// Events are not read before the caches of what they are about have
// filled: an event that is there at the start is judged by the labels of
// its object, however long the object takes to be listed.
func TestStartReadsObjectsBeforeEvents(t *testing.T) {
	client := newCluster(labelled("apps/v1", "Deployment", "search", "quiet"))
	client.objects.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		time.Sleep(700 * time.Millisecond)
		return false, nil, nil
	})
	for _, name := range []string{"search", "checkout"} {
		if _, err := client.CoreV1().Events("shop").Create(context.Background(), warning("apps/v1", "Deployment", name), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	out := &syncBuffer{}
	_, stop := replica(t, objectsConfig(t), client, out)
	awaitRecords(t, out, 1)
	stop()
	recs := out.records(t)
	if len(recs) != 1 || recs[0].Workload != "Deployment/checkout" {
		t.Errorf("delivered %+v, want only the event about the deployment that is not quiet", recs)
	}
}
