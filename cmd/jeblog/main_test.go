package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/metadata"
	metadatafake "k8s.io/client-go/metadata/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/jeblog-dev/jeblog/internal/claim"
	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

// cluster is a fake API server: the objects themselves, and beside them the
// metadata of those that are only read for it.
type cluster struct {
	*fake.Clientset
	objects *metadatafake.FakeMetadataClient
}

func newCluster(objects ...runtime.Object) *cluster {
	scheme := runtime.NewScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		panic(err)
	}
	client := fake.NewSimpleClientset()
	// The fake API server counts the versions of the events, for its lists
	// and watches, and does not write them into the events. This does, with
	// the same count.
	var mu sync.Mutex
	version := int64(1)
	stamp := func(action k8stesting.Action) (bool, runtime.Object, error) {
		if write, ok := action.(interface{ GetObject() runtime.Object }); ok {
			if m, err := meta.Accessor(write.GetObject()); err == nil {
				mu.Lock()
				version++
				m.SetResourceVersion(strconv.FormatInt(version, 10))
				mu.Unlock()
			}
		}
		return false, nil, nil
	}
	client.PrependReactor("create", "events", stamp)
	client.PrependReactor("update", "events", stamp)
	return &cluster{client, metadatafake.NewSimpleMetadataClient(scheme, objects...)}
}

func (c *cluster) Metadata() metadata.Interface { return c.objects }

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) records(t *testing.T) []model.Record {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []model.Record
	for _, line := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec model.Record
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("stdout carries something that is not a record: %q", line)
		}
		out = append(out, rec)
	}
	return out
}

// Two replicas against one API server: everything that happens in the
// cluster comes out exactly once.
func TestTwoReplicasDeliverEachRecordOnce(t *testing.T) {
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
ignore:
  - namespaces: [kube-system]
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

	// The fake hands one and the same object to every watcher, where a real
	// API server gives each replica its own copy. The simple tracker adds no
	// managed fields, so the replicas have nothing to strip from the shared
	// objects and do not write to them.
	client := newCluster()
	ctx, cancel := context.WithCancel(context.Background())
	out := &syncBuffer{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// A crash that happened before jeblog started, within maxAge: caught up on.
	before := crashedPod("shop", "before-start", "c://before", 1)
	if _, err := client.CoreV1().Pods("shop").Create(ctx, before, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for _, id := range []string{"replica-a", "replica-b"} {
		wg.Go(func() {
			if err := serve(ctx, log, cfg, client, "jeblog", "jeblog", id, out); err != nil {
				t.Errorf("%s: %v", id, err)
			}
		})
	}
	stop := func() { cancel(); wg.Wait() }
	defer stop()

	// Things that happen while it runs.
	const crashes = 20
	for i := range crashes {
		p := crashedPod("shop", "checkout-"+string(rune('a'+i)), "c://run-"+string(rune('a'+i)), 137)
		if _, err := client.CoreV1().Pods("shop").Create(ctx, p, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	ignored := crashedPod("kube-system", "ignored", "c://ignored", 1)
	if _, err := client.CoreV1().Pods("kube-system").Create(ctx, ignored, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	event := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: "shop", Name: "ev", UID: "ev-uid"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: "shop", Name: "before-start"},
		Type:           "Warning", Reason: "BackOff", Message: "Back-off restarting failed container",
		Count: 1, LastTimestamp: metav1.Now(),
	}
	if _, err := client.CoreV1().Events("shop").Create(ctx, event, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	want := crashes + 2
	deadline := time.Now().Add(10 * time.Second)
	for len(out.records(t)) < want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // anything delivered twice would show up now
	stop()

	recs := out.records(t)
	seen := map[string]int{}
	for _, r := range recs {
		seen[r.ID]++
		if r.Namespace == "kube-system" {
			t.Errorf("an ignored record was delivered: %s", r.ID)
		}
		if r.Cluster != "test" {
			t.Errorf("record without the cluster name: %+v", r)
		}
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("record %s was delivered %d times", id, n)
		}
	}
	if len(seen) != want {
		t.Fatalf("delivered %d distinct records, want %d: %v", len(seen), want, seen)
	}
	for _, r := range recs {
		switch r.Kind {
		case model.KindCrash:
			if r.Crash == nil || r.Crash.Logs != "fake logs" {
				t.Errorf("crash without its logs: %+v", r.Crash)
			}
			if r.Workload != "StatefulSet/checkout" {
				t.Errorf("workload = %q", r.Workload)
			}
		case model.KindEvent:
			if r.Reason != "BackOff" || r.Workload != "StatefulSet/checkout" {
				t.Errorf("event was not attributed to the workload of its pod: %+v", r)
			}
		}
	}

	// Every delivered record left a completed claim behind.
	leases, err := client.CoordinationV1().Leases("jeblog").List(context.Background(), metav1.ListOptions{
		LabelSelector: claim.Selector("jeblog")})
	if err != nil {
		t.Fatal(err)
	}
	if len(leases.Items) != want {
		t.Errorf("found %d leases, want %d", len(leases.Items), want)
	}
	holders := map[string]int{}
	for _, l := range leases.Items {
		holders[*l.Spec.HolderIdentity]++
		if l.Annotations["jeblog.dev/state"] != "done" {
			t.Errorf("lease %s was not completed", l.Name)
		}
	}
	t.Logf("records per replica: %v", holders)
}

func crashedPod(namespace, name, containerID string, exitCode int32) *corev1.Pod {
	yes := true
	finished := metav1.NewTime(time.Now().Add(-5 * time.Second))
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace, Name: name, UID: types.UID("uid-" + namespace + "-" + name),
			OwnerReferences: []metav1.OwnerReference{{Kind: "StatefulSet", Name: "checkout", Controller: &yes}},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:         "app",
			RestartCount: 1,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				ContainerID: containerID, ExitCode: exitCode, Reason: "Error", FinishedAt: finished,
			}},
		}}},
	}
}
