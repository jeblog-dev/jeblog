package presence

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const ttl = 30 * time.Second

var leaseName = LeaseName("jeblog")

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func setup(t *testing.T) (*fake.Clientset, *clock, func(identity string) *Heartbeat) {
	t.Helper()
	client := fake.NewClientset()
	clk := &clock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	return client, clk, func(identity string) *Heartbeat {
		h := New(client.CoordinationV1().Leases("jeblog"), "jeblog", identity, ttl)
		h.now = clk.Now
		return h
	}
}

// guardUpdates makes the fake refuse an update that does not carry the
// resource version of the stored object, as a real API server does.
func guardUpdates(client *fake.Clientset) {
	var mu sync.Mutex
	version := 0
	gvr := schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}
	client.PrependReactor("create", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		lease := action.(k8stesting.CreateAction).GetObject().(*coordinationv1.Lease).DeepCopy()
		version++
		lease.ResourceVersion = strconv.Itoa(version)
		if err := client.Tracker().Create(gvr, lease, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, lease, nil
	})
	client.PrependReactor("update", "leases", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		lease := action.(k8stesting.UpdateAction).GetObject().(*coordinationv1.Lease).DeepCopy()
		stored, err := client.Tracker().Get(gvr, action.GetNamespace(), lease.Name)
		if err != nil {
			return true, nil, err
		}
		if stored.(*coordinationv1.Lease).ResourceVersion != lease.ResourceVersion {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), lease.Name, errors.New("changed"))
		}
		version++
		lease.ResourceVersion = strconv.Itoa(version)
		if err := client.Tracker().Update(gvr, lease, action.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, lease, nil
	})
}

// look runs one step of joining.
func look(t *testing.T, h *Heartbeat, seen *observation) (Start, bool) {
	t.Helper()
	start, decided, err := h.look(context.Background(), seen)
	if err != nil {
		t.Fatal(err)
	}
	return start, decided
}

func beat(t *testing.T, h *Heartbeat) {
	t.Helper()
	if err := h.Beat(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFirstStartEverIsAStartOfTheService(t *testing.T) {
	_, _, replica := setup(t)
	var seen observation
	start, decided := look(t, replica("a"), &seen)
	if !decided || !start.Service || !start.LastSeen.IsZero() {
		t.Fatalf("got %+v (decided %v), want a service start with no earlier run", start, decided)
	}
}

func TestReplicaJoiningARunningServiceIsNotAStartOfTheService(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	var seenA, seenB observation
	look(t, a, &seenA)
	cameUp := clk.Now()

	clk.Advance(5 * time.Minute)
	beat(t, a)

	// A heartbeat that looks fresh is not enough: its writer may just have died.
	clk.Advance(3 * time.Second)
	if _, decided := look(t, b, &seenB); decided {
		t.Fatal("decided on a heartbeat nobody was seen renewing")
	}
	clk.Advance(7 * time.Second)
	beat(t, a)
	start, decided := look(t, b, &seenB)
	if !decided || start.Service {
		t.Fatalf("got %+v (decided %v), want a replica joining", start, decided)
	}
	if start.Peer != "a" || !start.Since.Equal(cameUp) {
		t.Errorf("joined %q running since %v, want a since %v", start.Peer, start.Since, cameUp)
	}
}

func TestRestartRightAfterEveryReplicaDiedIsAStartOfTheService(t *testing.T) {
	_, clk, replica := setup(t)
	var seenA, seenB observation
	look(t, replica("a"), &seenA)
	lastSeen := clk.Now()

	// a dies; its heartbeat still looks fresh when b starts.
	clk.Advance(2 * time.Second)
	b := replica("b")
	if _, decided := look(t, b, &seenB); decided {
		t.Fatal("decided while the heartbeat of the dead replica was still fresh")
	}
	clk.Advance(20 * time.Second)
	if _, decided := look(t, b, &seenB); decided {
		t.Fatal("decided before the heartbeat expired")
	}
	clk.Advance(10 * time.Second)
	start, decided := look(t, b, &seenB)
	if !decided || !start.Service || !start.LastSeen.Equal(lastSeen) {
		t.Fatalf("got %+v (decided %v), want a service start, last seen %v", start, decided, lastSeen)
	}
}

func TestStartAfterALongOutageIsReportedAtOnce(t *testing.T) {
	_, clk, replica := setup(t)
	var seenA, seenB observation
	look(t, replica("a"), &seenA)
	lastSeen := clk.Now()

	clk.Advance(3 * time.Hour)
	start, decided := look(t, replica("b"), &seenB)
	if !decided || !start.Service || !start.LastSeen.Equal(lastSeen) {
		t.Fatalf("got %+v (decided %v), want a service start, last seen %v", start, decided, lastSeen)
	}
}

func TestOfReplicasStartingTogetherOneStartsTheService(t *testing.T) {
	client, clk, replica := setup(t)
	guardUpdates(client)
	var seenOld observation
	look(t, replica("old"), &seenOld)
	clk.Advance(time.Hour)

	// Both read the expired heartbeat before either writes it: the slower one
	// is refused by the API server.
	stale, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a, b := replica("a"), replica("b")
	var seenA, seenB observation
	if start, decided := look(t, a, &seenA); !decided || !start.Service {
		t.Fatalf("a: got %+v (decided %v), want a service start", start, decided)
	}
	if _, err := client.CoordinationV1().Leases("jeblog").Update(context.Background(), b.stamp(stale, true), metav1.UpdateOptions{}); !apierrors.IsConflict(err) {
		t.Fatalf("update of a stale heartbeat = %v, want a conflict", err)
	}

	// b carries on: it sees a fresh heartbeat and waits for a sign of life.
	if _, decided := look(t, b, &seenB); decided {
		t.Fatal("b decided without seeing anybody renew the heartbeat")
	}
	clk.Advance(10 * time.Second)
	beat(t, a)
	start, decided := look(t, b, &seenB)
	if !decided || start.Service || start.Peer != "a" {
		t.Fatalf("b: got %+v (decided %v), want a replica joining a", start, decided)
	}
}

func TestConcurrentStartsAgreeOnOneStarter(t *testing.T) {
	for round := range 20 {
		client, _, replica := setup(t)
		guardUpdates(client)
		if round%2 == 1 {
			// Odd rounds start from an expired heartbeat instead of none.
			old := replica("old")
			old.now = func() time.Time { return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC) }
			beat(t, old)
		}

		const replicas = 6
		started := make([]bool, replicas)
		var wg sync.WaitGroup
		for i := range replicas {
			wg.Go(func() {
				h := replica("r" + strconv.Itoa(i))
				var seen observation
				start, decided, err := h.look(context.Background(), &seen)
				if err != nil {
					t.Error(err)
				}
				started[i] = decided && start.Service
			})
		}
		wg.Wait()
		n := 0
		for _, s := range started {
			if s {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("round %d: %d replicas believe they started the service, want 1", round, n)
		}
	}
}

func TestBeatKeepsWhenTheServiceCameUp(t *testing.T) {
	client, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	var seen observation
	look(t, a, &seen)
	cameUp := clk.Now()

	clk.Advance(10 * time.Second)
	beat(t, b)
	lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := *lease.Spec.HolderIdentity; got != "b" {
		t.Errorf("holder = %q, want b", got)
	}
	if !lease.Spec.AcquireTime.Time.Equal(cameUp) || !lease.Spec.RenewTime.Time.Equal(clk.Now()) {
		t.Errorf("acquired %v, renewed %v; want %v and %v", lease.Spec.AcquireTime, lease.Spec.RenewTime, cameUp, clk.Now())
	}
	if lease.Labels["app.kubernetes.io/managed-by"] != "" {
		t.Error("the heartbeat carries the label the janitor removes leases by")
	}
}

func TestBeatRestoresADeletedHeartbeat(t *testing.T) {
	client, _, replica := setup(t)
	a := replica("a")
	beat(t, a)
	if err := client.CoordinationV1().Leases("jeblog").Delete(context.Background(), leaseName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	beat(t, a)
	if _, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{}); err != nil {
		t.Fatalf("the heartbeat was not restored: %v", err)
	}
}

func TestJoinGivesUpWhenTheAPIKeepsFailing(t *testing.T) {
	client, _, _ := setup(t)
	client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "leases"}, leaseName, errors.New("no"))
	})
	h := New(client.CoordinationV1().Leases("jeblog"), "jeblog", "a", time.Second)
	if _, err := h.Join(context.Background()); !apierrors.IsForbidden(err) {
		t.Fatalf("Join = %v, want the API error", err)
	}
}

func TestJoinAndRunAgainstEachOther(t *testing.T) {
	client, _, _ := setup(t)
	guardUpdates(client)
	leases := client.CoordinationV1().Leases("jeblog")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := New(leases, "jeblog", "a", time.Second)
	start, err := a.Join(ctx)
	if err != nil || !start.Service {
		t.Fatalf("a: %+v, %v; want a service start", start, err)
	}
	go a.Run(ctx, func(err error) { t.Error(err) })

	b := New(leases, "jeblog", "b", time.Second)
	start, err = b.Join(ctx)
	if err != nil || start.Service || start.Peer != "a" {
		t.Fatalf("b: %+v, %v; want a replica joining a", start, err)
	}
}

// Two installations in one namespace each have a heartbeat of their own.
func TestInstallationsHaveSeparateHeartbeats(t *testing.T) {
	client, clk, _ := setup(t)
	leases := client.CoordinationV1().Leases("jeblog")
	one, two := New(leases, "team-a", "x", ttl), New(leases, "team-b", "y", ttl)
	one.now, two.now = clk.Now, clk.Now

	var seenOne, seenTwo observation
	if start, decided := look(t, one, &seenOne); !decided || !start.Service {
		t.Fatalf("team-a: %+v (decided %v), want a service start", start, decided)
	}
	if start, decided := look(t, two, &seenTwo); !decided || !start.Service {
		t.Fatalf("team-b: %+v (decided %v), want a service start of its own", start, decided)
	}
}
