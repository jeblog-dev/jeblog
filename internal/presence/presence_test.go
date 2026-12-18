package presence

import (
	"context"
	"errors"
	"slices"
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

func running(h *Heartbeat, version, cfg string) *Heartbeat {
	return h.Running(Release{Version: version, Config: cfg})
}

func recorded(t *testing.T, client *fake.Clientset) Release {
	t.Helper()
	lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return releaseOf(lease)
}

// The first replica of another release that joins has begun a rolling
// update; the ones that follow it have not.
func TestFirstReplicaOfAnotherReleaseBeginsAnUpdate(t *testing.T) {
	client, clk, replica := setup(t)
	guardUpdates(client)
	old := running(replica("old"), "1.0.0", "aaa")
	var seen observation
	if start, decided := look(t, old, &seen); !decided || !start.Service || start.Updated {
		t.Fatalf("old: %+v (decided %v), want a start of the service", start, decided)
	}
	if got := recorded(t, client); got != (Release{Version: "1.0.0", Config: "aaa"}) {
		t.Fatalf("recorded %+v, want what the first replica runs", got)
	}

	first, second := running(replica("new-1"), "1.1.0", "aaa"), running(replica("new-2"), "1.1.0", "aaa")
	var seenFirst, seenSecond observation
	look(t, first, &seenFirst)
	look(t, second, &seenSecond)
	clk.Advance(10 * time.Second)
	beat(t, old)

	start, decided := look(t, first, &seenFirst)
	if !decided || start.Service || !start.Updated || start.Before != (Release{Version: "1.0.0", Config: "aaa"}) || start.Peer != "old" {
		t.Fatalf("first: %+v (decided %v), want the update from 1.0.0 noticed", start, decided)
	}
	start, decided = look(t, second, &seenSecond)
	if !decided || start.Service || start.Updated {
		t.Fatalf("second: %+v (decided %v), want a replica that joined and nothing more", start, decided)
	}

	// The old replica renews the heartbeat until it is replaced, and leaves
	// alone what the new one wrote down.
	clk.Advance(10 * time.Second)
	beat(t, old)
	if got := recorded(t, client); got != (Release{Version: "1.1.0", Config: "aaa"}) {
		t.Errorf("recorded %+v after a renewal by the old replica, want the new release kept", got)
	}
	// And noting the update did not pass for a renewal.
	lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if holderOf(lease) != "old" {
		t.Errorf("holder = %q, want the replica that renews", holderOf(lease))
	}

	// The same version with another configuration is an update as well.
	reconfigured := running(replica("new-3"), "1.1.0", "bbb")
	var seenThird observation
	look(t, reconfigured, &seenThird)
	clk.Advance(10 * time.Second)
	beat(t, old)
	start, decided = look(t, reconfigured, &seenThird)
	if !decided || !start.Updated || start.Before != (Release{Version: "1.1.0", Config: "aaa"}) {
		t.Fatalf("reconfigured: %+v (decided %v), want the change of configuration noticed", start, decided)
	}
}

// A heartbeat written by a version that recorded nothing: the first replica
// that does is told so, with nothing to compare with.
func TestUpdateFromAReleaseThatRecordedNothing(t *testing.T) {
	client, clk, replica := setup(t)
	guardUpdates(client)
	old := replica("old")
	var seen observation
	look(t, old, &seen)

	fresh := running(replica("new"), "1.1.0", "aaa")
	var seenFresh observation
	look(t, fresh, &seenFresh)
	clk.Advance(10 * time.Second)
	beat(t, old)
	start, decided := look(t, fresh, &seenFresh)
	if !decided || !start.Updated || start.Before != (Release{}) {
		t.Fatalf("got %+v (decided %v), want an update from an unknown release", start, decided)
	}

	// A replica that does not say what it runs never begins an update.
	silent := replica("silent")
	var seenSilent observation
	look(t, silent, &seenSilent)
	clk.Advance(10 * time.Second)
	beat(t, old)
	if start, decided := look(t, silent, &seenSilent); !decided || start.Updated {
		t.Fatalf("silent: %+v (decided %v), want no update", start, decided)
	}
	if got := recorded(t, client); got != (Release{Version: "1.1.0", Config: "aaa"}) {
		t.Errorf("recorded %+v, want it untouched", got)
	}
}

// After an outage the start says what was running before it.
func TestStartOfTheServiceSaysWhatRanBefore(t *testing.T) {
	client, clk, replica := setup(t)
	guardUpdates(client)
	var seen observation
	look(t, running(replica("old"), "1.0.0", "aaa"), &seen)
	clk.Advance(time.Hour)

	var seenNext observation
	start, decided := look(t, running(replica("next"), "1.1.0", "aaa"), &seenNext)
	if !decided || !start.Service || start.Updated || start.Before != (Release{Version: "1.0.0", Config: "aaa"}) {
		t.Fatalf("got %+v (decided %v), want a start of the service after 1.0.0", start, decided)
	}
	if got := recorded(t, client); got != (Release{Version: "1.1.0", Config: "aaa"}) {
		t.Errorf("recorded %+v, want what runs now", got)
	}
}

// However many replicas of the new release join at the same moment, one of
// them begins the update.
func TestConcurrentJoinsAgreeOnWhoBeginsTheUpdate(t *testing.T) {
	for round := range 20 {
		client, clk, replica := setup(t)
		guardUpdates(client)
		old := running(replica("old"), "1.0.0", "aaa")
		var seen observation
		look(t, old, &seen)

		const replicas = 6
		joiners := make([]*Heartbeat, replicas)
		observed := make([]observation, replicas)
		for i := range replicas {
			joiners[i] = running(replica("r"+strconv.Itoa(i)), "1.1.0", "aaa")
			look(t, joiners[i], &observed[i])
		}
		clk.Advance(10 * time.Second)
		beat(t, old)

		updated := make([]bool, replicas)
		var wg sync.WaitGroup
		for i := range replicas {
			wg.Go(func() {
				// A replica whose update lost against another looks again.
				for range 50 {
					start, decided, err := joiners[i].look(context.Background(), &observed[i])
					if err != nil {
						t.Error(err)
						return
					}
					if decided {
						updated[i] = start.Updated
						return
					}
				}
				t.Errorf("round %d: replica %d never joined", round, i)
			})
		}
		wg.Wait()
		n := 0
		for _, u := range updated {
			if u {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("round %d: %d replicas believe they began the update, want 1", round, n)
		}
	}
}

// settling makes the heartbeat of a replica carry what upTo holds.
func settling(h *Heartbeat, upTo *string, types ...string) *Heartbeat {
	return h.Settling(types, func() string { return *upTo }, 15*time.Minute)
}

func marks(t *testing.T, h *Heartbeat) []Mark {
	t.Helper()
	got, err := h.Marks(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Each replica says how far it has come with the events, and a replica
// that is about to start can read that without leaving a trace of itself.
func TestMarks(t *testing.T) {
	client, clk, replica := setup(t)
	ctx := context.Background()
	none := ""
	asking := settling(replica("new"), &none, "Warning")

	if got := marks(t, asking); len(got) != 0 {
		t.Fatalf("without a heartbeat: %+v, want nothing", got)
	}
	if leases, _ := client.CoordinationV1().Leases("jeblog").List(ctx, metav1.ListOptions{}); len(leases.Items) != 0 {
		t.Fatalf("asking left %d leases behind", len(leases.Items))
	}

	upToA, upToB := "", "90"
	a, b := settling(replica("a"), &upToA, "Warning"), settling(replica("b"), &upToB, "Warning")
	beat(t, a)
	if got := marks(t, asking); len(got) != 0 {
		t.Fatalf("a replica that cannot say wrote %+v", got)
	}
	upToA = "100"
	beat(t, a)
	saidA := clk.Now()
	clk.Advance(10 * time.Second)
	beat(t, b)
	saidB := clk.Now()
	got := marks(t, asking)
	if len(got) != 2 || got[0].UpTo != "100" || !got[0].At.Equal(saidA) || got[1].UpTo != "90" || !got[1].At.Equal(saidB) {
		t.Fatalf("marks = %+v, want that of each replica, the latest last", got)
	}

	// A replica keeps what the others said, and says its own again.
	upToA = "120"
	clk.Advance(10 * time.Second)
	beat(t, a)
	if got := marks(t, asking); len(got) != 2 || got[0].UpTo != "90" || got[1].UpTo != "120" || !got[1].At.Equal(clk.Now()) {
		t.Fatalf("marks = %+v, want 90 and then 120", got)
	}
	// One that cannot say any more takes back what it said.
	upToB = ""
	beat(t, b)
	if got := marks(t, asking); len(got) != 1 || got[0].UpTo != "120" {
		t.Fatalf("marks = %+v, want that of a only", got)
	}

	// The mark of a replica that is gone stays for a while, as it is still
	// true, and goes when it has nothing left to tell.
	upToB = "130"
	beat(t, b)
	clk.Advance(14 * time.Minute)
	beat(t, b)
	if got := marks(t, asking); len(got) != 2 {
		t.Fatalf("marks = %+v, want that of the replica that is gone kept", got)
	}
	clk.Advance(2 * time.Minute)
	beat(t, b)
	if got := marks(t, asking); len(got) != 1 || got[0].UpTo != "130" {
		t.Fatalf("marks = %+v, want that of the replica that is gone forgotten", got)
	}

	// A replica that does not collect events leaves it all alone.
	clk.Advance(time.Hour)
	beat(t, replica("c"))
	if got := marks(t, asking); len(got) != 1 {
		t.Fatalf("marks = %+v after the heartbeat of a replica without events", got)
	}

	client.PrependReactor("get", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is away")
	})
	if got, err := asking.Marks(ctx); err == nil || got != nil {
		t.Errorf("Marks = %+v, %v, want the error", got, err)
	}
}

// A mark says nothing of the types of events that its replica did not
// collect.
func TestMarksOfTheTypesCollected(t *testing.T) {
	_, _, replica := setup(t)
	warnings, both := "100", "200"
	beat(t, settling(replica("warnings"), &warnings, "Warning"))
	beat(t, settling(replica("both"), &both, "Warning", "Normal"))
	none := ""

	for _, c := range []struct {
		types []string
		want  []string
	}{
		{[]string{"Warning"}, []string{"100", "200"}},
		{[]string{"Normal", "Warning"}, []string{"200"}},
		{[]string{"Normal"}, []string{"200"}},
		{nil, nil},
	} {
		var got []string
		for _, m := range marks(t, settling(replica("new"), &none, c.types...)) {
			got = append(got, m.UpTo)
		}
		slices.Sort(got)
		if !slices.Equal(got, c.want) {
			t.Errorf("a replica that collects %v goes by %v, want %v", c.types, got, c.want)
		}
	}
}

// What cannot be read says nothing, and does not stop the heartbeat.
func TestMarksThatCannotBeRead(t *testing.T) {
	client, _, replica := setup(t)
	ctx := context.Background()
	upTo := "100"
	a := settling(replica("a"), &upTo, "Warning")
	beat(t, a)
	lease, err := client.CoordinationV1().Leases("jeblog").Get(ctx, leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	lease.Annotations[annotationSettled] = "{not json"
	if _, err := client.CoordinationV1().Leases("jeblog").Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := marks(t, a); len(got) != 0 {
		t.Fatalf("marks = %+v, want nothing", got)
	}
	beat(t, a)
	if got := marks(t, a); len(got) != 1 || got[0].UpTo != "100" {
		t.Fatalf("marks = %+v, want that of the replica written again", got)
	}
}

// Taking over a heartbeat that ran out keeps what the replicas that are
// gone said: it is what a start after an outage goes by.
func TestStartOfTheServiceKeepsTheMarks(t *testing.T) {
	_, clk, replica := setup(t)
	upTo, none := "100", ""
	beat(t, settling(replica("a"), &upTo, "Warning"))
	clk.Advance(5 * time.Minute)

	b := settling(replica("b"), &none, "Warning")
	var seen observation
	if start, decided := look(t, b, &seen); !decided || !start.Service {
		t.Fatalf("start = %+v, decided %v; want a start of the service", start, decided)
	}
	if got := marks(t, b); len(got) != 1 || got[0].UpTo != "100" {
		t.Fatalf("marks = %+v, want that of the replica that ran before", got)
	}
}

// The word of a running replica is said again with every heartbeat, also
// when it has not come any further: by its time a replica that starts
// tells whether anybody is running.
func TestMarkIsSaidAgainWithEveryHeartbeat(t *testing.T) {
	_, clk, replica := setup(t)
	upTo := "100"
	a := settling(replica("a"), &upTo, "Warning")
	beat(t, a)
	clk.Advance(10 * time.Second)
	beat(t, a)
	if got := marks(t, a); len(got) != 1 || got[0].UpTo != "100" || !got[0].At.Equal(clk.Now()) {
		t.Fatalf("marks = %+v, want the same word said at %v", got, clk.Now())
	}
}

// Whatever stands in the annotation, the heartbeat goes on.
func TestHeartbeatSurvivesWhatIsWrittenForTheMarks(t *testing.T) {
	for _, value := range []string{"null", " null ", "{}", "[]", `{"x":null}`, "garbage", ""} {
		client, _, replica := setup(t)
		ctx := context.Background()
		upTo := "100"
		a := settling(replica("a"), &upTo, "Warning")
		beat(t, a)
		lease, err := client.CoordinationV1().Leases("jeblog").Get(ctx, leaseName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		lease.Annotations[annotationSettled] = value
		if _, err := client.CoordinationV1().Leases("jeblog").Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		beat(t, a)
		if got := marks(t, a); len(got) != 1 || got[0].UpTo != "100" {
			t.Errorf("after %q stood there: marks = %+v, want that of the replica", value, got)
		}
	}
}

// A replica that stops says once more how far it has come, if the others
// know of it at all.
func TestLastWord(t *testing.T) {
	client, clk, replica := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	upTo := "100"
	a := settling(replica("a"), &upTo, "Warning")

	// It never ran: it says nothing.
	if err := a.Last(ctx); err != nil {
		t.Fatal(err)
	}
	if got := marks(t, a); len(got) != 0 {
		t.Fatalf("a replica that never ran said %+v", got)
	}

	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx, nil) }()
	for deadline := time.Now().Add(5 * time.Second); len(marks(t, a)) == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the replica never said anything")
		}
	}
	cancel()
	<-done
	upTo = "130"
	clk.Advance(3 * time.Second)
	if err := a.Last(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := marks(t, a); len(got) != 1 || got[0].UpTo != "130" || !got[0].At.Equal(clk.Now()) {
		t.Fatalf("marks = %+v, want the last word of the replica", got)
	}

	// A replica that does not collect events has nothing to say, and does
	// not make the service look alive any longer than it was. Its context is
	// over, so it beats once and returns.
	b := replica("b")
	b.Run(ctx, nil)
	ran := clk.Now()
	clk.Advance(time.Minute)
	if err := b.Last(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := marks(t, a); len(got) != 1 || got[0].At.After(ran) {
		t.Fatalf("marks = %+v after the last word of a replica without events", got)
	}
	lease, err := client.CoordinationV1().Leases("jeblog").Get(context.Background(), leaseName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Spec.RenewTime.Time; !got.Equal(ran) {
		t.Fatalf("the heartbeat was renewed at %v, want it left as it was at %v", got, ran)
	}
}
