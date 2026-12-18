package claim

import (
	"context"
	"errors"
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

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func setup(t *testing.T) (*fake.Clientset, *clock, func(identity string) *Leases) {
	t.Helper()
	client := fake.NewClientset()
	clk := &clock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	return client, clk, func(identity string) *Leases {
		l := NewLeases(client.CoordinationV1().Leases("jeblog"), "jeblog", identity)
		l.now = clk.Now
		return l
	}
}

func mustAcquire(t *testing.T, l *Leases, key string, ttl time.Duration, want State) {
	t.Helper()
	got, _, err := l.Acquire(context.Background(), key, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("Acquire(%q) = %v, want %v", key, got, want)
	}
}

func TestAcquireIsExclusive(t *testing.T) {
	_, _, replica := setup(t)
	a, b := replica("a"), replica("b")

	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	mustAcquire(t, b, "rec", 30*time.Second, InProgress)
	mustAcquire(t, b, "other", 30*time.Second, Acquired)
}

func TestTakeoverAfterExpiry(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")

	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	clk.Advance(29 * time.Second)
	mustAcquire(t, b, "rec", 30*time.Second, InProgress)
	clk.Advance(2 * time.Second)
	mustAcquire(t, b, "rec", 30*time.Second, Acquired)

	// The replica that lost the claim must find out.
	if err := a.Renew(context.Background(), "rec", 30*time.Second); !errors.Is(err, ErrLost) {
		t.Errorf("Renew by the old holder = %v, want ErrLost", err)
	}
	if err := a.Complete(context.Background(), "rec", time.Hour); !errors.Is(err, ErrLost) {
		t.Errorf("Complete by the old holder = %v, want ErrLost", err)
	}
}

func TestRenewKeepsClaim(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")

	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	for range 5 {
		clk.Advance(20 * time.Second)
		if err := a.Renew(context.Background(), "rec", 30*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	mustAcquire(t, b, "rec", 30*time.Second, InProgress)
}

func TestCompleteIsRemembered(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")

	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	if err := a.Complete(context.Background(), "rec", 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	mustAcquire(t, b, "rec", 30*time.Second, Done)
	// A restarted replica has a new identity and must not redeliver either.
	mustAcquire(t, replica("a-restarted"), "rec", 30*time.Second, Done)

	// Once retention is over the record is forgotten.
	clk.Advance(61 * time.Minute)
	mustAcquire(t, b, "rec", 30*time.Second, Acquired)
	// And the takeover must not inherit the done mark.
	mustAcquire(t, a, "rec", 30*time.Second, InProgress)
}

func TestTakeoverRace(t *testing.T) {
	client, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	clk.Advance(time.Minute)

	// The fake API server does not check resource versions; make it report the
	// conflict a real one reports to the slower of two replicas.
	client.PrependReactor("update", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "leases"}, Name("jeblog", "rec"), errors.New("changed"))
	})
	mustAcquire(t, b, "rec", 30*time.Second, InProgress)
}

func TestAcquireReportsAPIErrors(t *testing.T) {
	client, _, replica := setup(t)
	client.PrependReactor("create", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewServiceUnavailable("down")
	})
	if _, _, err := replica("a").Acquire(context.Background(), "rec", time.Minute); err == nil {
		t.Fatal("expected an error")
	}
}

func TestThrottle(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	ctx := context.Background()
	allowed := func(l *Leases) bool {
		t.Helper()
		ok, err := l.Throttle(ctx, "route/x", "", 10*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	if !allowed(a) {
		t.Fatal("the first call should be allowed")
	}
	if allowed(a) || allowed(b) {
		t.Fatal("calls inside the window should be held back on every replica")
	}
	clk.Advance(11 * time.Minute)
	if !allowed(b) {
		t.Fatal("a call after the window should be allowed")
	}
	if allowed(a) {
		t.Fatal("the new window should hold calls back again")
	}
}

func TestSweep(t *testing.T) {
	client, clk, replica := setup(t)
	a := replica("a")
	ctx := context.Background()

	mustAcquire(t, a, "old", 30*time.Second, Acquired)
	mustAcquire(t, a, "done", 30*time.Second, Acquired)
	if err := a.Complete(ctx, "done", 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	// A lease jeblog does not own must survive.
	foreign := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "someone-elses"}}
	if _, err := client.CoordinationV1().Leases("jeblog").Create(ctx, foreign, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	clk.Advance(10 * time.Minute)
	n, err := a.Sweep(ctx, time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("Sweep removed %d leases, want 1", n)
	}
	list, _ := client.CoordinationV1().Leases("jeblog").List(ctx, metav1.ListOptions{})
	left := map[string]bool{}
	for _, l := range list.Items {
		left[l.Name] = true
	}
	if left[Name("jeblog", "old")] || !left[Name("jeblog", "done")] || !left["someone-elses"] {
		t.Errorf("unexpected leases left: %v", left)
	}
}

func TestNameIsAValidObjectName(t *testing.T) {
	n := Name("jeblog", "crash/3f1c/app/containerd://abcdef")
	if len(n) > 63 || n != Name("jeblog", "crash/3f1c/app/containerd://abcdef") || n == Name("jeblog", "other") {
		t.Errorf("bad lease name %q", n)
	}
}

// The window belongs to the record that opened it: that record passes again,
// whichever replica asks, and every other record waits.
func TestThrottleLetsTheOwnerOfTheWindowThrough(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	ctx := context.Background()
	allowed := func(l *Leases, owner string) bool {
		t.Helper()
		ok, err := l.Throttle(ctx, "route/x", owner, 10*time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	if !allowed(a, "crash-1") {
		t.Fatal("the first record should open the window")
	}
	if allowed(a, "crash-2") || allowed(b, "crash-2") {
		t.Fatal("another record should be held back")
	}
	// a died while delivering crash-1; b takes the record over.
	if !allowed(b, "crash-1") || !allowed(a, "crash-1") {
		t.Fatal("the record the window was opened for should pass on every replica")
	}

	clk.Advance(11 * time.Minute)
	if !allowed(b, "crash-2") {
		t.Fatal("a record after the window should open a new one")
	}
	if allowed(a, "crash-1") {
		t.Fatal("the old owner should not pass a window that belongs to another record")
	}
}

func TestAcquireTellsHowLongTheOtherClaimLasts(t *testing.T) {
	_, clk, replica := setup(t)
	a, b := replica("a"), replica("b")
	ctx := context.Background()
	mustAcquire(t, a, "rec", 30*time.Second, Acquired)
	// a waits to retry and holds the record for longer than a working claim.
	if err := a.Renew(ctx, "rec", 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	state, remaining, err := b.Acquire(ctx, "rec", 30*time.Second)
	if err != nil || state != InProgress || remaining != 4*time.Minute {
		t.Fatalf("Acquire = %v, %v, %v; want in progress for another 4m", state, remaining, err)
	}
}

// Two installations that share a namespace must not see each other's leases.
func TestInstallationsDoNotShareLeases(t *testing.T) {
	client, clk, _ := setup(t)
	leases := client.CoordinationV1().Leases("jeblog")
	one, two := NewLeases(leases, "team-a", "x"), NewLeases(leases, "team-b", "y")
	one.now, two.now = clk.Now, clk.Now
	ctx := context.Background()

	mustAcquire(t, one, "rec", 30*time.Second, Acquired)
	if err := one.Complete(ctx, "rec", time.Hour); err != nil {
		t.Fatal(err)
	}
	mustAcquire(t, two, "rec", 30*time.Second, Acquired)
	if ok, err := one.Throttle(ctx, "route/x", "r1", time.Hour); err != nil || !ok {
		t.Fatalf("Throttle = %v, %v", ok, err)
	}
	if ok, err := two.Throttle(ctx, "route/x", "r2", time.Hour); err != nil || !ok {
		t.Fatalf("the window of another installation held a record back: %v, %v", ok, err)
	}

	// Each sweeps only what is its own.
	clk.Advance(3 * time.Hour)
	if n, err := one.Sweep(ctx, time.Minute, time.Minute); err != nil || n != 2 {
		t.Fatalf("Sweep = %d, %v; want its own 2 leases", n, err)
	}
	if list, _ := leases.List(ctx, metav1.ListOptions{}); len(list.Items) != 2 {
		t.Errorf("%d leases left, want the 2 of the other installation", len(list.Items))
	}
}

// A claim that ran out without being done is all that is left of a record
// somebody set out to deliver: it tells a replica that starts, and stays
// for it longer than the other leases do.
func TestUnfinishedClaimsAreFoundAndKept(t *testing.T) {
	client, clk, replica := setup(t)
	a := replica("a")
	ctx := context.Background()

	mustAcquire(t, a, "record/held", 30*time.Second, Acquired)
	mustAcquire(t, a, "record/delivered", 30*time.Second, Acquired)
	if err := a.Complete(ctx, "record/delivered", time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, err := a.Throttle(ctx, "throttle/route/group", "owner", time.Minute); err != nil || !ok {
		t.Fatalf("Throttle = %v, %v", ok, err)
	}
	other := NewLeases(client.CoordinationV1().Leases("jeblog"), "other", "x")
	other.now = clk.Now
	mustAcquire(t, other, "record/held", 30*time.Second, Acquired)

	names := func() map[string]bool {
		t.Helper()
		got, err := replica("b").Unfinished(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := names(); len(got) != 1 || !got[Name("jeblog", "record/held")] {
		t.Fatalf("Unfinished = %v, want the claim that is held and not done, of this installation", got)
	}

	// Its replica is gone. The others go after a minute; this one stays.
	clk.Advance(10 * time.Minute)
	if n, err := a.Sweep(ctx, time.Minute, 15*time.Minute); err != nil || n != 2 {
		t.Fatalf("Sweep = %d, %v; want the delivered claim and the throttle removed", n, err)
	}
	if got := names(); !got[Name("jeblog", "record/held")] {
		t.Fatalf("Unfinished = %v after the sweep, want the claim that ran out still there", got)
	}
	// A replica that finds it takes the record over.
	mustAcquire(t, replica("b"), "record/held", 30*time.Second, Acquired)

	clk.Advance(16 * time.Minute)
	if n, err := a.Sweep(ctx, time.Minute, 15*time.Minute); err != nil || n != 1 {
		t.Fatalf("Sweep = %d, %v; want the claim removed in the end", n, err)
	}
	if got := names(); len(got) != 0 {
		t.Fatalf("Unfinished = %v, want nothing", got)
	}
}

func TestUnfinishedReportsAPIErrors(t *testing.T) {
	client, _, replica := setup(t)
	client.PrependReactor("list", "leases", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the API server is away")
	})
	if got, err := replica("a").Unfinished(context.Background()); err == nil || got != nil {
		t.Errorf("Unfinished = %v, %v; want the error", got, err)
	}
}
