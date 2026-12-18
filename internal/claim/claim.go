// Package claim coordinates jeblog replicas through Lease objects.
//
// Every replica watches the cluster and sees every crash and event. Before a
// replica delivers a record it claims it by creating a Lease whose name is
// derived from the record ID. Creation is atomic, so exactly one replica wins.
// The winner renews the claim while it works and marks it done afterwards. A
// claim that is neither renewed nor done expires, and another replica, which
// kept its own copy of the record, takes it over. That is what keeps records
// from being lost when a replica dies in the middle of a delivery.
package claim

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
)

// State is the outcome of trying to claim a record.
type State int

const (
	// Acquired means the caller now owns the record and must deliver it.
	Acquired State = iota
	// InProgress means another replica owns the record and has not finished.
	// The caller should check again later, in case that replica dies.
	InProgress
	// Done means the record was already delivered.
	Done
)

func (s State) String() string {
	switch s {
	case Acquired:
		return "acquired"
	case InProgress:
		return "in_progress"
	case Done:
		return "done"
	}
	return "unknown"
}

// Claimer coordinates replicas.
type Claimer interface {
	// Acquire claims the record for ttl. When another replica holds it, the
	// duration tells how long its claim lasts unless it is renewed.
	Acquire(ctx context.Context, key string, ttl time.Duration) (State, time.Duration, error)
	// Renew extends a claim the caller holds by ttl from now.
	Renew(ctx context.Context, key string, ttl time.Duration) error
	// Complete marks a claim the caller holds as done and keeps it for retention.
	Complete(ctx context.Context, key string, retention time.Duration) error
	// Throttle reports whether an action identified by key may happen now, and
	// if so blocks it for every replica for the given window. The owner is
	// what the action is done for; it may always repeat the action it opened
	// the window with, so that a record taken over from a dead replica is not
	// held back by the window that replica opened for it.
	Throttle(ctx context.Context, key, owner string, window time.Duration) (bool, error)
}

const (
	// LabelManagedBy marks the leases jeblog owns, for the janitor and for humans.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// ManagedBy is the value of LabelManagedBy.
	ManagedBy = "jeblog"
	// LabelPurpose tells claims and throttles apart.
	LabelPurpose = "jeblog.dev/purpose"

	// LabelInstance names the installation a lease belongs to.
	LabelInstance = "app.kubernetes.io/instance"

	annotationKey   = "jeblog.dev/key"
	annotationState = "jeblog.dev/state"
	annotationOwner = "jeblog.dev/owner"
	stateDone       = "done"

	purposeClaim    = "claim"
	purposeThrottle = "throttle"
)

// ErrLost is returned by Renew and Complete when the claim is no longer held
// by the caller, because it expired and another replica took it over.
var ErrLost = fmt.Errorf("claim is held by another replica")

// Leases implements Claimer on Lease objects in a single namespace.
type Leases struct {
	client   coordinationclient.LeaseInterface
	instance string
	identity string
	now      func() time.Time
}

// NewLeases returns a Claimer. The instance names the installation: replicas
// of one installation share it, and two installations that keep their leases
// in the same namespace must differ in it, or each would take the records of
// the other for delivered. The identity must be unique per process, not per
// pod: a restarted container must not mistake the claims of its previous
// incarnation for its own.
func NewLeases(client coordinationclient.LeaseInterface, instance, identity string) *Leases {
	return &Leases{client: client, instance: instance, identity: identity, now: time.Now}
}

// Name returns the name of the Lease that represents key for an installation.
func Name(instance, key string) string {
	sum := sha256.Sum256([]byte(instance + "\x00" + key))
	return "jeblog-" + hex.EncodeToString(sum[:16])
}

func (l *Leases) name(key string) string { return Name(l.instance, key) }

// Acquire implements Claimer.
func (l *Leases) Acquire(ctx context.Context, key string, ttl time.Duration) (State, time.Duration, error) {
	created, err := l.create(ctx, key, purposeClaim, "", ttl, false)
	if err != nil {
		return 0, 0, err
	}
	if created {
		return Acquired, 0, nil
	}

	lease, err := l.client.Get(ctx, l.name(key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Deleted between the create and the get: the janitor removed an
		// expired claim. Try once more from the start.
		created, err := l.create(ctx, key, purposeClaim, "", ttl, false)
		if err != nil {
			return 0, 0, err
		}
		if created {
			return Acquired, 0, nil
		}
		// Somebody else was faster; their claim is as fresh as it gets.
		return InProgress, ttl, nil
	}
	if err != nil {
		return 0, 0, err
	}
	if !l.expired(lease) {
		if lease.Annotations[annotationState] == stateDone {
			return Done, 0, nil
		}
		return InProgress, l.expiry(lease).Sub(l.now()), nil
	}

	// Expired: the holder died before finishing, or the record was delivered
	// so long ago that it has been forgotten. Take it over. The update carries
	// the resource version, so of several replicas trying only one succeeds.
	l.stamp(lease, ttl, false)
	if _, err := l.client.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return InProgress, ttl, nil
		}
		return 0, 0, err
	}
	return Acquired, 0, nil
}

// Renew implements Claimer.
func (l *Leases) Renew(ctx context.Context, key string, ttl time.Duration) error {
	return l.updateHeld(ctx, key, ttl, false)
}

// Complete implements Claimer.
func (l *Leases) Complete(ctx context.Context, key string, retention time.Duration) error {
	return l.updateHeld(ctx, key, retention, true)
}

// Throttle implements Claimer.
func (l *Leases) Throttle(ctx context.Context, key, owner string, window time.Duration) (bool, error) {
	owner = truncate(owner, 512)
	created, err := l.create(ctx, key, purposeThrottle, owner, window, true)
	if err != nil || created {
		return created, err
	}
	lease, err := l.client.Get(ctx, l.name(key), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return l.create(ctx, key, purposeThrottle, owner, window, true)
	}
	if err != nil {
		return false, err
	}
	if !l.expired(lease) {
		// The window is open. Whoever it was opened for may pass again: that
		// is the same record, on its way through another replica or on a
		// second attempt.
		return owner != "" && lease.Annotations[annotationOwner] == owner, nil
	}
	l.stamp(lease, window, true)
	lease.Annotations[annotationOwner] = owner
	if _, err := l.client.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			// Another replica opened the window first.
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Unfinished returns the names of the claims that are not done: of the
// records that a replica has claimed, or had claimed when it went away, and
// that nobody is known to have delivered. See Name for the name of a claim.
func (l *Leases) Unfinished(ctx context.Context) (map[string]bool, error) {
	list, err := l.client.List(ctx, metav1.ListOptions{LabelSelector: Selector(l.instance)})
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for i := range list.Items {
		if lease := &list.Items[i]; unfinished(lease) {
			names[lease.Name] = true
		}
	}
	return names, nil
}

// unfinished reports whether the lease is a claim that is not done.
func unfinished(lease *coordinationv1.Lease) bool {
	return lease.Labels[LabelPurpose] == purposeClaim && lease.Annotations[annotationState] != stateDone
}

// Sweep deletes leases that expired more than grace ago and returns how many
// it removed. A claim that expired without being done is all that is left
// of a record that somebody set out to deliver and nobody did; it is kept
// for unfinished instead, for a replica that starts to find. Every replica
// may run Sweep; deletions are guarded by the resource version, so a lease
// that was just taken over is left alone.
func (l *Leases) Sweep(ctx context.Context, grace, unfinishedGrace time.Duration) (int, error) {
	list, err := l.client.List(ctx, metav1.ListOptions{LabelSelector: Selector(l.instance)})
	if err != nil {
		return 0, err
	}
	removed := 0
	for i := range list.Items {
		lease := &list.Items[i]
		grace := grace
		if unfinished(lease) {
			grace = max(grace, unfinishedGrace)
		}
		if l.expiry(lease).Add(grace).After(l.now()) {
			continue
		}
		rv := lease.ResourceVersion
		err := l.client.Delete(ctx, lease.Name, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{ResourceVersion: &rv},
		})
		switch {
		case err == nil:
			removed++
		case apierrors.IsNotFound(err), apierrors.IsConflict(err):
		default:
			return removed, err
		}
	}
	return removed, nil
}

// Selector returns the label selector of the leases of an installation.
func Selector(instance string) string {
	return LabelManagedBy + "=" + ManagedBy + "," + LabelInstance + "=" + instance
}

func (l *Leases) create(ctx context.Context, key, purpose, owner string, ttl time.Duration, done bool) (bool, error) {
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name: l.name(key),
			Labels: map[string]string{
				LabelManagedBy: ManagedBy,
				LabelInstance:  l.instance,
				LabelPurpose:   purpose,
			},
			Annotations: map[string]string{annotationKey: truncate(key, 512)},
		},
	}
	if owner != "" {
		lease.Annotations[annotationOwner] = owner
	}
	l.stamp(lease, ttl, done)
	_, err := l.client.Create(ctx, lease, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		return false, nil
	}
	return err == nil, err
}

func (l *Leases) updateHeld(ctx context.Context, key string, ttl time.Duration, done bool) error {
	// A conflict here means somebody else wrote the lease between the get and
	// the update; reading it again tells whether the claim is still held.
	for attempt := 0; ; attempt++ {
		lease, err := l.client.Get(ctx, l.name(key), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return ErrLost
		}
		if err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != l.identity {
			return ErrLost
		}
		l.stamp(lease, ttl, done)
		_, err = l.client.Update(ctx, lease, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) && attempt < 3 {
			continue
		}
		return err
	}
}

func (l *Leases) stamp(lease *coordinationv1.Lease, ttl time.Duration, done bool) {
	now := metav1.NewMicroTime(l.now())
	seconds := int32(math.Min(math.Ceil(ttl.Seconds()), math.MaxInt32))
	if seconds < 1 {
		seconds = 1
	}
	if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != l.identity || lease.Spec.AcquireTime == nil {
		lease.Spec.AcquireTime = &now
	}
	lease.Spec.HolderIdentity = &l.identity
	lease.Spec.RenewTime = &now
	lease.Spec.LeaseDurationSeconds = &seconds
	if lease.Annotations == nil {
		lease.Annotations = map[string]string{}
	}
	if done {
		lease.Annotations[annotationState] = stateDone
	} else {
		delete(lease.Annotations, annotationState)
	}
}

func (l *Leases) expiry(lease *coordinationv1.Lease) time.Time {
	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return time.Time{}
	}
	return lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second)
}

func (l *Leases) expired(lease *coordinationv1.Lease) bool {
	return !l.expiry(lease).After(l.now())
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
