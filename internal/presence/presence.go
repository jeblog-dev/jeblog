// Package presence tells a starting replica whether jeblog was already running.
//
// The running replicas keep one Lease fresh between them: the heartbeat of the
// service. A replica that starts looks at it before it joins in. A heartbeat
// that somebody renews means the service is up and this is one more replica.
// A heartbeat that is missing, or that nobody renews until it expires, means
// that no replica was running: the service as a whole is coming up. Taking an
// expired heartbeat over is a guarded update, so when several replicas start
// together exactly one of them is told that it started the service.
//
// The heartbeat also says what is running: the version and a digest of the
// configuration. A replica that joins with something else is the first of a
// rolling update, and writes that down in a guarded update too, so that
// again exactly one replica is told.
package presence

import (
	"context"
	"math"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
)

const (
	labelName     = "app.kubernetes.io/name"
	labelInstance = "app.kubernetes.io/instance"
	labelPurpose  = "jeblog.dev/purpose"

	annotationVersion = "jeblog.dev/version"
	annotationConfig  = "jeblog.dev/config"
)

// Release is what a replica runs: its version and a digest of its
// configuration. Either may be empty when it is not known.
type Release struct {
	Version string
	Config  string
}

// LeaseName returns the name of the heartbeat Lease of an installation.
func LeaseName(instance string) string { return instance + "-heartbeat" }

// Start describes how a replica came to run.
type Start struct {
	// Service is true when no replica was running: jeblog as a whole came up,
	// as opposed to one replica joining the others.
	Service bool
	// LastSeen is, for a start of the service, when a replica was last alive.
	// It is zero when there is no trace of an earlier run.
	LastSeen time.Time
	// Since is, for a replica that joined, when the service it joined came up.
	Since time.Time
	// Peer is, for a replica that joined, the identity of a replica that was alive.
	Peer string
	// Updated is true for a replica that joined with a release other than the
	// one that was running, as the first to do so: a rolling update has begun.
	Updated bool
	// Before is the release that was running: for an update, and for a start
	// of the service after an earlier run. It is empty when that run did not
	// record it.
	Before Release
}

// Heartbeat reads and keeps the heartbeat Lease.
type Heartbeat struct {
	client   coordinationclient.LeaseInterface
	instance string
	name     string
	identity string
	release  Release
	ttl      time.Duration
	now      func() time.Time
}

// New returns the Heartbeat of an installation, which its replicas share. The
// service counts as down when nobody has renewed the heartbeat for ttl. The
// identity must be unique per process.
func New(client coordinationclient.LeaseInterface, instance, identity string, ttl time.Duration) *Heartbeat {
	return &Heartbeat{client: client, instance: instance, name: LeaseName(instance), identity: identity, ttl: ttl, now: time.Now}
}

// Running says what this replica runs, for the heartbeat to record and for
// Join to compare with what the other replicas run. Without it nothing is
// recorded and no update is ever noticed.
func (h *Heartbeat) Running(release Release) *Heartbeat {
	h.release = release
	return h
}

// LastAlive returns when a replica of the installation was last known to be
// running: when the heartbeat was last renewed. It is the zero time when
// there is no heartbeat, because jeblog has not run here or its trace is
// gone. It is for a replica that has not joined yet; afterwards the answer
// is this replica.
func (h *Heartbeat) LastAlive(ctx context.Context) (time.Time, error) {
	lease, err := h.client.Get(ctx, h.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return renewTime(lease), nil
}

// Join finds out whether the service was running when this replica started.
// It does not renew the heartbeat, so that a replica which is itself still
// finding out is never mistaken for a running one; call Run once it returns.
//
// A heartbeat that looks fresh may have been left by a replica that has just
// died, so Join waits until somebody renews it or until it expires. That takes
// a third of the TTL when the service is up, and up to the whole TTL when the
// service went down a moment ago.
func (h *Heartbeat) Join(ctx context.Context) (Start, error) {
	poll := min(max(h.ttl/10, 100*time.Millisecond), 2*time.Second)
	var seen observation
	failures := 0
	for {
		start, decided, err := h.look(ctx, &seen)
		if decided {
			return start, nil
		}
		if err != nil {
			if failures++; failures >= 5 {
				return Start{}, err
			}
		} else {
			failures = 0
		}
		select {
		case <-ctx.Done():
			return Start{}, ctx.Err()
		case <-time.After(poll):
		}
	}
}

// observation is the heartbeat as a joining replica first saw it.
type observation struct {
	made   bool
	renew  time.Time
	holder string
}

// look examines the heartbeat once and reports whether that settled the question.
func (h *Heartbeat) look(ctx context.Context, seen *observation) (Start, bool, error) {
	lease, err := h.client.Get(ctx, h.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err := h.client.Create(ctx, h.stamp(&coordinationv1.Lease{}, true), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			// Another replica is starting at the same moment and was faster.
			return Start{}, false, nil
		}
		if err != nil {
			return Start{}, false, err
		}
		return Start{Service: true}, true, nil
	}
	if err != nil {
		return Start{}, false, err
	}

	renew, holder, before := renewTime(lease), holderOf(lease), releaseOf(lease)
	if !h.expiry(lease).After(h.now()) {
		// Nobody is running. The update carries the resource version, so of
		// several replicas that start together only one gets through.
		if _, err := h.client.Update(ctx, h.stamp(lease, true), metav1.UpdateOptions{}); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				return Start{}, false, nil
			}
			return Start{}, false, err
		}
		return Start{Service: true, LastSeen: renew, Before: before}, true, nil
	}

	if seen.made && (!renew.Equal(seen.renew) || holder != seen.holder) {
		// Somebody wrote the heartbeat while this replica was watching it.
		start := Start{Peer: holder}
		if lease.Spec.AcquireTime != nil {
			start.Since = lease.Spec.AcquireTime.Time
		}
		if h.release != (Release{}) && before != h.release {
			// The others run something else: this is the first replica of an
			// update, unless another one gets its update through first. Only
			// what is running is written; the heartbeat stays that of the
			// replica that renewed it.
			h.record(lease)
			if _, err := h.client.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
				if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
					return Start{}, false, nil
				}
				return Start{}, false, err
			}
			start.Updated, start.Before = true, before
		}
		return start, true, nil
	}
	if !seen.made {
		*seen = observation{made: true, renew: renew, holder: holder}
	}
	return Start{}, false, nil
}

// Run renews the heartbeat until ctx is cancelled. Failures are passed to
// onError, which may be nil.
func (h *Heartbeat) Run(ctx context.Context, onError func(error)) {
	ticker := time.NewTicker(h.ttl / 3)
	defer ticker.Stop()
	for {
		if err := h.Beat(ctx); err != nil && ctx.Err() == nil && onError != nil {
			onError(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Beat renews the heartbeat once.
func (h *Heartbeat) Beat(ctx context.Context) error {
	lease, err := h.client.Get(ctx, h.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// Somebody deleted it; put it back.
		_, err := h.client.Create(ctx, h.stamp(&coordinationv1.Lease{}, true), metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return err
	}
	if err != nil {
		return err
	}
	_, err = h.client.Update(ctx, h.stamp(lease, false), metav1.UpdateOptions{})
	if apierrors.IsConflict(err) {
		// Another replica renewed it at the same moment, which serves as well.
		return nil
	}
	return err
}

// stamp marks the lease as renewed by this replica now. With started set it
// also records that the service came up now.
func (h *Heartbeat) stamp(lease *coordinationv1.Lease, started bool) *coordinationv1.Lease {
	now := metav1.NewMicroTime(h.now())
	seconds := int32(math.Min(math.Ceil(h.ttl.Seconds()), math.MaxInt32))
	if seconds < 1 {
		seconds = 1
	}
	lease.Name = h.name
	if lease.Labels == nil {
		lease.Labels = map[string]string{}
	}
	// Not the managed-by label of the claims: the janitor removes those once
	// they expire, and an expired heartbeat is exactly what has to stay, to
	// tell the next start for how long nobody was running.
	lease.Labels[labelName] = "jeblog"
	lease.Labels[labelInstance] = h.instance
	lease.Labels[labelPurpose] = "heartbeat"
	if started {
		// A renewal leaves alone what is recorded as running: during an
		// update the replicas of the old release renew the heartbeat too.
		h.record(lease)
	}
	if started || lease.Spec.AcquireTime == nil {
		lease.Spec.AcquireTime = &now
	}
	if started && lease.ResourceVersion != "" {
		transitions := int32(1)
		if lease.Spec.LeaseTransitions != nil {
			transitions = *lease.Spec.LeaseTransitions + 1
		}
		lease.Spec.LeaseTransitions = &transitions
	}
	lease.Spec.HolderIdentity = &h.identity
	lease.Spec.RenewTime = &now
	lease.Spec.LeaseDurationSeconds = &seconds
	return lease
}

// record writes down what this replica runs.
func (h *Heartbeat) record(lease *coordinationv1.Lease) {
	if h.release == (Release{}) {
		return
	}
	if lease.Annotations == nil {
		lease.Annotations = map[string]string{}
	}
	lease.Annotations[annotationVersion] = h.release.Version
	lease.Annotations[annotationConfig] = h.release.Config
}

func releaseOf(lease *coordinationv1.Lease) Release {
	return Release{Version: lease.Annotations[annotationVersion], Config: lease.Annotations[annotationConfig]}
}

func (h *Heartbeat) expiry(lease *coordinationv1.Lease) time.Time {
	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return time.Time{}
	}
	return lease.Spec.RenewTime.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second)
}

func renewTime(lease *coordinationv1.Lease) time.Time {
	if lease.Spec.RenewTime == nil {
		return time.Time{}
	}
	return lease.Spec.RenewTime.Time
}

func holderOf(lease *coordinationv1.Lease) string {
	if lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}
