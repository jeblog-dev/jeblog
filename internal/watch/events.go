package watch

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

// Events turns Kubernetes events into event records.
type Events struct {
	Cluster string
	Config  config.Events
	MaxAge  time.Duration
	// Settled, when set, reports whether an event found at startup, as it
	// stands at that resource version, was dealt with for good by a replica
	// that was running: seen, and its record dropped, claimed or delivered.
	// That replica knew things about it that are gone by now, such as the
	// pod of an event it dropped for being about a young pod, so no record
	// is made of it again.
	Settled func(resourceVersion string, last time.Time) bool
	// Unfinished, when set, reports whether a replica set out to deliver
	// the record of that ID and none is known to have done so. Such a record
	// is made again whatever Settled and MaxAge say: the replica that has it
	// may be gone, or going.
	Unfinished func(id string) bool
	Pods       corelisters.PodLister
	// Objects finds what an event is about when that is not a pod; nil
	// leaves such events without labels.
	Objects Objects
	Submit  Submit
	// Fetch reads a pod from the cluster, and SubmitIncomplete hands over a
	// record that is completed before it is matched against anything. They
	// serve events about a pod that the cache does not have, which is so
	// for a pod made a moment ago: what is said about it at once, as that it
	// does not fit on any node, gets here before the pod does. Without both
	// of them such a record goes out with nothing of its pod.
	Fetch            func(ctx context.Context, namespace, name string) (*corev1.Pod, error)
	SubmitIncomplete func(rec *model.Record, complete func(ctx context.Context, rec *model.Record))
	// FetchObject does for the other objects what Fetch does for pods: the
	// first event about a new Job or ReplicaSet gets here before the object
	// does as well. It returns nil for a kind that cannot be read.
	FetchObject func(ctx context.Context, kind, namespace, name string) (metav1.Object, error)
	// Logger is told when something an event is about cannot be read.
	Logger *slog.Logger
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	seen history
	// warned holds the kinds that a failure to read was reported for.
	warned sync.Map

	mu      sync.Mutex
	started bool
	found   []found
	// startup counts what became of the events found at startup.
	startup struct{ judged, settled, unfinished, old int }

	progress progress
}

// Listed is to be told the resource version of every list of the events
// that the informer makes, before the informer gets that list.
func (e *Events) Listed(resourceVersion string) { e.silenced(e.progress.listed(resourceVersion)) }

// Done is to be called once for every record that was submitted, when the
// pipeline has settled it: dropped it, found or made a claim on it, or
// finished with it.
func (e *Events) Done() { e.silenced(e.progress.settled()) }

// silenced says, once, that this replica cannot tell any longer how far it
// has come with the events. Nothing is lost by that; it is said because
// nothing else shows it.
func (e *Events) silenced(why string) {
	if why != "" && e.Logger != nil {
		e.Logger.Warn("this replica no longer says how far it has come with the events, until it is restarted; "+
			"a replica that starts may judge again what this one has dealt with", "because", why)
	}
}

// SettledUpTo returns the resource version up to which this replica has
// seen every event and settled what it made of it, or "" when it cannot
// say. It is what Settled goes by in a replica that starts later.
func (e *Events) SettledUpTo() string { return e.progress.settledUpTo() }

// Unsettled returns how many records of events this replica has made that
// the pipeline has not settled.
func (e *Events) Unsettled() int { return e.progress.pending() }

// FieldSelector returns a selector that makes the API server send only the
// configured event types, or "" when it cannot be expressed as one.
func (e *Events) FieldSelector() string {
	if len(e.Config.Types) == 1 {
		return "type=" + e.Config.Types[0]
	}
	return ""
}

// Handler returns the informer event handler that feeds the watcher.
func (e *Events) Handler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, isInInitialList bool) {
			ev, ok := obj.(*corev1.Event)
			switch {
			case !ok:
				return
			case isInInitialList:
				e.listed(ev)
			default:
				e.Started()
				e.Changed(nil, ev)
			}
			e.progress.arrived(ev.ResourceVersion)
		},
		UpdateFunc: func(old, obj any) {
			if ev, ok := obj.(*corev1.Event); ok {
				before, _ := old.(*corev1.Event)
				e.Started()
				e.Changed(before, ev)
				e.progress.arrived(ev.ResourceVersion)
			}
		},
	}
}

func (e *Events) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

// Observe submits a record for an event found when jeblog starts, unless it
// is of a type that is not collected, or not this replica's to report: see owed.
func (e *Events) Observe(ev *corev1.Event) {
	e.observe(nil, ev, true)
}

// Changed submits a record for an event that is new, when old is nil, or
// that occurred again since old. Age plays no part here: an occurrence is
// news whenever it is processed, also when it has waited for its turn.
func (e *Events) Changed(old, ev *corev1.Event) {
	if old != nil {
		before, was := occurrence(old)
		count, last := occurrence(ev)
		if count == before && last.Equal(was) {
			// Something else about the object changed, not the event.
			return
		}
	}
	e.observe(old, ev, false)
}

// occurrence returns how often the event has occurred and when it last did.
// An event that repeats is updated in place: its count goes up and its last
// timestamp moves.
func occurrence(ev *corev1.Event) (int32, time.Time) {
	count, last := ev.Count, ev.LastTimestamp.Time
	if ev.Series != nil {
		count = max(count, ev.Series.Count)
		if t := ev.Series.LastObservedTime.Time; t.After(last) {
			last = t
		}
	}
	if last.IsZero() {
		last = ev.EventTime.Time
	}
	if last.IsZero() {
		last = ev.CreationTimestamp.Time
	}
	return max(count, 1), last
}

// listed takes an event of the list that the informer starts with. Its
// record waits until the whole list has been read, see Started.
func (e *Events) listed(ev *corev1.Event) {
	e.mu.Lock()
	if e.started {
		e.mu.Unlock()
		e.Observe(ev)
		return
	}
	defer e.mu.Unlock()
	if key, _, ok := e.note(nil, ev); ok {
		e.found = append(e.found, found{ev, key})
	}
}

// Started submits the records for the events found at startup. It is
// called once the list that the informer starts with has been read: how
// often something has been occurring is told by all the events about it
// together, and the list has them in no useful order. Calling it again
// does nothing.
func (e *Events) Started() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.started {
		return
	}
	e.started = true
	alike := map[string][]*corev1.Event{}
	for _, f := range e.found {
		alike[f.key] = append(alike[f.key], f.ev)
	}
	place := make(map[*corev1.Event]int, len(e.found))
	for _, group := range alike {
		slices.SortStableFunc(group, handling)
		for i, ev := range group {
			place[ev] = i
		}
	}
	for _, f := range e.found {
		e.report(f.ev, func() []time.Time { return certain(alike[f.key], place[f.ev]) }, true)
	}
	if e.Logger != nil {
		e.Logger.Info("the events that were there are dealt with", "found", len(e.found),
			"judged", e.startup.judged, "settledByAnotherReplica", e.startup.settled,
			"claimedAndNotDelivered", e.startup.unfinished, "olderThanMaxAge", e.startup.old)
	}
	e.found = nil
	// Only now: the records of the list are with the pipeline, and counted.
	e.progress.synced()
}

// found is an event of the first list, with what its occurrences are
// remembered under.
type found struct {
	ev  *corev1.Event
	key string
}

// handling orders events as a replica that watched came by the states they
// are in: by resource version, which the API server gives out in the order
// of the writes. Where the versions do not tell, the order is that of the
// times the events last occurred at, which is as near as it gets. Those
// are compared by the second: some events bear no finer time, and within a
// second nothing tells which was first.
func handling(a, b *corev1.Event) int {
	if c, err := resourceversion.CompareResourceVersion(a.ResourceVersion, b.ResourceVersion); err == nil {
		return c
	}
	_, x := occurrence(a)
	_, y := occurrence(b)
	return x.Truncate(time.Second).Compare(y.Truncate(time.Second))
}

// written returns when an event was first written, or a time that is
// later than any other when the event does not say.
func written(ev *corev1.Event) time.Time {
	if t := ev.CreationTimestamp.Time; !t.IsZero() {
		return t
	}
	return time.Unix(1<<40, 0)
}

// certain returns the occurrences that the events of the first list tell
// of, between them, as they were known when the one at place i was in the
// state it is found in: what a replica that watched had remembered by
// then, and no more. alike holds the events that are remembered together,
// in the order of handling.
//
// An event that was in its state before, and had last occurred by then, is
// known with all that it tells of. Of any other, one that went on occurring
// or that cannot be placed, only the first occurrence is certain, and only
// when the event was there by then: a sender that is held back writes an
// event late, with the time of an occurrence that nobody was told of when
// it happened. Where the others were is not known, and they are left out.
// So a record may be given fewer occurrences than there were. It is not
// given more, as long as the senders write what occurs when it occurs and
// their clocks agree; what a sender writes late, or with a time that is
// not the time, cannot be told from the states the events are found in.
//
// Only the events next to the one at hand are looked at, and of those that
// repeated a great many times only so much: there is no use in more than
// can be remembered, and a sender that writes an event for each occurrence
// must not cost a start more than it is worth.
func certain(alike []*corev1.Event, i int) []time.Time {
	ev := alike[i]
	count, at := occurrence(ev)
	_, _, first := subject(ev)
	out := since(first, at, int(count))
	// Earlier means in an earlier second: see handling.
	second := at.Truncate(time.Second)
	add := func(other *corev1.Event) {
		count, last := occurrence(other)
		_, _, first := subject(other)
		switch {
		case handling(other, ev) < 0 && !last.After(at):
			if len(out) < config.MaxFrequencyCount {
				out = append(out, since(first, last, int(count))...)
			} else {
				out = append(out, last)
			}
		case !first.IsZero() && first.Truncate(time.Second).Before(second) && written(other).Before(second):
			out = append(out, first)
		}
	}
	// The nearest first: they are the ones to be known in full.
	for j := i - 1; j >= max(i-config.MaxFrequencyCount, 0); j-- {
		add(alike[j])
	}
	for j := i + 1; j <= min(i+config.MaxFrequencyCount, len(alike)-1); j++ {
		add(alike[j])
	}
	slices.SortStableFunc(out, time.Time.Compare)
	// A copy, or each record would hold on to all that was put together
	// for it.
	return slices.Clone(out[max(len(out)-config.MaxFrequencyCount, 0):])
}

func (e *Events) observe(old, ev *corev1.Event, startup bool) {
	if _, recent, ok := e.note(old, ev); ok {
		e.report(ev, func() []time.Time { return recent }, startup)
	}
}

// note remembers the occurrences that an event tells of, since old when
// there was an earlier sighting. It returns what they are remembered under
// and all that is remembered there; ok is false for an event of a type
// that is not collected.
//
// What occurred is remembered whether or not it becomes a record: an event
// too old to report at startup still says how often it has been occurring.
func (e *Events) note(old, ev *corev1.Event) (key string, recent []time.Time, ok bool) {
	wanted := false
	for _, t := range e.Config.Types {
		if strings.EqualFold(t, ev.Type) {
			wanted = true
			break
		}
	}
	if !wanted {
		return "", nil, false
	}

	count, last := occurrence(ev)
	obj, namespace, first := subject(ev)
	var times []time.Time
	if old != nil {
		before, was := occurrence(old)
		times = spread(was, last, int(count-before))
	} else {
		times = since(first, last, int(count))
	}
	key = strings.Join([]string{obj.Kind, namespace, obj.Name, ev.Reason}, "/")
	return key, e.seen.add(key, times, e.now()), true
}

// subject returns what an event is about, the namespace of that, and when
// the event first occurred.
func subject(ev *corev1.Event) (obj corev1.ObjectReference, namespace string, first time.Time) {
	obj = ev.InvolvedObject
	namespace = obj.Namespace
	if namespace == "" {
		namespace = ev.Namespace
	}
	first = ev.FirstTimestamp.Time
	if first.IsZero() {
		first = ev.EventTime.Time
	}
	return obj, namespace, first
}

// report submits the record for the occurrence of an event at hand. recent
// tells what is remembered of events like it, and is asked only for a
// record that is made.
func (e *Events) report(ev *corev1.Event, recent func() []time.Time, startup bool) {
	count, last := occurrence(ev)
	obj, namespace, first := subject(ev)

	// Each occurrence gets its own record.
	id := fmt.Sprintf("event/%s/%d", ev.UID, count)
	if startup && !e.owed(ev, id, last) {
		return
	}

	source := ev.Source.Component
	if source == "" {
		source = ev.ReportingController
	}

	rec := &model.Record{
		ID:        id,
		Kind:      model.KindEvent,
		Time:      last,
		Cluster:   e.Cluster,
		Namespace: namespace,
		Reason:    ev.Reason,
		Message:   ev.Message,
		Event: &model.Event{
			Type:      ev.Type,
			Object:    obj.Kind + "/" + obj.Name,
			Count:     count,
			Source:    source,
			FirstSeen: first,
			Recent:    recent(),
		},
	}

	// What the record lacks because the caches did not have it.
	var unknown, unlabelled bool
	switch obj.Kind {
	case "Pod":
		rec.Pod = obj.Name
		rec.Workload = "Pod/" + obj.Name
		// Events about a container name it as spec.containers{name}.
		if _, after, ok := strings.Cut(obj.FieldPath, "{"); ok {
			rec.Container = strings.TrimSuffix(after, "}")
		}
		if pod := e.cached(obj); pod != nil {
			attribute(rec, pod)
		} else {
			unknown = true
		}
	case "Node":
		rec.Node = obj.Name
	default:
		rec.Workload = obj.Kind + "/" + obj.Name
		// The record is about an object of its own namespace, also when
		// the event leaves that out.
		obj.Namespace = namespace
		var whole bool
		rec.Labels, rec.Annotations, whole = e.Objects.describe(obj)
		unlabelled = !whole
	}
	if rec.Node == "" {
		rec.Node = ev.Source.Host
	}

	// From here on the record is the pipeline's to settle.
	e.progress.begin()
	switch {
	case unknown && e.Fetch != nil && e.SubmitIncomplete != nil:
		e.SubmitIncomplete(rec, func(ctx context.Context, rec *model.Record) {
			if pod := e.find(ctx, obj); pod != nil {
				attribute(rec, pod)
			}
		})
	case unlabelled && e.FetchObject != nil && e.SubmitIncomplete != nil:
		// An object that is gone by now, as a Job that was cleaned up, is
		// reported all the same, without labels.
		e.SubmitIncomplete(rec, func(ctx context.Context, rec *model.Record) {
			found := false
			labels, annotations, _ := e.Objects.described(obj, func(ref corev1.ObjectReference) metav1.Object {
				o := e.object(ctx, ref)
				found = found || o != nil
				return o
			})
			// What the record has stays unless there is something to
			// replace it with: an autoscaler may be gone by now as well.
			if found {
				rec.Labels, rec.Annotations = labels, annotations
			}
		})
	default:
		e.Submit(rec, nil)
	}
}

// owed reports whether the record of an event found at startup is this
// replica's to submit. It is not when the event is older than MaxAge, or
// when a replica that was running has settled it. A record that somebody
// set out to deliver and did not is owed in either case.
func (e *Events) owed(ev *corev1.Event, id string, last time.Time) bool {
	switch {
	case e.Unfinished != nil && e.Unfinished(id):
		e.startup.unfinished++
		return true
	case e.now().Sub(last) > e.MaxAge:
		e.startup.old++
		return false
	case e.Settled != nil && e.Settled(ev.ResourceVersion, last):
		e.startup.settled++
		return false
	}
	e.startup.judged++
	return true
}

// fetchTimeout bounds the wait for a pod that is asked for. A record that
// goes out without its pod is better than one that does not go out.
const fetchTimeout = 5 * time.Second

// cached returns the pod an event is about when the cache has it.
func (e *Events) cached(obj corev1.ObjectReference) *corev1.Pod {
	if e.Pods == nil {
		return nil
	}
	if pod, err := e.Pods.Pods(obj.Namespace).Get(obj.Name); err == nil && samePod(pod, obj) {
		return pod
	}
	return nil
}

// find returns the pod an event is about, for a record that was made
// without it, or nil when there is no such pod any more.
func (e *Events) find(ctx context.Context, obj corev1.ObjectReference) *corev1.Pod {
	// The record waited for its turn, and the cache may have caught up.
	if pod := e.cached(obj); pod != nil {
		return pod
	}
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	pod, err := e.Fetch(ctx, obj.Namespace, obj.Name)
	if err != nil {
		e.unread("Pod", err)
		return nil
	}
	if pod != nil && samePod(pod, obj) {
		return pod
	}
	return nil
}

// unread says, once for a kind, that an object could not be read for a
// reason other than its being gone: a record then goes out without what
// the object would have told, and conditions on its labels or on the age
// of its pod do not hold for it. A missing permission is the usual cause.
func (e *Events) unread(kind string, err error) {
	if apierrors.IsNotFound(err) || e.Logger == nil {
		return
	}
	if _, told := e.warned.LoadOrStore(kind, true); !told {
		e.Logger.Warn("could not read what an event is about; its record goes on without the labels and the age of that object",
			"kind", kind, "error", err)
	}
}

// object returns what a reference is to, for a record that was made without
// it, or nil when there is no such object any more.
func (e *Events) object(ctx context.Context, ref corev1.ObjectReference) metav1.Object {
	// The record waited for its turn, and the cache may have caught up.
	if obj := e.Objects.find(ref); obj != nil {
		return obj
	}
	ctx, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	obj, err := e.FetchObject(ctx, ref.Kind, ref.Namespace, ref.Name)
	if err != nil {
		e.unread(ref.Kind, err)
		return nil
	}
	if obj == nil || !sameObject(obj, ref) {
		return nil
	}
	return obj
}

// attribute fills in what a record about a pod takes from the pod.
func attribute(rec *model.Record, pod *corev1.Pod) {
	rec.Workload = Workload(pod)
	rec.Labels = pod.Labels
	rec.Annotations = pod.Annotations
	rec.PodSince = Since(pod)
	// What the event said of the node stands for a pod that has none yet.
	if pod.Spec.NodeName != "" {
		rec.Node = pod.Spec.NodeName
	}
}

// samePod reports whether the event is about this pod, and not about an
// earlier pod of the same name.
func samePod(pod *corev1.Pod, obj corev1.ObjectReference) bool {
	if obj.UID == "" || pod.UID == obj.UID {
		return true
	}
	// The kubelet reports about a static pod under the hash of its manifest,
	// which the mirror pod carries in annotations.
	uid := string(obj.UID)
	return pod.Annotations["kubernetes.io/config.mirror"] == uid || pod.Annotations["kubernetes.io/config.hash"] == uid
}
