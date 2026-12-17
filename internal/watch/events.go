package watch

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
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
	// Since, when set, is from when on the events found at startup are
	// reported: the earlier ones were there for a replica that was running
	// then. That replica dealt with them, and knew things about them that
	// are gone by now, such as the pod of an event it dropped for being
	// about a young pod.
	Since time.Time
	Pods  corelisters.PodLister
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
	// Now is the clock; nil means time.Now.
	Now func() time.Time

	seen history
}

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
			case isInInitialList:
				e.Observe(ev)
			default:
				e.Changed(nil, ev)
			}
		},
		UpdateFunc: func(old, obj any) {
			if ev, ok := obj.(*corev1.Event); ok {
				before, _ := old.(*corev1.Event)
				e.Changed(before, ev)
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
// is of a type that is not collected, older than MaxAge or from before Since.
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

func (e *Events) observe(old, ev *corev1.Event, startup bool) {
	wanted := false
	for _, t := range e.Config.Types {
		if strings.EqualFold(t, ev.Type) {
			wanted = true
			break
		}
	}
	if !wanted {
		return
	}

	count, last := occurrence(ev)
	obj := ev.InvolvedObject
	namespace := obj.Namespace
	if namespace == "" {
		namespace = ev.Namespace
	}
	first := ev.FirstTimestamp.Time
	if first.IsZero() {
		first = ev.EventTime.Time
	}

	// What occurred is remembered whether or not it becomes a record: an
	// event too old to report at startup still says how often it has been
	// occurring.
	var times []time.Time
	if old != nil {
		before, was := occurrence(old)
		times = spread(was, last, int(count-before))
	} else {
		times = since(first, last, int(count))
	}
	recent := e.seen.add(strings.Join([]string{obj.Kind, namespace, obj.Name, ev.Reason}, "/"), times, e.now())

	// Each occurrence gets its own record.
	if startup && (e.now().Sub(last) > e.MaxAge || last.Before(e.Since)) {
		return
	}

	source := ev.Source.Component
	if source == "" {
		source = ev.ReportingController
	}

	rec := &model.Record{
		ID:        fmt.Sprintf("event/%s/%d", ev.UID, count),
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
			Recent:    recent,
		},
	}

	unknown := false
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
		// An object that is gone by now, as a Job that was cleaned up, is
		// reported all the same, without them.
		rec.Labels, rec.Annotations = e.Objects.describe(obj)
	}
	if rec.Node == "" {
		rec.Node = ev.Source.Host
	}

	if unknown && e.Fetch != nil && e.SubmitIncomplete != nil {
		e.SubmitIncomplete(rec, func(ctx context.Context, rec *model.Record) {
			if pod := e.find(ctx, obj); pod != nil {
				attribute(rec, pod)
			}
		})
		return
	}
	e.Submit(rec, nil)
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
	if pod, err := e.Fetch(ctx, obj.Namespace, obj.Name); err == nil && pod != nil && samePod(pod, obj) {
		return pod
	}
	return nil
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
