package watch

import (
	"maps"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/cache"
)

// ObjectKind is a kind of object, other than a pod, that events are about
// and whose labels and annotations their records take.
type ObjectKind struct {
	Kind     string
	Resource schema.GroupVersionResource
}

// Autoscaler is the kind that scales the others.
const Autoscaler = "HorizontalPodAutoscaler"

// ObjectKinds are the kinds that are looked up: the workloads and what
// scales them.
var ObjectKinds = []ObjectKind{
	{"Deployment", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}},
	{"ReplicaSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "replicasets"}},
	{"StatefulSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "statefulsets"}},
	{"DaemonSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "daemonsets"}},
	{"Job", schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}},
	{"CronJob", schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}},
	{Autoscaler, schema.GroupVersionResource{Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers"}},
}

// Objects are caches of such objects, by kind, each keyed by namespace and
// name. Their metadata is all that is read, and of an autoscaler, when it
// is there as a *autoscalingv2.HorizontalPodAutoscaler, also what it scales.
// A kind without a cache, or with one that has nothing in it, is a kind
// whose events carry no labels.
type Objects map[string]cache.Store

// describe returns the labels and annotations for a record about the
// object an event names, or nothing when the object is of a kind that is
// not looked up or is not there any more.
//
// An autoscaler speaks for what it scales, and the ones that tools make,
// KEDA for one, are labelled as the tool sees fit and not as the workload
// is. So the labels of its target come with its own; where both have a
// label, the autoscaler's is taken.
func (o Objects) describe(ref corev1.ObjectReference) (labels, annotations map[string]string) {
	obj := o.find(ref)
	if obj == nil {
		return nil, nil
	}
	labels, annotations = obj.GetLabels(), obj.GetAnnotations()
	hpa, ok := obj.(*autoscalingv2.HorizontalPodAutoscaler)
	if !ok {
		return labels, annotations
	}
	target := hpa.Spec.ScaleTargetRef
	if target.Kind == Autoscaler {
		return labels, annotations
	}
	scaled := o.find(corev1.ObjectReference{
		APIVersion: target.APIVersion, Kind: target.Kind, Namespace: hpa.Namespace, Name: target.Name})
	if scaled == nil {
		// Gone, or of a kind that is not looked up, as one of an operator.
		return labels, annotations
	}
	return over(scaled.GetLabels(), labels), over(scaled.GetAnnotations(), annotations)
}

// over returns base with top laid over it. The maps belong to the caches
// and are not written to.
func over(base, top map[string]string) map[string]string {
	switch {
	case len(base) == 0:
		return top
	case len(top) == 0:
		return base
	}
	out := maps.Clone(base)
	maps.Copy(out, top)
	return out
}

// find returns the object an event is about, or nil when it is of a kind
// that is not looked up or is not there any more.
func (o Objects) find(ref corev1.ObjectReference) metav1.Object {
	store := o[ref.Kind]
	if store == nil {
		return nil
	}
	if ref.APIVersion != "" {
		// Other API groups have kinds of the same names.
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil || gv.Group != group(ref.Kind) {
			return nil
		}
	}
	item, ok, err := store.GetByKey(ref.Namespace + "/" + ref.Name)
	if err != nil || !ok {
		return nil
	}
	obj, ok := item.(metav1.Object)
	if !ok {
		return nil
	}
	if ref.UID != "" && obj.GetUID() != ref.UID {
		// Another object has taken the name; the one the event is about is gone.
		return nil
	}
	return obj
}

func group(kind string) string {
	for _, k := range ObjectKinds {
		if k.Kind == kind {
			return k.Resource.Group
		}
	}
	return ""
}
