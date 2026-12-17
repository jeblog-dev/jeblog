package watch

import (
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

// ObjectKinds are the kinds that are looked up: the workloads and what
// scales them.
var ObjectKinds = []ObjectKind{
	{"Deployment", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}},
	{"ReplicaSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "replicasets"}},
	{"StatefulSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "statefulsets"}},
	{"DaemonSet", schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "daemonsets"}},
	{"Job", schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}},
	{"CronJob", schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "cronjobs"}},
	{"HorizontalPodAutoscaler", schema.GroupVersionResource{Group: "autoscaling", Version: "v2", Resource: "horizontalpodautoscalers"}},
}

// Objects are caches of the metadata of such objects, by kind, each keyed by
// namespace and name. A kind without a cache, or with one that has nothing
// in it, is a kind whose events carry no labels.
type Objects map[string]cache.Store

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
