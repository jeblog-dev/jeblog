// Package watch observes the cluster and turns what it sees into records.
package watch

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

// Submit hands a record over for delivery. The enricher may be nil.
type Submit func(rec *model.Record, enrich func(ctx context.Context, rec *model.Record))

// Crashes turns terminated containers into crash records.
type Crashes struct {
	Cluster string
	Config  config.Crashes
	MaxAge  time.Duration
	// Unfinished, when set, reports whether the record with the given ID
	// has a claim that is not done: a replica set out to deliver it and
	// has not, or was gone before it had. Such a crash is reported when it
	// is found at startup however old it is; without the record of this
	// replica nothing would be left to deliver it once the other is gone.
	Unfinished func(id string) bool
	// Client reads the logs.
	Client corev1client.PodsGetter
	Pods   corelisters.PodLister
	Submit Submit
	Logger *slog.Logger
	// OnLogError is called when the logs of a crashed container cannot be fetched.
	OnLogError func()
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// Handler returns the informer event handler that feeds the watcher.
func (c *Crashes) Handler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, isInInitialList bool) {
			pod, ok := obj.(*corev1.Pod)
			switch {
			case !ok:
			case isInInitialList:
				c.Observe(pod)
			default:
				c.Changed(nil, pod)
			}
		},
		UpdateFunc: func(old, obj any) {
			if pod, ok := obj.(*corev1.Pod); ok {
				before, _ := old.(*corev1.Pod)
				c.Changed(before, pod)
			}
		},
	}
}

func (c *Crashes) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// Observe inspects a pod found when jeblog starts and submits a record for
// each container that terminated within MaxAge, or whose record a replica
// set out to deliver and did not: the catching up on what happened while
// nothing was watching. The record IDs are stable, so what another replica
// or an earlier run delivered is recognised and dropped.
func (c *Crashes) Observe(pod *corev1.Pod) {
	c.observe(nil, pod, true)
}

// Changed inspects a pod that changed, or appeared when old is nil, and
// submits a record for each termination that old does not show. Age plays no
// part here: a change is news whenever it is processed, also when the
// pipeline is slow and the change has waited for its turn.
func (c *Crashes) Changed(old, pod *corev1.Pod) {
	c.observe(old, pod, false)
}

func (c *Crashes) observe(old, pod *corev1.Pod, startup bool) {
	// A pod that is being deleted stops its containers on purpose; a non-zero
	// exit code there is a container ignoring SIGTERM, not a crash.
	if pod.DeletionTimestamp != nil {
		return
	}
	// The same goes for a pod that Kubernetes took down as a whole.
	disrupted := Disruption(pod)
	if disrupted != "" && !c.Config.IncludeDisruptions {
		return
	}
	known := map[string]bool{}
	if old != nil {
		for _, cs := range old.Status.InitContainerStatuses {
			for _, t := range terminations(old, cs) {
				known[t.id] = true
			}
		}
		for _, cs := range old.Status.ContainerStatuses {
			for _, t := range terminations(old, cs) {
				known[t.id] = true
			}
		}
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		if !c.Config.IncludeDisruptions && stoppedSidecar(pod, cs.Name) {
			continue
		}
		c.observeContainer(pod, cs, true, known, startup, disrupted)
	}
	for _, cs := range pod.Status.ContainerStatuses {
		c.observeContainer(pod, cs, false, known, startup, disrupted)
	}
}

// Disruption tells why Kubernetes took the pod down as a whole, or returns ""
// when it did not. Containers stopped that way did not crash, whatever their
// exit codes say: the pod was evicted through the API or by a kubelet short
// of memory or disk, preempted by a more important pod, or its node shut
// down. A pod that ran out of its activeDeadlineSeconds is not among them:
// that is a job failing.
func Disruption(pod *corev1.Pod) string {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.DisruptionTarget && cond.Status == corev1.ConditionTrue {
			if cond.Reason != "" {
				return cond.Reason
			}
			return string(cond.Type)
		}
	}
	// Clusters and kubelets from before the condition say it in the reason.
	switch pod.Status.Reason {
	case "Evicted", "Preempting", "Terminated", "Shutdown", "NodeShutdown":
		return pod.Status.Reason
	}
	return ""
}

// stoppedSidecar reports whether the init container is a sidecar (it has
// restartPolicy Always) of a pod that has finished. The kubelet stops those
// once the main containers are done, which a sidecar that does not handle
// SIGTERM answers with a non-zero exit code.
func stoppedSidecar(pod *corev1.Pod, container string) bool {
	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		return false
	}
	for _, c := range pod.Spec.InitContainers {
		if c.Name == container {
			return c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways
		}
	}
	return false
}

type termination struct {
	id string
	*corev1.ContainerStateTerminated
}

// terminations lists the terminations a container status shows. The
// container may be down right now (state) and may have been down before its
// last restart (lastState). Those are two different terminations unless they
// carry the same container ID.
func terminations(pod *corev1.Pod, cs corev1.ContainerStatus) []termination {
	var out []termination
	if t := cs.State.Terminated; t != nil {
		out = append(out, termination{terminationID(pod, cs.Name, t, cs.RestartCount), t})
	}
	if t := cs.LastTerminationState.Terminated; t != nil {
		// The instance before the current one.
		id := terminationID(pod, cs.Name, t, cs.RestartCount-1)
		if len(out) == 0 || out[0].id != id {
			out = append(out, termination{id, t})
		}
	}
	return out
}

func (c *Crashes) observeContainer(pod *corev1.Pod, cs corev1.ContainerStatus, init bool, known map[string]bool, startup bool, disrupted string) {
	for _, t := range terminations(pod, cs) {
		id, term := t.id, t.ContainerStateTerminated
		if known[id] {
			continue
		}
		if term.ExitCode == 0 && !c.Config.IncludeCleanExits {
			continue
		}
		finished := whenTerminated(pod, term)
		if startup && c.now().Sub(finished) > c.MaxAge && (c.Unfinished == nil || !c.Unfinished(id)) {
			continue
		}

		rec := &model.Record{
			ID:          id,
			Kind:        model.KindCrash,
			Time:        finished,
			Cluster:     c.Cluster,
			Namespace:   pod.Namespace,
			Pod:         pod.Name,
			Container:   cs.Name,
			Node:        pod.Spec.NodeName,
			Workload:    Workload(pod),
			Labels:      pod.Labels,
			Annotations: pod.Annotations,
			PodSince:    Since(pod),
			Reason:      term.Reason,
			Message:     term.Message,
			Crash: &model.Crash{
				ExitCode:      term.ExitCode,
				Signal:        term.Signal,
				RestartCount:  cs.RestartCount,
				InitContainer: init,
				StartedAt:     term.StartedAt.Time,
				FinishedAt:    term.FinishedAt.Time,
			},
		}
		if rec.Reason == "" {
			rec.Reason = "Error"
		}
		if disrupted != "" {
			// Reported on request; say that this was no crash, and why.
			why := "Kubernetes stopped the pod on purpose (" + disrupted + ")"
			if pod.Status.Message != "" {
				why += ": " + pod.Status.Message
			}
			rec.Message = strings.TrimSpace(why + "\n" + rec.Message)
		}
		uid, containerID := pod.UID, term.ContainerID
		c.Submit(rec, func(ctx context.Context, rec *model.Record) {
			c.fetchLogs(ctx, rec, uid, containerID)
		})
	}
}

// terminationID identifies one termination of one container. The container ID
// changes with every restart, so it tells terminations apart; where the
// runtime reported none, the finish time does. A termination the kubelet made
// up because it lost track of the container (ContainerStatusUnknown) has
// neither, and is told apart by how often the container had been restarted.
func terminationID(pod *corev1.Pod, container string, term *corev1.ContainerStateTerminated, restarts int32) string {
	instance := term.ContainerID
	switch {
	case instance != "":
	case !term.FinishedAt.IsZero():
		instance = fmt.Sprintf("finished-%d", term.FinishedAt.UnixNano())
	default:
		instance = fmt.Sprintf("restart-%d", restarts)
	}
	return fmt.Sprintf("crash/%s/%s/%s", pod.UID, container, instance)
}

// whenTerminated tells when a container terminated. Where the kubelet does
// not say, the pod does, roughly: a container cannot stop without a condition
// of its pod changing. The clock is not an answer: a termination dated "now"
// whenever it is looked at would never get old.
func whenTerminated(pod *corev1.Pod, term *corev1.ContainerStateTerminated) time.Time {
	if !term.FinishedAt.IsZero() {
		return term.FinishedAt.Time
	}
	when := pod.CreationTimestamp.Time
	for _, cond := range pod.Status.Conditions {
		if cond.LastTransitionTime.After(when) {
			when = cond.LastTransitionTime.Time
		}
	}
	return when
}

// fetchLogs fills in the last log lines of the terminated container.
func (c *Crashes) fetchLogs(ctx context.Context, rec *model.Record, uid types.UID, containerID string) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	logs, err := c.logsOf(ctx, rec, uid, containerID)
	if err != nil {
		rec.Crash.LogsError = err.Error()
		if c.OnLogError != nil {
			c.OnLogError()
		}
		c.Logger.Warn("fetching logs failed", "namespace", rec.Namespace, "pod", rec.Pod,
			"container", rec.Container, "error", err)
		return
	}
	rec.Crash.Logs = logs
}

type instance int

const (
	instanceCurrent  instance = iota // the terminated container has not been restarted
	instancePrevious                 // it has been restarted once since
	instanceGone                     // it has been restarted more than once; its logs are gone
	instanceMissing                  // the pod is gone, or another pod has its name
)

var (
	errLogsGone = errors.New("the container was restarted again before its logs could be fetched")
	errPodGone  = errors.New("the pod was deleted before its logs could be fetched")
)

// logsOf reads the logs of one particular container instance. The kubelet
// serves the logs of the current instance and of the one before it, and which
// of the two is wanted changes the moment the container restarts. So decide by
// looking at the pod, read, and look again: if the container restarted in the
// meantime, what was read may belong to its successor, and is read again.
func (c *Crashes) logsOf(ctx context.Context, rec *model.Record, uid types.UID, containerID string) (string, error) {
	which := c.locate(rec, uid, containerID)
	for attempt := 0; ; attempt++ {
		switch which {
		case instanceGone:
			return "", errLogsGone
		case instanceMissing:
			// Asking by name could return the logs of a pod that took the name over.
			return "", errPodGone
		}
		logs, err := c.readLogs(ctx, rec, which == instancePrevious)
		after := c.locate(rec, uid, containerID)
		if after == instanceMissing {
			// The pod went away during the read. What was read came from the
			// right instance, which was still in place when the read began.
			if err != nil {
				return "", errPodGone
			}
			return logs, nil
		}
		if after != which && attempt < 2 {
			which = after
			continue
		}
		if err != nil && apierrors.IsBadRequest(err) && which == instanceCurrent && attempt < 2 {
			// The kubelet no longer has this instance as the current one,
			// although the pod status has not caught up yet.
			which = instancePrevious
			continue
		}
		return logs, err
	}
}

// locate finds the terminated container instance in the pod as it is now.
func (c *Crashes) locate(rec *model.Record, uid types.UID, containerID string) instance {
	pod, err := c.Pods.Pods(rec.Namespace).Get(rec.Pod)
	if err != nil || pod.UID != uid {
		return instanceMissing
	}
	statuses := pod.Status.ContainerStatuses
	if rec.Crash.InitContainer {
		statuses = pod.Status.InitContainerStatuses
	}
	for _, cs := range statuses {
		if cs.Name != rec.Container {
			continue
		}
		if t := cs.State.Terminated; t != nil && t.ContainerID == containerID {
			return instanceCurrent
		}
		if t := cs.LastTerminationState.Terminated; t != nil && t.ContainerID == containerID {
			return instancePrevious
		}
		if containerID == "" {
			// The runtime never reported an ID, so instances cannot be told apart.
			if cs.State.Terminated != nil {
				return instanceCurrent
			}
			return instancePrevious
		}
		return instanceGone
	}
	return instancePrevious
}

func (c *Crashes) readLogs(ctx context.Context, rec *model.Record, previous bool) (string, error) {
	tail := c.Config.TailLines
	stream, err := c.Client.Pods(rec.Namespace).GetLogs(rec.Pod, &corev1.PodLogOptions{
		Container: rec.Container,
		Previous:  previous,
		TailLines: &tail,
	}).Stream(ctx)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	return readTail(stream, int(c.Config.LimitBytes))
}

// readTail reads the stream to its end and returns at most the last limit
// bytes of it, starting on a line boundary. The API can only cut logs at the
// front (limitBytes keeps the beginning), and the end is what matters here.
func readTail(r io.Reader, limit int) (string, error) {
	buf := make([]byte, 0, min(limit, 64*1024))
	chunk := make([]byte, 32*1024)
	truncated := false
	for {
		n, err := r.Read(chunk)
		buf = append(buf, chunk[:n]...)
		if len(buf) > 2*limit {
			buf = append(buf[:0], buf[len(buf)-limit:]...)
			truncated = true
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", err
		}
	}
	if len(buf) > limit {
		buf = buf[len(buf)-limit:]
		truncated = true
	}
	out := string(buf)
	if truncated {
		// Drop the line that was cut in half, unless it is all there is.
		if i := strings.IndexByte(out, '\n'); i >= 0 && i < len(out)-1 {
			out = out[i+1:]
		}
	}
	return strings.ToValidUTF8(out, "�"), nil
}

// Since returns when the pod was assigned to its node or, for a pod that is
// not assigned or does not say when it was, when it was created. A pod that
// waited for a node to appear is as new on that node as the node is.
func Since(pod *corev1.Pod) time.Time {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue && !c.LastTransitionTime.IsZero() {
			return c.LastTransitionTime.Time
		}
	}
	return pod.CreationTimestamp.Time
}

// Workload names the controller a pod belongs to, as "Kind/name". Pods of a
// Deployment are reported under the Deployment, not under its ReplicaSet.
func Workload(pod *corev1.Pod) string {
	for _, ref := range pod.OwnerReferences {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if ref.Kind == "Node" {
			// The mirror pod of a static pod (kube-apiserver, etcd, ...) is
			// owned by its node, which is where it runs, not what it is.
			break
		}
		if ref.Kind == "ReplicaSet" {
			// A ReplicaSet made by a Deployment is named <deployment>-<hash>,
			// and its pods carry the hash in a label.
			if hash := pod.Labels["pod-template-hash"]; hash != "" {
				if name, ok := strings.CutSuffix(ref.Name, "-"+hash); ok && name != "" {
					return "Deployment/" + name
				}
			}
		}
		return ref.Kind + "/" + ref.Name
	}
	return "Pod/" + pod.Name
}
