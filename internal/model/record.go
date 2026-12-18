// Package model defines the records jeblog collects and delivers.
package model

import (
	"strings"
	"time"
)

// Kind is the type of a record.
type Kind string

const (
	// KindCrash is a terminated container together with its last log lines.
	KindCrash Kind = "crash"
	// KindEvent is a Kubernetes event.
	KindEvent Kind = "event"
	// KindLifecycle is a report jeblog makes about itself, such as its start.
	KindLifecycle Kind = "lifecycle"
)

// Reasons of lifecycle records.
const (
	// ReasonServiceStarted: jeblog came up after no replica had been running.
	ReasonServiceStarted = "ServiceStarted"
	// ReasonServiceUpdated: the first replica of another version, or with
	// another configuration, joined the replicas that were running: a rolling
	// update has begun.
	ReasonServiceUpdated = "ServiceUpdated"
	// ReasonReplicaStarted: a replica joined replicas that were running.
	ReasonReplicaStarted = "ReplicaStarted"
	// ReasonReplicaStopping: a replica was told to stop.
	ReasonReplicaStopping = "ReplicaStopping"
	// ReasonRecordTakenOver: a replica delivers a record that another replica
	// claimed and did not finish.
	ReasonRecordTakenOver = "RecordTakenOver"
)

// Record is a single thing worth telling somebody about: a crashed container,
// a Kubernetes event, or something that happened to jeblog itself. It is what
// routes match on and what sinks deliver.
type Record struct {
	// ID identifies the occurrence cluster-wide. All replicas derive the same
	// ID for the same occurrence, which is what makes deduplication possible.
	ID        string    `json:"id"`
	Kind      Kind      `json:"kind"`
	Time      time.Time `json:"time"`
	Cluster   string    `json:"cluster,omitempty"`
	Namespace string    `json:"namespace"`
	Pod       string    `json:"pod,omitempty"`
	Container string    `json:"container,omitempty"`
	Node      string    `json:"node,omitempty"`
	Workload  string    `json:"workload,omitempty"` // "Kind/name", e.g. "Deployment/checkout"
	// Labels of the pod, when one is involved; of what an event is about
	// otherwise, when that is a workload or an autoscaler.
	Labels map[string]string `json:"labels,omitempty"`
	// Annotations of the same object. Routes match on them; they are not
	// delivered, because annotations carry whatever tools put there.
	Annotations map[string]string `json:"-"`
	// PodSince is when the pod was assigned to its node or, before that, when
	// it was created. It is absent when no pod is involved or it is not known.
	PodSince time.Time `json:"podSince,omitzero"`
	Reason   string    `json:"reason,omitempty"`
	Message  string    `json:"message,omitempty"`

	// Hint is what jeblog knows about records like this one, when they are
	// usually nothing to act on.
	Hint *Hint `json:"hint,omitempty"`

	Crash     *Crash     `json:"crash,omitempty"`
	Event     *Event     `json:"event,omitempty"`
	Lifecycle *Lifecycle `json:"lifecycle,omitempty"`
}

// Hint says why a record is usually nothing to act on.
type Hint struct {
	// Name is what the configuration calls the hint, in match.hints.
	Name string `json:"name"`
	Text string `json:"text"`
}

// Crash carries the details of a terminated container.
type Crash struct {
	ExitCode      int32     `json:"exitCode"`
	Signal        int32     `json:"signal,omitempty"`
	RestartCount  int32     `json:"restartCount"`
	InitContainer bool      `json:"initContainer,omitempty"`
	StartedAt     time.Time `json:"startedAt,omitzero"`
	FinishedAt    time.Time `json:"finishedAt,omitzero"`
	Logs          string    `json:"logs"`
	LogsError     string    `json:"logsError,omitempty"`
}

// Event carries the details of a Kubernetes event.
type Event struct {
	Type      string    `json:"type"`   // Normal or Warning
	Object    string    `json:"object"` // "Kind/name" of the involved object
	Count     int32     `json:"count"`
	Source    string    `json:"source,omitempty"`
	FirstSeen time.Time `json:"firstSeen,omitzero"`
	// Recent is when events like this one, about the same object and with
	// the same reason, occurred lately, oldest first. It is there for
	// matching and is not delivered.
	Recent []time.Time `json:"-"`
}

// Occurred returns how many times the event occurred in the stretch of time
// that ends at at, the occurrence at at included.
func (e *Event) Occurred(at time.Time, within time.Duration) int {
	from, n := at.Add(-within), 0
	for _, t := range e.Recent {
		if t.After(from) && !t.After(at) {
			n++
		}
	}
	// The occurrence at hand has happened, whatever is remembered.
	return max(n, 1)
}

// Lifecycle carries the details of a report jeblog makes about itself.
type Lifecycle struct {
	// Replica is the identity of the replica that reports.
	Replica string `json:"replica"`
	Version string `json:"version,omitempty"`
	// DownSince is, for a start of the service, when a replica was last alive.
	// It is absent when there is no trace of an earlier run.
	DownSince time.Time `json:"downSince,omitzero"`
	// RunningSince is, for a replica that joined, when the service came up.
	RunningSince time.Time `json:"runningSince,omitzero"`
	// PreviousVersion is, for an update, the version that was running, when
	// it is known.
	PreviousVersion string `json:"previousVersion,omitempty"`
	// ConfigChanged is, for an update, whether the configuration differs
	// from the one that was running.
	ConfigChanged bool `json:"configChanged,omitempty"`
	// Record is, for a takeover, the ID of the record that was taken over.
	Record string `json:"record,omitempty"`
}

// GroupKey identifies what a record is about, ignoring the single occurrence.
// Repeated crashes of the same container of the same workload share a group
// key; throttling works on it.
func (r *Record) GroupKey() string {
	subject := r.Workload
	if subject == "" {
		subject = r.Pod
	}
	if subject == "" && r.Event != nil {
		subject = r.Event.Object
	}
	return strings.Join([]string{string(r.Kind), r.Namespace, subject, r.Container, r.Reason}, "|")
}
