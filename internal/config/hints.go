package config

import (
	"path"
	"strings"
	"time"
)

// Hinting configures the hints: what jeblog says about a record that is
// usually nothing to act on.
type Hinting struct {
	// Enabled adds the hint to the messages. Matching by hints works either
	// way.
	Enabled bool `json:"enabled"`
}

// Hint is something Kubernetes says that is usually nothing to act on: what
// it looks like, and what there is to know about it.
type Hint struct {
	// Name is what match.hints takes.
	Name string
	// Text is put in the message, after the event's own.
	Text string
	// Match tells the records the hint is for. A hint is as careful as an
	// ignore entry has to be, because it can be made one by its name.
	Match Match
}

var events = []string{"event"}

func forMinutes(n int) Duration { return Duration(time.Duration(n) * time.Minute) }

// hints are tried in this order, and a message shows the first that fits.
var hints = []Hint{
	{
		Name: "pod-starting",
		Text: "The pod got to its node less than five minutes ago. Probes, volumes and the network tend to fail for a moment while a pod starts, above all on a node that has just joined.",
		Match: Match{Kinds: events, PodYoungerThan: forMinutes(5),
			Reasons: []string{"Unhealthy", "FailedMount", "NetworkNotReady", "FailedCreatePodSandBox"}},
	},
	{
		Name:  "pod-waiting-for-node",
		Text:  "The pod was made less than five minutes ago. Where nodes are added on demand, a pod that fits nowhere is waiting for one.",
		Match: Match{Kinds: events, PodYoungerThan: forMinutes(5), Reasons: []string{"FailedScheduling"}},
	},
	{
		Name:  "kubelet-starting",
		Text:  "Every kubelet says this once when it starts, before it has measured the disk.",
		Match: Match{Kinds: events, Reasons: []string{"InvalidDiskCapacity"}},
	},
	{
		Name:  "image-pulls-held-back",
		Text:  "The kubelet holds image pulls back when many start at once, as on a node that has just joined, and tries again by itself.",
		Match: Match{Kinds: events, Reasons: []string{"Failed"}, MessageContains: []string{"pull QPS exceeded"}},
	},
	{
		Name:  "node-leaving",
		Text:  "The node is shutting down and turns its pods away.",
		Match: Match{Kinds: events, Reasons: []string{"NodeShutdown"}},
	},
	{
		// Not bounded by anything: each pod that fails is another event.
		Name:  "daemon-pod-failed",
		Text:  "A DaemonSet found one of its pods failed and replaces it. That is what happens on a node that goes away. On a node that stays, it means the pod was evicted or not let in there.",
		Match: Match{Kinds: events, Reasons: []string{"FailedDaemonPod"}},
	},
	{
		Name:  "probe-failing-briefly",
		Text:  "This probe began to fail less than five minutes ago. Probes fail while a pod starts or shuts down; one that goes on failing is reported without this hint.",
		Match: Match{Kinds: events, Reasons: []string{"Unhealthy"}, EventYoungerThan: forMinutes(5)},
	},
	{
		Name: "autoscaler-without-metrics",
		Text: "jeblog has counted fewer than 12 of these in the last five minutes. An autoscaler has no metrics for pods that have just started; one that goes on without them is reported without this hint.",
		Match: Match{Kinds: events, EventFewerThan: Frequency{Count: 12, Within: forMinutes(5)},
			Reasons: []string{"FailedGetResourceMetric", "FailedComputeMetricsReplicas"}},
	},
	{
		// Nothing but the Job being gone: a delete that fails for another
		// reason can say "not found" too, of a webhook's service or of a role.
		Name: "cronjob-job-gone",
		Text: "The CronJob went to delete an old Job and found it gone: its ttlSecondsAfterFinished, or somebody, got there first. Nothing is lost.",
		Match: Match{Kinds: events, Reasons: []string{"FailedDelete"}, Workloads: []string{"CronJob/*"},
			MessageMatches: []Pattern{mustPattern(`^Deleted job: jobs\.batch "[^"]+" not found$`)}},
	},
	{
		// Not for good: a Job that the CronJob lost track of, or one left by
		// an earlier CronJob of the same name, says the same and may never
		// finish.
		Name: "cronjob-manual-job",
		Text: "A Job of this CronJob was started by something else, as with kubectl create job --from. The CronJob says so until the Job has finished, and does not count it when it decides whether to start the next one. A Job that is still running after an hour is reported without this hint.",
		Match: Match{Kinds: events, Reasons: []string{"UnexpectedJob"}, Workloads: []string{"CronJob/*"},
			EventYoungerThan: forMinutes(60)},
	},
	{
		Name:  "karpenter-node-replaced",
		Text:  "Karpenter is taking this node away, as it does all day when it replaces nodes.",
		Match: Match{Kinds: events, Reasons: []string{"InstanceTerminating", "TerminationGracePeriodExpiring"}},
	},
	{
		Name:  "karpenter-drain-waiting",
		Text:  "Karpenter has been emptying this node for less than a quarter of an hour. Pods take their time to leave; a drain that goes on failing is reported without this hint.",
		Match: Match{Kinds: events, Reasons: []string{"FailedDraining", "DeletingNodeFailed"}, EventYoungerThan: forMinutes(15)},
	},
}

// KnownHints returns the hints jeblog has, in the order they are tried.
func KnownHints() []Hint { return hints }

// HintNamed reports whether one of the patterns takes the name of a hint.
// Like the other globs it does not mind the case.
func HintNamed(patterns []string, name string) bool {
	name = strings.ToLower(name)
	for _, p := range patterns {
		if ok, _ := path.Match(strings.ToLower(p), name); ok {
			return true
		}
	}
	return false
}
