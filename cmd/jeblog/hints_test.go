package main

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

func hintsConfig(t *testing.T, more string) *config.Config {
	t.Helper()
	cfg, err := config.Parse([]byte(`
cluster: test
listen: 127.0.0.1:0
routes:
  - name: all
    sinks: [stdout]
sinks:
  - name: stdout
    type: stdout
`+more), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// said is a warning about a CronJob with this reason and message.
func said(cronJob, reason, message string) *corev1.Event {
	ev := warning("batch/v1", "CronJob", cronJob)
	ev.Name, ev.UID = ev.Name+"-"+reason, ev.UID+types.UID("-"+reason)
	ev.Reason, ev.Message = reason, message
	ev.FirstTimestamp = ev.LastTimestamp
	return ev
}

func delivered(t *testing.T, cfg *config.Config, want int, events ...*corev1.Event) map[string]model.Record {
	t.Helper()
	client := newCluster()
	out := &syncBuffer{}
	_, stop := replica(t, cfg, client, out)
	for _, ev := range events {
		if _, err := client.CoreV1().Events("shop").Create(context.Background(), ev, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	awaitRecords(t, out, want)
	stop()
	by := map[string]model.Record{}
	for _, r := range out.records(t) {
		by[r.Reason] = r
	}
	return by
}

func cronJobEvents() []*corev1.Event {
	return []*corev1.Event{
		said("report", "UnexpectedJob", "Saw a job that the controller did not create or forgot: report-manual-x7"),
		said("report", "FailedDelete", `Deleted job: jobs.batch "report-29958632" not found`),
		said("report", "FailedCreate", "Error creating job: exceeded quota"),
	}
}

// What jeblog knows for noise is delivered with a hint that names it.
func TestKnownNoiseComesWithAHint(t *testing.T) {
	by := delivered(t, hintsConfig(t, ""), 3, cronJobEvents()...)
	if len(by) != 3 {
		t.Fatalf("delivered %d records, want 3: %+v", len(by), by)
	}
	for reason, want := range map[string]string{"UnexpectedJob": "cronjob-manual-job", "FailedDelete": "cronjob-job-gone"} {
		if h := by[reason].Hint; h == nil || h.Name != want || h.Text == "" {
			t.Errorf("%s: hint %+v, want %s", reason, h, want)
		}
	}
	if h := by["FailedCreate"].Hint; h != nil {
		t.Errorf("a Job that could not be made came with the hint %s", h.Name)
	}
}

func TestHintsCanBeTurnedOff(t *testing.T) {
	by := delivered(t, hintsConfig(t, "hints:\n  enabled: false\n"), 3, cronJobEvents()...)
	if len(by) != 3 {
		t.Fatalf("delivered %d records, want 3: %+v", len(by), by)
	}
	for reason, r := range by {
		if r.Hint != nil {
			t.Errorf("%s came with the hint %s", reason, r.Hint.Name)
		}
	}
}

// And it is dropped by the name of the hint, shown or not.
func TestKnownNoiseIsDroppedByItsHint(t *testing.T) {
	for _, more := range []string{
		"ignore:\n  - hints: [cronjob-*]\n",
		"ignore:\n  - hints: [cronjob-*]\nhints:\n  enabled: false\n",
	} {
		by := delivered(t, hintsConfig(t, more), 1, cronJobEvents()...)
		if _, ok := by["FailedCreate"]; !ok || len(by) != 1 {
			t.Errorf("delivered %+v, want only the Job that could not be made", by)
		}
	}
}
