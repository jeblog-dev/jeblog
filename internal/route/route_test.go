package route

import (
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

func crash(ns, workload, container, reason string) *model.Record {
	return &model.Record{Kind: model.KindCrash, Namespace: ns, Workload: workload, Pod: "pod-1",
		Container: container, Reason: reason, Labels: map[string]string{"app": "checkout", "tier": "web"},
		Crash: &model.Crash{}}
}

func event(ns, reason, typ string) *model.Record {
	return &model.Record{Kind: model.KindEvent, Namespace: ns, Reason: reason,
		Event: &model.Event{Type: typ, Object: "Pod/pod-1"}}
}

func said(reason, message string) *model.Record {
	rec := event("shop", reason, "Warning")
	rec.Message = message
	return rec
}

func annotated(key, value string) *model.Record {
	rec := crash("shop", "Deployment/checkout", "c", "Error")
	rec.Annotations = map[string]string{key: value}
	return rec
}

func TestMatches(t *testing.T) {
	cases := []struct {
		name  string
		match config.Match
		rec   *model.Record
		want  bool
	}{
		{"empty matches all", config.Match{}, crash("a", "Deployment/x", "c", "Error"), true},
		{"kind", config.Match{Kinds: []string{"event"}}, crash("a", "", "c", "Error"), false},
		{"kind hit", config.Match{Kinds: []string{"event"}}, event("a", "BackOff", "Warning"), true},
		{"namespace glob", config.Match{Namespaces: []string{"team-*"}}, crash("team-a", "", "c", "Error"), true},
		{"namespace miss", config.Match{Namespaces: []string{"team-*"}}, crash("shop", "", "c", "Error"), false},
		{"exclude namespace", config.Match{ExcludeNamespaces: []string{"kube-*"}}, crash("kube-system", "", "c", "Error"), false},
		{"exclude namespace miss", config.Match{ExcludeNamespaces: []string{"kube-*"}}, crash("shop", "", "c", "Error"), true},
		{"workload exact", config.Match{Workloads: []string{"Deployment/checkout"}}, crash("shop", "Deployment/checkout", "c", "Error"), true},
		{"workload case", config.Match{Workloads: []string{"deployment/checkout"}}, crash("shop", "Deployment/checkout", "c", "Error"), true},
		{"workload any kind", config.Match{Workloads: []string{"*/checkout"}}, crash("shop", "StatefulSet/checkout", "c", "Error"), true},
		{"workload name glob", config.Match{Workloads: []string{"Job/backup-*"}}, crash("shop", "Job/backup-123", "c", "Error"), true},
		{"workload star stays in kind", config.Match{Workloads: []string{"*"}}, crash("shop", "Deployment/checkout", "c", "Error"), false},
		{"workload miss", config.Match{Workloads: []string{"Deployment/checkout"}}, crash("shop", "Deployment/cart", "c", "Error"), false},
		{"container", config.Match{Containers: []string{"app"}}, crash("shop", "", "sidecar", "Error"), false},
		{"reason case", config.Match{Reasons: []string{"oomkilled"}}, crash("shop", "", "c", "OOMKilled"), true},
		{"reason miss", config.Match{Reasons: []string{"OOMKilled"}}, crash("shop", "", "c", "Error"), false},
		{"event type on crash", config.Match{EventTypes: []string{"Warning"}}, crash("shop", "", "c", "Error"), false},
		{"event type", config.Match{EventTypes: []string{"Warning"}}, event("shop", "BackOff", "Warning"), true},
		{"event type miss", config.Match{EventTypes: []string{"Warning"}}, event("shop", "Pulled", "Normal"), false},
		{"labels", config.Match{Labels: map[string]string{"app": "checkout", "tier": "web"}}, crash("shop", "", "c", "Error"), true},
		{"labels miss", config.Match{Labels: map[string]string{"app": "cart"}}, crash("shop", "", "c", "Error"), false},
		{"labels on record without labels", config.Match{Labels: map[string]string{"app": "cart"}}, event("shop", "x", "Warning"), false},
		{"annotations", config.Match{Annotations: map[string]string{"example.com/team": "payments"}}, annotated("example.com/team", "payments"), true},
		{"annotations miss", config.Match{Annotations: map[string]string{"example.com/team": "payments"}}, annotated("example.com/team", "shop"), false},
		{"annotations on record without annotations", config.Match{Annotations: map[string]string{"example.com/team": "payments"}}, crash("shop", "", "c", "Error"), false},
		{"annotations are not labels", config.Match{Annotations: map[string]string{"app": "checkout"}}, crash("shop", "", "c", "Error"), false},
		{"message", config.Match{MessageContains: []string{"pull QPS exceeded"}}, said("Failed", `Failed to pull image "registry.example/shop/checkout:1.2": pull QPS exceeded`), true},
		{"message in any case", config.Match{MessageContains: []string{"PULL qps"}}, said("Failed", "Failed to pull image: pull QPS exceeded"), true},
		{"message, any of the parts", config.Match{MessageContains: []string{"no such host", "QPS exceeded"}}, said("Failed", "Failed to pull image: pull QPS exceeded"), true},
		{"message miss", config.Match{MessageContains: []string{"pull QPS exceeded"}}, said("Failed", "Failed to pull image: not found"), false},
		{"message on a record without one", config.Match{MessageContains: []string{"pull QPS exceeded"}}, event("shop", "Failed", "Warning"), false},
		{"message and reason", config.Match{Reasons: []string{"BackOff"}, MessageContains: []string{"pull QPS exceeded"}}, said("Failed", "Failed to pull image: pull QPS exceeded"), false},
		{"all conditions must hold", config.Match{Namespaces: []string{"shop"}, Reasons: []string{"OOMKilled"}}, crash("shop", "", "c", "Error"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(tc.match, tc.rec, time.UTC); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}
}

// A record about a pod that has just got to its node can be told from one
// about a pod that has been there for a while.
func TestMatchesPodYoungerThan(t *testing.T) {
	at := time.Date(2026, 12, 11, 17, 5, 0, 0, time.UTC)
	young := config.Match{Reasons: []string{"Unhealthy"}, PodYoungerThan: config.Duration(5 * time.Minute)}
	rec := func(reason string, since time.Time) *model.Record {
		r := event("kube-system", reason, "Warning")
		r.Time, r.PodSince = at, since
		return r
	}
	cases := []struct {
		name string
		rec  *model.Record
		want bool
	}{
		{"new pod", rec("Unhealthy", at.Add(-30*time.Second)), true},
		{"just under the limit", rec("Unhealthy", at.Add(-5*time.Minute+time.Second)), true},
		{"at the limit", rec("Unhealthy", at.Add(-5*time.Minute)), false},
		{"old pod", rec("Unhealthy", at.Add(-time.Hour)), false},
		{"event dated before the pod got its node", rec("Unhealthy", at.Add(time.Second)), true},
		{"age not known", rec("Unhealthy", time.Time{}), false},
		{"other conditions still count", rec("BackOff", at.Add(-30*time.Second)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(young, tc.rec, time.UTC); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}
}

// An event that comes now and then can be told from one that comes thick and
// fast.
func TestMatchesEventFewerThan(t *testing.T) {
	at := time.Date(2026, 12, 14, 9, 30, 0, 0, time.UTC)
	few := config.Match{
		Reasons:        []string{"FailedGetResourceMetric"},
		EventFewerThan: config.Frequency{Count: 4, Within: config.Duration(5 * time.Minute)},
	}
	rec := func(reason string, ago ...time.Duration) *model.Record {
		r := event("apps", reason, "Warning")
		r.Time = at
		for _, d := range ago {
			r.Event.Recent = append(r.Event.Recent, at.Add(-d))
		}
		return r
	}
	crashed := crash("apps", "Deployment/x", "c", "FailedGetResourceMetric")
	crashed.Time = at
	const m, s = time.Minute, time.Second
	cases := []struct {
		name string
		rec  *model.Record
		want bool
	}{
		{"once", rec("FailedGetResourceMetric", 0), true},
		{"nothing remembered", rec("FailedGetResourceMetric"), true},
		{"three times", rec("FailedGetResourceMetric", 30*s, 15*s, 0), true},
		{"four times", rec("FailedGetResourceMetric", 45*s, 30*s, 15*s, 0), false},
		{"more", rec("FailedGetResourceMetric", 4*m, 3*m, 2*m, m, 0), false},
		{"four times, one of them too long ago", rec("FailedGetResourceMetric", 5*m, 30*s, 15*s, 0), true},
		{"four times, over hours", rec("FailedGetResourceMetric", 50*m, 30*m, 10*m, 0), true},
		// What was seen of later occurrences does not count for this one.
		{"four times, one of them later", rec("FailedGetResourceMetric", 30*s, 15*s, 0, -15*s), true},
		{"another reason", rec("FailedScheduling", 0), false},
		{"a crash", crashed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(few, tc.rec, time.UTC); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}
}

// An event that has just begun can be told from one that keeps occurring.
func TestMatchesEventYoungerThan(t *testing.T) {
	at := time.Date(2026, 12, 11, 17, 31, 0, 0, time.UTC)
	young := config.Match{Reasons: []string{"FailedGetResourceMetric"}, EventYoungerThan: config.Duration(5 * time.Minute)}
	rec := func(reason string, first time.Time) *model.Record {
		r := event("apps", reason, "Warning")
		r.Time, r.Event.FirstSeen = at, first
		return r
	}
	undated := rec("FailedGetResourceMetric", time.Time{})
	crashed := crash("apps", "Deployment/x", "c", "FailedGetResourceMetric")
	crashed.Time = at
	cases := []struct {
		name string
		rec  *model.Record
		want bool
	}{
		{"first occurrence", rec("FailedGetResourceMetric", at), true},
		{"going on for a minute", rec("FailedGetResourceMetric", at.Add(-time.Minute)), true},
		{"just under the limit", rec("FailedGetResourceMetric", at.Add(-5*time.Minute+time.Second)), true},
		{"going on for five minutes", rec("FailedGetResourceMetric", at.Add(-5*time.Minute)), false},
		{"going on for an hour", rec("FailedGetResourceMetric", at.Add(-time.Hour)), false},
		{"no first occurrence known", undated, false},
		{"not an event", crashed, false},
		{"other conditions still count", rec("BackOff", at), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(young, tc.rec, time.UTC); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}
}

// Hours go by the time of the record in the time zone of the configuration.
func TestMatchesHours(t *testing.T) {
	warsaw, err := time.LoadLocation("Europe/Warsaw")
	if err != nil {
		t.Fatal(err)
	}
	hours := func(list ...string) []config.Hours {
		var out []config.Hours
		for _, s := range list {
			h, err := config.ParseHours(s)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, h)
		}
		return out
	}
	office := hours("Mon-Fri 09:00-17:00")
	// Thursday 2026-12-10, 16:30 UTC: half past five in the evening in Warsaw.
	evening := crash("shop", "Deployment/checkout", "app", "OOMKilled")
	evening.Time = time.Date(2026, 12, 10, 16, 30, 0, 0, time.UTC)
	// The same day at 11:00 UTC: noon in Warsaw.
	noon := crash("shop", "Deployment/checkout", "app", "OOMKilled")
	noon.Time = time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC)
	// Saturday noon.
	weekend := crash("shop", "Deployment/checkout", "app", "OOMKilled")
	weekend.Time = time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)

	cases := []struct {
		name  string
		match config.Match
		rec   *model.Record
		loc   *time.Location
		want  bool
	}{
		{"in office hours", config.Match{Hours: office}, noon, warsaw, true},
		{"after office hours", config.Match{Hours: office}, evening, warsaw, false},
		{"the same moment is in office hours in UTC", config.Match{Hours: office}, evening, time.UTC, true},
		{"weekend", config.Match{Hours: office}, weekend, warsaw, false},
		{"any of the hours", config.Match{Hours: hours("Mon-Fri 09:00-17:00", "Sat")}, weekend, warsaw, true},
		{"outside office hours", config.Match{ExcludeHours: office}, evening, warsaw, true},
		{"outside office hours, weekend", config.Match{ExcludeHours: office}, weekend, warsaw, true},
		{"not outside office hours", config.Match{ExcludeHours: office}, noon, warsaw, false},
		{"both", config.Match{Hours: hours("Mon-Fri"), ExcludeHours: office}, evening, warsaw, true},
		{"both, excluded", config.Match{Hours: hours("Mon-Fri"), ExcludeHours: office}, noon, warsaw, false},
		{"other conditions still count", config.Match{ExcludeHours: office, Reasons: []string{"Error"}}, evening, warsaw, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(tc.match, tc.rec, tc.loc); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
	}

	// The router reads the time zone from the configuration.
	r := New(&config.Config{Timezone: "Europe/Warsaw", Routes: []config.Route{
		{Name: "night", Match: config.Match{ExcludeHours: office}, Sinks: []string{"pager"}},
		{Name: "always", Sinks: []string{"chat"}},
	}})
	if got := r.Route(evening); len(got) != 2 || got[0].Route != "night" {
		t.Errorf("evening routes = %+v, want night and always", got)
	}
	if got := r.Route(noon); len(got) != 1 || got[0].Route != "always" {
		t.Errorf("noon routes = %+v, want always only", got)
	}
}

func TestRoute(t *testing.T) {
	r := New(&config.Config{
		Ignore: []config.Match{{Namespaces: []string{"kube-system"}, Kinds: []string{"event"}}},
		Routes: []config.Route{
			{Name: "all", Sinks: []string{"stdout"}},
			{Name: "checkout", Match: config.Match{Namespaces: []string{"shop"}, Workloads: []string{"Deployment/checkout"}}, Sinks: []string{"team"}, Stop: true},
			{Name: "shop", Match: config.Match{Namespaces: []string{"shop"}}, Sinks: []string{"shop"}},
			{Name: "events", Match: config.Match{Kinds: []string{"event"}}, Sinks: []string{"ops"}},
		},
	})
	names := func(ds []Decision) []string {
		var out []string
		for _, d := range ds {
			out = append(out, d.Route)
		}
		return out
	}

	got := names(r.Route(crash("shop", "Deployment/checkout", "app", "Error")))
	if want := []string{"all", "checkout"}; !reflect.DeepEqual(got, want) {
		t.Errorf("checkout crash: got %v, want %v (stop must end routing)", got, want)
	}
	got = names(r.Route(crash("shop", "Deployment/cart", "app", "Error")))
	if want := []string{"all", "shop"}; !reflect.DeepEqual(got, want) {
		t.Errorf("cart crash: got %v, want %v", got, want)
	}
	got = names(r.Route(event("shop", "BackOff", "Warning")))
	if want := []string{"all", "shop", "events"}; !reflect.DeepEqual(got, want) {
		t.Errorf("shop event: got %v, want %v", got, want)
	}

	if !r.Ignored(event("kube-system", "BackOff", "Warning")) {
		t.Error("kube-system events should be ignored")
	}
	if r.Ignored(crash("kube-system", "", "c", "Error")) {
		t.Error("kube-system crashes should not be ignored")
	}
}

// The example drops what the controller of CronJobs says where nothing is
// wrong, and only that.
func TestExampleDropsTheNoiseOfCronJobs(t *testing.T) {
	data, err := os.ReadFile("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(data, func(name string) (string, bool) { return "https://example.test/" + name, true })
	if err != nil {
		t.Fatal(err)
	}
	router := New(cfg)

	at := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	about := func(workload, reason, message string, going time.Duration) *model.Record {
		rec := said(reason, message)
		rec.Workload, rec.Event.Object = workload, workload
		rec.Time, rec.Event.FirstSeen = at, at.Add(-going)
		return rec
	}
	const forgot = "Saw a job that the controller did not create or forgot: report-manual-xyz"
	for _, c := range []struct {
		name string
		rec  *model.Record
		want bool
	}{
		{"a Job that was gone already", about("CronJob/report", "FailedDelete",
			`Deleted job: jobs.batch "report-29958632" not found`, 0), true},
		{"a Job that may not be deleted", about("CronJob/report", "FailedDelete",
			`Deleted job: jobs.batch "report-29958632" is forbidden: User "system:serviceaccount:kube-system:cronjob-controller" cannot delete resource "jobs" in API group "batch" in the namespace "shop"`, 0), false},
		{"a role that was not found", about("CronJob/report", "FailedDelete",
			`Deleted job: jobs.batch "report-29958632" is forbidden: User "system:kube-controller-manager" cannot delete resource "jobs" in API group "batch" in the namespace "shop": RBAC: clusterrole.rbac.authorization.k8s.io "system:controller:cronjob-controller" not found`, 0), false},
		{"a webhook whose service was not found", about("CronJob/report", "FailedDelete",
			`Deleted job: Internal error occurred: failed calling webhook "jobs.policy.example.com": failed to call webhook: Post "https://policy.kube-system.svc:443/validate?timeout=10s": service "policy" not found`, 0), false},
		{"a webhook that says not found", about("CronJob/report", "FailedDelete",
			`Deleted job: admission webhook "jobs.policy.example.com" denied the request: owner not found`, 0), false},
		{"the same words about something else", about("Job/report-29958632", "FailedDelete",
			`Deleted job: jobs.batch "report-29958632" not found`, 0), false},
		{"a Job started by hand", about("CronJob/report", "UnexpectedJob", forgot, 10*time.Minute), true},
		{"a Job nobody has finished in two hours", about("CronJob/report", "UnexpectedJob", forgot, 2*time.Hour), false},
		{"the same reason about something else", about("Workflow/report", "UnexpectedJob", forgot, 10*time.Minute), false},
		{"a Job that could not be made", about("CronJob/report", "FailedCreate",
			"Error creating job: quota exceeded", 0), false},
	} {
		if got := router.Ignored(c.rec); got != c.want {
			t.Errorf("%s: ignored = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestMatchesMessage(t *testing.T) {
	pattern := func(s string) config.Pattern {
		p, err := config.ParsePattern(s)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	rec := said("FailedDelete", `Deleted job: jobs.batch "report-1" not found`)
	for _, c := range []struct {
		name     string
		patterns []string
		want     bool
	}{
		{"the whole message", []string{`^Deleted job: jobs\.batch "[^"]+" not found$`}, true},
		{"a part of it", []string{`not found`}, true},
		{"one of several", []string{`forbidden`, `not found$`}, true},
		{"anchored where it does not begin", []string{`^not found`}, false},
		{"another case", []string{`deleted job`}, false},
		{"any case, when asked for", []string{`(?i)deleted job`}, true},
		{"none of them", []string{`forbidden`, `timed out`}, false},
	} {
		m := config.Match{}
		for _, p := range c.patterns {
			m.MessageMatches = append(m.MessageMatches, pattern(p))
		}
		if got := Matches(m, rec, time.UTC); got != c.want {
			t.Errorf("%s: matched = %v, want %v", c.name, got, c.want)
		}
	}
}

func hintsOn(t *testing.T, on bool) *Router {
	t.Helper()
	cfg := config.Default()
	cfg.Hints.Enabled = on
	return New(&cfg)
}

// unhealthy is a failed probe of a pod that got to its node so long ago,
// the probe having first failed so long ago.
func unhealthy(pod, probe time.Duration) *model.Record {
	at := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	rec := said("Unhealthy", "Readiness probe failed: connection refused")
	rec.Time, rec.PodSince, rec.Event.FirstSeen = at, at.Add(-pod), at.Add(-probe)
	return rec
}

func TestHint(t *testing.T) {
	gone := said("FailedDelete", `Deleted job: jobs.batch "report-29958632" not found`)
	gone.Workload, gone.Event.Object = "CronJob/report", "CronJob/report"
	crashed := crash("shop", "Deployment/checkout", "app", "Unhealthy")
	crashed.Time, crashed.PodSince = time.Now(), time.Now()

	for _, c := range []struct {
		name string
		rec  *model.Record
		want string
	}{
		{"a Job that was gone already", gone, "cronjob-job-gone"},
		{"a pod that has just started", unhealthy(time.Minute, time.Minute), "pod-starting"},
		{"a probe that has just begun to fail", unhealthy(time.Hour, time.Minute), "probe-failing-briefly"},
		{"a probe that goes on failing", unhealthy(time.Hour, time.Hour), ""},
		{"an event nothing is known about", said("BackOff", "Back-off restarting failed container"), ""},
		{"a crash, whatever its reason", crashed, ""},
	} {
		got := hintsOn(t, true).Hint(c.rec)
		switch {
		case c.want == "" && got != nil:
			t.Errorf("%s: hint %q, want none", c.name, got.Name)
		case c.want != "" && (got == nil || got.Name != c.want || got.Text == ""):
			t.Errorf("%s: hint %+v, want %s with its text", c.name, got, c.want)
		}
		if got := hintsOn(t, false).Hint(c.rec); got != nil {
			t.Errorf("%s: hint %q though hints are turned off", c.name, got.Name)
		}
	}
}

func TestMatchesHints(t *testing.T) {
	// Two hints are for a probe that fails in a pod that has just started.
	// A message shows the first; matching goes by either.
	young := unhealthy(time.Minute, time.Minute)
	for _, c := range []struct {
		name  string
		hints []string
		rec   *model.Record
		want  bool
	}{
		{"the hint a message shows", []string{"pod-starting"}, young, true},
		{"another hint that fits", []string{"probe-failing-briefly"}, young, true},
		{"a glob", []string{"probe-*"}, young, true},
		{"any case", []string{"Pod-Starting"}, young, true},
		{"a hint for something else", []string{"cronjob-*", "kubelet-starting"}, young, false},
		{"every hint, a record that has one", []string{"*"}, young, true},
		{"every hint, a record that has none", []string{"*"}, unhealthy(time.Hour, time.Hour), false},
		{"a hint that no longer fits", []string{"pod-starting"}, unhealthy(time.Hour, time.Minute), false},
	} {
		if got := Matches(config.Match{Hints: c.hints}, c.rec, time.UTC); got != c.want {
			t.Errorf("%s: matched = %v, want %v", c.name, got, c.want)
		}
	}
	// The other conditions of the entry still have to hold.
	if Matches(config.Match{Hints: []string{"*"}, Namespaces: []string{"batch"}}, young, time.UTC) {
		t.Error("a record of another namespace was matched by its hint alone")
	}
}

// A hint becomes an ignore entry when somebody writes its name, so what
// each of them takes is held here: for every hint the records it is for,
// and the nearest ones it must leave alone.
func TestEveryHintTakesWhatItSaysAndNoMore(t *testing.T) {
	at := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	// about is an event said so long after the pod got to its node, and so
	// long after it was first said.
	about := func(reason, message, object string, pod, first time.Duration) *model.Record {
		rec := said(reason, message)
		rec.Time, rec.Event.FirstSeen = at, at.Add(-first)
		if pod > 0 {
			rec.PodSince = at.Add(-pod)
		}
		if object != "" {
			rec.Workload, rec.Event.Object = object, object
		}
		return rec
	}
	// counted is an event that occurred n times in the last five minutes.
	counted := func(reason string, n int) *model.Record {
		rec := about(reason, "failed to get cpu utilization", "HorizontalPodAutoscaler/checkout", 0, time.Hour)
		for i := range n {
			rec.Event.Recent = append(rec.Event.Recent, at.Add(-time.Duration(n-1-i)*15*time.Second))
		}
		return rec
	}
	const gone = `Deleted job: jobs.batch "report-29958632" not found`
	old, young := time.Hour, time.Minute

	cases := map[string]struct{ takes, leaves []*model.Record }{
		"pod-starting": {
			takes: []*model.Record{
				about("Unhealthy", "", "", 4*time.Minute, old), about("FailedMount", "", "", young, old),
				about("NetworkNotReady", "", "", young, old), about("FailedCreatePodSandBox", "", "", young, old),
			},
			leaves: []*model.Record{
				about("Unhealthy", "", "", 6*time.Minute, 6*time.Minute), about("FailedMount", "", "", old, old),
				about("FailedMount", "", "", 0, old), about("BackOff", "", "", young, young),
			},
		},
		"pod-waiting-for-node": {
			takes:  []*model.Record{about("FailedScheduling", "", "", 4*time.Minute, young)},
			leaves: []*model.Record{about("FailedScheduling", "", "", 6*time.Minute, young), about("FailedScheduling", "", "", 0, young)},
		},
		"kubelet-starting": {
			takes:  []*model.Record{about("InvalidDiskCapacity", "", "Node/n1", 0, old)},
			leaves: []*model.Record{about("NodeNotReady", "", "Node/n1", 0, young)},
		},
		"image-pulls-held-back": {
			takes:  []*model.Record{about("Failed", "Failed to pull image: pull QPS exceeded", "", old, old)},
			leaves: []*model.Record{about("Failed", "Failed to pull image: manifest unknown", "", old, old), about("BackOff", "pull QPS exceeded", "", old, old)},
		},
		"node-leaving": {
			takes:  []*model.Record{about("NodeShutdown", "", "", old, old)},
			leaves: []*model.Record{about("FailedDaemonPod", "", "DaemonSet/agent", 0, old), about("NodeNotReady", "", "", old, old)},
		},
		"daemon-pod-failed": {
			takes:  []*model.Record{about("FailedDaemonPod", "", "DaemonSet/agent", 0, old)},
			leaves: []*model.Record{about("FailedCreate", "", "DaemonSet/agent", 0, old), about("NodeShutdown", "", "", old, old)},
		},
		"probe-failing-briefly": {
			takes:  []*model.Record{about("Unhealthy", "", "", old, 4*time.Minute)},
			leaves: []*model.Record{about("Unhealthy", "", "", old, 6*time.Minute), about("BackOff", "", "", old, young)},
		},
		"autoscaler-without-metrics": {
			takes:  []*model.Record{counted("FailedGetResourceMetric", 11), counted("FailedComputeMetricsReplicas", 1)},
			leaves: []*model.Record{counted("FailedGetResourceMetric", 12), counted("FailedComputeMetricsReplicas", 12), counted("FailedGetScale", 1)},
		},
		"cronjob-job-gone": {
			takes: []*model.Record{about("FailedDelete", gone, "CronJob/report", 0, old)},
			leaves: []*model.Record{
				about("FailedDelete", gone, "Job/report-1", 0, old),
				about("FailedDelete", gone, "", 0, old),
				about("FailedDelete", `Deleted job: Internal error occurred: failed calling webhook "policy.example.com": service "policy" not found`, "CronJob/report", 0, old),
				about("FailedDelete", `Deleted job: jobs.batch "report-1" is forbidden: RBAC: clusterrole.rbac.authorization.k8s.io "edit" not found`, "CronJob/report", 0, old),
				about("FailedCreate", gone, "CronJob/report", 0, old),
			},
		},
		"cronjob-manual-job": {
			takes: []*model.Record{about("UnexpectedJob", "", "CronJob/report", 0, 59*time.Minute)},
			leaves: []*model.Record{
				about("UnexpectedJob", "", "CronJob/report", 0, 61*time.Minute),
				about("UnexpectedJob", "", "Job/report-1", 0, young),
			},
		},
		"karpenter-node-replaced": {
			takes:  []*model.Record{about("InstanceTerminating", "", "Node/n1", 0, old), about("TerminationGracePeriodExpiring", "", "Node/n1", 0, old)},
			leaves: []*model.Record{about("FailedDraining", "", "Node/n1", 0, old)},
		},
		"karpenter-drain-waiting": {
			takes:  []*model.Record{about("FailedDraining", "", "Node/n1", 0, 14*time.Minute), about("DeletingNodeFailed", "", "Node/n1", 0, young)},
			leaves: []*model.Record{about("FailedDraining", "", "Node/n1", 0, 16*time.Minute), about("DeletingNodeFailed", "", "Node/n1", 0, old)},
		},
	}

	for _, hint := range config.KnownHints() {
		c, ok := cases[hint.Name]
		if !ok || len(c.takes) == 0 || len(c.leaves) == 0 {
			t.Errorf("hint %s: nothing here says what it takes and what it leaves", hint.Name)
			continue
		}
		named := config.Match{Hints: []string{hint.Name}}
		for i, rec := range c.takes {
			if !Matches(named, rec, time.UTC) {
				t.Errorf("hint %s does not take record %d that it is for: %s %q", hint.Name, i, rec.Reason, rec.Message)
			}
			// As a crash, the same is nobody's noise.
			crashed := *rec
			crashed.Kind, crashed.Event, crashed.Crash = model.KindCrash, nil, &model.Crash{}
			if Matches(named, &crashed, time.UTC) {
				t.Errorf("hint %s takes a crash", hint.Name)
			}
		}
		for i, rec := range c.leaves {
			if Matches(named, rec, time.UTC) {
				t.Errorf("hint %s takes record %d that it must leave alone: %s %q", hint.Name, i, rec.Reason, rec.Message)
			}
		}
	}
	if len(cases) != len(config.KnownHints()) {
		t.Errorf("%d hints are described here, and there are %d", len(cases), len(config.KnownHints()))
	}
}
