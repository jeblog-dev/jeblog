package route

import (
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
		{"all conditions must hold", config.Match{Namespaces: []string{"shop"}, Reasons: []string{"OOMKilled"}}, crash("shop", "", "c", "Error"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Matches(tc.match, tc.rec); got != tc.want {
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
			if got := Matches(young, tc.rec); got != tc.want {
				t.Errorf("Matches = %v, want %v", got, tc.want)
			}
		})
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
