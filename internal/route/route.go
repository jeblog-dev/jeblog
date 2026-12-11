// Package route decides which sinks a record goes to.
package route

import (
	"path"
	"strings"
	"time"

	"github.com/jeblog-dev/jeblog/internal/config"
	"github.com/jeblog-dev/jeblog/internal/model"
)

// Decision is a route that matched a record.
type Decision struct {
	Route    string
	Sinks    []string
	Throttle time.Duration
}

// Router evaluates the configured routes. It is safe for concurrent use.
type Router struct {
	ignore []config.Match
	routes []config.Route
}

// New returns a router for a validated configuration.
func New(cfg *config.Config) *Router {
	return &Router{ignore: cfg.Ignore, routes: cfg.Routes}
}

// Ignored reports whether the record matches one of the ignore entries.
func (r *Router) Ignored(rec *model.Record) bool {
	for _, m := range r.ignore {
		if Matches(m, rec) {
			return true
		}
	}
	return false
}

// Route returns the routes that match the record, in configuration order,
// stopping after a route that has stop set.
func (r *Router) Route(rec *model.Record) []Decision {
	var out []Decision
	for _, rt := range r.routes {
		if !Matches(rt.Match, rec) {
			continue
		}
		out = append(out, Decision{Route: rt.Name, Sinks: rt.Sinks, Throttle: rt.Throttle.D()})
		if rt.Stop {
			break
		}
	}
	return out
}

// Matches reports whether the record satisfies every condition that is set.
func Matches(m config.Match, rec *model.Record) bool {
	if len(m.Kinds) > 0 && !equalsAny(m.Kinds, string(rec.Kind)) {
		return false
	}
	if len(m.Namespaces) > 0 && !globAny(m.Namespaces, rec.Namespace) {
		return false
	}
	if globAny(m.ExcludeNamespaces, rec.Namespace) {
		return false
	}
	if len(m.Workloads) > 0 && !globAny(m.Workloads, rec.Workload) {
		return false
	}
	if len(m.Pods) > 0 && !globAny(m.Pods, rec.Pod) {
		return false
	}
	if len(m.Containers) > 0 && !globAny(m.Containers, rec.Container) {
		return false
	}
	if len(m.Reasons) > 0 && !globAny(m.Reasons, rec.Reason) {
		return false
	}
	if len(m.EventTypes) > 0 {
		if rec.Event == nil || !equalsAny(m.EventTypes, rec.Event.Type) {
			return false
		}
	}
	for k, v := range m.Labels {
		if got, ok := rec.Labels[k]; !ok || got != v {
			return false
		}
	}
	if limit := m.PodYoungerThan.D(); limit > 0 {
		// The age is taken at the time of the record, not now, so that every
		// replica decides the same and a record that waited is not judged by
		// its wait.
		if rec.PodSince.IsZero() || rec.Time.Sub(rec.PodSince) >= limit {
			return false
		}
	}
	return true
}

func equalsAny(list []string, v string) bool {
	for _, s := range list {
		if strings.EqualFold(s, v) {
			return true
		}
	}
	return false
}

// globAny matches case-insensitively, so that "deployment/checkout" and
// "Deployment/checkout" are the same workload and "oomkilled" finds OOMKilled.
func globAny(patterns []string, v string) bool {
	v = strings.ToLower(v)
	for _, p := range patterns {
		if ok, _ := path.Match(strings.ToLower(p), v); ok {
			return true
		}
	}
	return false
}
