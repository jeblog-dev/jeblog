// Package route decides which sinks a record goes to.
package route

import (
	"path"
	"slices"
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
	loc    *time.Location
	hints  bool
}

// New returns a router for a validated configuration.
func New(cfg *config.Config) *Router {
	return &Router{ignore: cfg.Ignore, routes: cfg.Routes, loc: cfg.Location(), hints: cfg.Hints.Enabled}
}

// Hint returns what there is to say about the record when it is of a kind
// that is usually nothing to act on: the first hint that fits. It returns
// nil when there is none or hints are turned off.
func (r *Router) Hint(rec *model.Record) *model.Hint {
	if !r.hints {
		return nil
	}
	for _, h := range config.KnownHints() {
		if Matches(h.Match, rec, r.loc) {
			return &model.Hint{Name: h.Name, Text: h.Text}
		}
	}
	return nil
}

// Ignored reports whether the record matches one of the ignore entries.
func (r *Router) Ignored(rec *model.Record) bool {
	for _, m := range r.ignore {
		if Matches(m, rec, r.loc) {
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
		if !Matches(rt.Match, rec, r.loc) {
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
// Hours are read in loc.
func Matches(m config.Match, rec *model.Record, loc *time.Location) bool {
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
	if len(m.MessageContains) > 0 && !containsAny(m.MessageContains, rec.Message) {
		return false
	}
	if len(m.MessageMatches) > 0 && !slices.ContainsFunc(m.MessageMatches, func(p config.Pattern) bool { return p.Found(rec.Message) }) {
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
	for k, v := range m.Annotations {
		if got, ok := rec.Annotations[k]; !ok || got != v {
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
	if limit := m.EventYoungerThan.D(); limit > 0 {
		// Only an event has a first occurrence, and one that does not say
		// when it was is not taken for new.
		if rec.Event == nil || rec.Event.FirstSeen.IsZero() || rec.Time.Sub(rec.Event.FirstSeen) >= limit {
			return false
		}
	}
	if f := m.EventFewerThan; f.Count > 0 {
		// Counted back from the time of the record, like the ages above.
		if rec.Event == nil || rec.Event.Occurred(rec.Time, f.Within.D()) >= f.Count {
			return false
		}
	}
	if len(m.Hints) > 0 && !hinted(m.Hints, rec, loc) {
		return false
	}
	if len(m.Hours)+len(m.ExcludeHours) > 0 {
		// The time of the record, like the age of the pod above: what
		// happened at night is a night-time record, whenever it is delivered.
		at := rec.Time.In(loc)
		if len(m.Hours) > 0 && !during(m.Hours, at) {
			return false
		}
		if during(m.ExcludeHours, at) {
			return false
		}
	}
	return true
}

// hinted reports whether one of the hints that the patterns name is for the
// record. Every hint counts, not only the one a message would show.
func hinted(patterns []string, rec *model.Record, loc *time.Location) bool {
	for _, h := range config.KnownHints() {
		if config.HintNamed(patterns, h.Name) && Matches(h.Match, rec, loc) {
			return true
		}
	}
	return false
}

func during(hours []config.Hours, at time.Time) bool {
	for _, h := range hours {
		if h.Contains(at) {
			return true
		}
	}
	return false
}

// containsAny reports whether v has one of the parts in it, in any case.
func containsAny(parts []string, v string) bool {
	v = strings.ToLower(v)
	for _, p := range parts {
		if strings.Contains(v, strings.ToLower(p)) {
			return true
		}
	}
	return false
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
