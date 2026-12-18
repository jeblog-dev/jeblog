package watch

import (
	"sync"

	"k8s.io/apimachinery/pkg/util/resourceversion"
)

// progress keeps track of how far this replica has come with the events:
// up to which resource version every event has been through the handler,
// and whether the pipeline has settled what was made of them. What it
// arrives at is a resource version of which the replica can say: of every
// event as it stood at or before this version, and as I was sent it, the
// record has been dropped, or has a claim, or has been delivered.
//
// It relies on the informer handing events to its handler in the order in
// which it received them. A watch sends them in the order of their resource
// versions. A list does not, so nothing is concluded from the events of a
// list one by one: the first list counts as read when the handler has had
// all of it, and a later one when an event from after it arrives.
//
// Whatever it cannot tell makes it say less, never more: without the
// version of a list, with versions that cannot be compared or that went
// back, it says nothing at all.
type progress struct {
	mu sync.Mutex
	// lists counts the lists that were made, the pages of one counted once.
	lists int
	// started is set once the first list has been through the handler.
	started bool
	// top is the resource version of the last list, and behind is set for
	// as long as that list is not known to have been through the handler.
	top    string
	behind bool
	// reached is the resource version up to which every event has been
	// through the handler.
	reached string
	// unsettled counts the records handed to the pipeline and not settled.
	unsettled int
	// mark is what reached was when nothing was unsettled last.
	mark string
	// mute is set when something happened after which nothing can be said
	// for as long as this replica runs.
	mute bool
}

// wellFormed reports whether a resource version is one that can be compared.
func wellFormed(rv string) bool {
	_, err := resourceversion.CompareResourceVersion(rv, rv)
	return err == nil
}

// after reports whether resource version a is later than b. It is false
// when that cannot be told.
func after(a, b string) bool {
	c, err := resourceversion.CompareResourceVersion(a, b)
	return err == nil && c > 0
}

// listed notes that the events were listed as of a resource version. It is
// to be called before any of that list gets to the handler. silenced says
// why, when this is what makes the replica say nothing from here on.
func (p *progress) listed(rv string) (silenced string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.behind && rv == p.top {
		return "" // another page
	}
	p.lists++
	if !wellFormed(rv) {
		// Nothing said so far holds for what comes now.
		p.reached, p.mark = "", ""
	}
	if p.reached != "" && after(p.reached, rv) {
		// The versions went back, as after the store of the events was put
		// back or replaced. Events from before may still be on their way to
		// the handler, and cannot be told from those that come now.
		silenced = p.silence("the resource versions of the events went back")
	}
	p.top, p.behind = rv, true
	return silenced
}

// synced notes that the first list has been through the handler, and that
// the records of it have been handed to the pipeline.
func (p *progress) synced() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.started {
		return
	}
	p.started = true
	// With more lists than one, which of them the handler got is not known
	// here; an event from after the last one tells.
	if p.lists == 1 && wellFormed(p.top) {
		p.reached, p.behind = p.top, false
		p.settle()
	}
}

// begin notes that a record is about to be handed to the pipeline.
func (p *progress) begin() {
	p.mu.Lock()
	p.unsettled++
	p.mu.Unlock()
}

// settled notes that the pipeline has settled a record. silenced says why,
// when this is what makes the replica say nothing from here on.
func (p *progress) settled() (silenced string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.unsettled == 0 {
		// A record was settled that was never counted: the count is off.
		return p.silence("a record was settled that had not been counted")
	}
	p.unsettled--
	p.settle()
	return ""
}

// arrived notes that the handler is done with an event of a resource
// version, whether or not a record was made of it.
func (p *progress) arrived(rv string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.started || p.lists == 0 || p.mute {
		// Part of the first list, or a list was made that nobody told of.
		return
	}
	if p.behind {
		if !after(rv, p.top) {
			return
		}
		// From after the list, so the list has been through.
		p.behind = false
	}
	if p.reached == "" && wellFormed(rv) || after(rv, p.reached) {
		p.reached = rv
	}
	p.settle()
}

// settle moves the mark when nothing is unsettled. The caller holds the lock.
func (p *progress) settle() {
	if p.unsettled == 0 && !p.mute {
		p.mark = p.reached
	}
}

// silence makes the replica say nothing from here on. It returns why the
// first time, for somebody to be told. The caller holds the lock.
func (p *progress) silence(why string) string {
	if p.mute {
		why = ""
	}
	p.mute, p.reached, p.mark = true, "", ""
	return why
}

// settledUpTo returns the resource version up to which the events are
// settled, or "" when that cannot be said.
func (p *progress) settledUpTo() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.mark
}

// pending returns how many records are with the pipeline and not settled.
func (p *progress) pending() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unsettled
}
