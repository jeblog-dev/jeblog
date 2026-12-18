package watch

import "testing"

func said(t *testing.T, p *progress, want string) {
	t.Helper()
	if got := p.settledUpTo(); got != want {
		t.Fatalf("settled up to %q, want %q", got, want)
	}
}

func TestProgress(t *testing.T) {
	var p progress
	// The first list, in the order of its keys.
	p.listed("100")
	p.listed("100") // its second page
	p.arrived("90")
	p.arrived("40")
	said(t, &p, "")
	p.begin()
	p.synced()
	said(t, &p, "") // a record of the list is not settled
	p.settled()
	said(t, &p, "100")

	// The watch.
	p.begin()
	p.arrived("110")
	p.arrived("120")
	said(t, &p, "100")
	p.settled()
	said(t, &p, "120")
	// Settled before the handler is done with the event.
	p.begin()
	p.settled()
	said(t, &p, "120")
	p.arrived("130")
	said(t, &p, "130")
	// Nothing moves it back.
	p.arrived("125")
	said(t, &p, "130")

	// The watch broke and the events are listed again: what changed comes
	// in the order of the keys, and something from before may be on its way.
	p.listed("600")
	p.arrived("140")
	p.arrived("500")
	p.arrived("550")
	p.arrived("300")
	p.arrived("600")
	said(t, &p, "130")
	p.synced() // only the first list is told this way
	said(t, &p, "130")
	p.arrived("601")
	said(t, &p, "601")

	// Versions that say nothing.
	p.arrived("")
	p.arrived("abc")
	p.arrived("0")
	said(t, &p, "601")
}

// When the versions go back, the store of the events was put back or
// replaced. An event from before may still be on its way to the handler,
// and would be taken for one from after the list; so nothing is said any
// more.
func TestProgressSaysNothingOnceTheVersionsWentBack(t *testing.T) {
	var p progress
	if why := p.listed("1000"); why != "" {
		t.Errorf("the first list silenced it: %s", why)
	}
	p.synced()
	said(t, &p, "1000")
	if why := p.listed("50"); why == "" {
		t.Error("it did not say why it says nothing any more")
	}
	said(t, &p, "")
	p.arrived("1010") // from before, late
	said(t, &p, "")
	p.begin()
	p.arrived("51")
	p.settled()
	p.arrived("52")
	// The reason is given once, for somebody to be told once.
	if why := p.listed("40"); why != "" {
		t.Errorf("it gave its reason again: %s", why)
	}
	p.arrived("61")
	said(t, &p, "")
}

// A record that is settled without having been counted puts the count off.
func TestProgressSaysNothingOnceTheCountIsOff(t *testing.T) {
	var p progress
	p.listed("100")
	p.synced()
	if why := p.settled(); why == "" {
		t.Error("it did not say why it says nothing any more")
	}
	said(t, &p, "")
	// What is counted stays a count of records.
	if n := p.pending(); n != 0 {
		t.Errorf("%d records are counted as unsettled, want none", n)
	}
	p.begin()
	p.arrived("110")
	said(t, &p, "")
	if n := p.pending(); n != 1 {
		t.Errorf("%d records are counted as unsettled, want the one that is", n)
	}
	if why := p.settled(); why != "" {
		t.Errorf("a record that was counted silenced it: %s", why)
	}
	p.arrived("120")
	said(t, &p, "")
}

// Whatever is not known makes it say nothing.
func TestProgressSaysNothingWhenItCannotTell(t *testing.T) {
	t.Run("nobody told of the list", func(t *testing.T) {
		var p progress
		p.arrived("40")
		p.synced()
		p.arrived("50")
		said(t, &p, "")
	})
	t.Run("before the first list is through", func(t *testing.T) {
		var p progress
		p.listed("100")
		p.arrived("101")
		said(t, &p, "")
	})
	t.Run("the first list was made twice", func(t *testing.T) {
		var p progress
		p.listed("100")
		p.listed("105")
		p.synced()
		said(t, &p, "")
		p.arrived("103")
		said(t, &p, "")
		p.arrived("106")
		said(t, &p, "106")
	})
	t.Run("versions that are no numbers", func(t *testing.T) {
		var p progress
		p.listed("abc")
		p.synced()
		p.arrived("abd")
		p.arrived("5")
		said(t, &p, "")
	})
	t.Run("a list without a version after a good one", func(t *testing.T) {
		var p progress
		p.listed("100")
		p.synced()
		said(t, &p, "100")
		p.listed("")
		said(t, &p, "")
		p.arrived("200")
		said(t, &p, "")
	})
	t.Run("a record that is never settled", func(t *testing.T) {
		var p progress
		p.listed("100")
		p.synced()
		p.begin()
		p.begin()
		p.arrived("110")
		p.settled()
		p.arrived("120")
		said(t, &p, "100")
		if p.pending() != 1 {
			t.Fatalf("%d records pending, want one", p.pending())
		}
	})
}
