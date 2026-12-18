package tests

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// ---------------------------------------------------------------------------
// helpers (all prefixed gaps)
//
// Every accumulator test lets the accumulator's own threshold timer close each
// batch, and polls
// GetCurrentCallbacks to know where the cursor is before ending the sequence
// with FlushSeq. Marker identities are gated on a state nobody sets, so they
// are visible to GetCurrentCallbacks but never fire. Distinct marker counts
// per node tell the nodes apart.
//
// gapsAccumThr is deliberately long. The timer is reset by every code pushed to
// accum, so a chord only splits if the collectors stall for a whole threshold
// between two of its codes; FlushAccum can't replace the timer because there is
// no way to know from outside that every code of a burst has reached accum.
// Batch progress is always observed by polling, never by sleeping, except where
// a batch is unobservable (noted at the site).
// ---------------------------------------------------------------------------

type (
	gapsTP   = classify.TrustedProcesser[string, string]
	gapsID   = classify.Identity[string, string]
	gapsTrie = classify.Trie[string, string]
	gapsC    = classify.Classifier[string, string]
)

const (
	gapsWait     = 5 * time.Second // upper bound on any expected event
	gapsQuiet    = 150 * time.Millisecond
	gapsAccumThr = 200 * time.Millisecond
	gapsNever    = "gaps-never-set"
)

func gapsRoot() *gapsTrie { return trie.New[string, []gapsID]() }

func gapsPath(n *gapsTrie, keys ...string) *gapsTrie {
	for _, k := range keys {
		child, ok := n.GetChild(k)
		if !ok {
			n.SetChild(k)
			child, _ = n.GetChild(k)
		}
		n = child
	}
	return n
}

func gapsChord(n *gapsTrie, keys ...string) *gapsTrie {
	set := trie.SetOf(keys...)
	if child, ok := n.GetChord(set); ok {
		return child
	}
	n.SetChord(set)
	child, _ := n.GetChord(set)
	return child
}

// accumulator on, threshold-closed batches; the sequence only ends on FlushSeq
// unless seqThr is short
func gapsConf(workers int, seqThr time.Duration) classify.ClassifierSettings {
	return classify.ClassifierSettings{
		Workers:     workers,
		Processor:   classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: seqThr},
		Accumulator: classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: gapsAccumThr},
	}
}

func gapsStart(t *testing.T, root *gapsTrie, conf classify.ClassifierSettings, bind func(c *gapsC)) *gapsC {
	t.Helper()
	c := classify.With(root, conf)
	if bind != nil {
		bind(c)
	}
	c.Start()
	t.Cleanup(func() {
		select {
		case <-c.Stop():
		case <-time.After(gapsWait):
			t.Errorf("Stop(): done not closed within %v", gapsWait)
		}
	})
	return c
}

func gapsBind(t *testing.T, c *gapsC, n *gapsTrie, ids ...gapsID) {
	t.Helper()
	for _, id := range ids {
		if err := c.Bind(n, id); err != nil {
			t.Fatalf("Bind: %v", err)
		}
	}
}

func gapsBindFailed(t *testing.T, c *gapsC, ids ...gapsID) {
	t.Helper()
	for _, id := range ids {
		if err := c.BindFailed(id); err != nil {
			t.Fatalf("BindFailed: %v", err)
		}
	}
}

func gapsMarker() gapsID {
	return gapsID{OnStates: []string{gapsNever}, Callback: func(*gapsTP) {}}
}

func gapsMarkers(n int) []gapsID {
	ids := make([]gapsID, n)
	for i := range ids {
		ids[i] = gapsMarker()
	}
	return ids
}

func gapsSignal(ch chan<- string, name string, states ...string) gapsID {
	return gapsID{OnStates: states, Callback: func(*gapsTP) {
		select {
		case ch <- name:
		default:
		}
	}}
}

func gapsSend(t *testing.T, c *gapsC, codes ...string) {
	t.Helper()
	for _, code := range codes {
		if err := c.Send(code); err != nil {
			t.Fatalf("Send(%q): %v", code, err)
		}
	}
}

// poll until GetCurrentCallbacks reports n callbacks; false on timeout
func gapsAwait(c *gapsC, n int) bool {
	deadline := time.Now().Add(gapsWait)
	for len(c.GetCurrentCallbacks()) != n {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
	return true
}

// poll until GetCurrentCallbacks reports anything other than old (the batch
// was processed) and return it; old again on timeout
func gapsAwaitChange(c *gapsC, old int) int {
	deadline := time.Now().Add(gapsWait)
	for {
		got := len(c.GetCurrentCallbacks())
		if got != old || time.Now().After(deadline) {
			return got
		}
		time.Sleep(time.Millisecond)
	}
}

func gapsMustAwait(t *testing.T, c *gapsC, n int, what string) {
	t.Helper()
	if !gapsAwait(c, n) {
		t.Fatalf("%s: GetCurrentCallbacks has %d callbacks, want %d (after %v)",
			what, len(c.GetCurrentCallbacks()), n, gapsWait)
	}
}

// collect exactly the wanted names (any order), then check nothing else fires
func gapsExpect(t *testing.T, ch <-chan string, what string, want ...string) {
	t.Helper()
	var got []string
	timeout := time.After(gapsWait)
	for len(got) < len(want) {
		select {
		case s := <-ch:
			got = append(got, s)
		case <-timeout:
			t.Fatalf("%s: fired %v within %v, want %v", what, got, gapsWait, want)
		}
	}
	select {
	case s := <-ch:
		got = append(got, s)
	case <-time.After(gapsQuiet):
	}
	slices.Sort(got)
	w := slices.Clone(want)
	slices.Sort(w)
	if !slices.Equal(got, w) {
		t.Fatalf("%s: fired %v, want %v", what, got, w)
	}
}

func gapsWorkers(t *testing.T, f func(t *testing.T, workers int)) {
	for _, w := range []int{1, 4} {
		t.Run(fmt.Sprintf("Workers=%d", w), func(t *testing.T) {
			t.Parallel()
			f(t, w)
		})
	}
}

// ---------------------------------------------------------------------------
// (1) accumulator with Workers > 1
//
// CLAUDE.md: with an accumulator the code goes to accum "so codes can later be
// grouped into a chord"; the pending/sort-at-end path (and its "no progress
// partway through a sequence" rule) is only the "Otherwise" branch. So with an
// accumulator and Workers > 1, chords must match whatever order the collectors
// deliver their codes in, and the cursor moves at every accumulate batch.
// ---------------------------------------------------------------------------

func TestGapsAccumMultiWorkerChordMatches(t *testing.T) {
	t.Parallel()
	root := gapsRoot()
	chord := gapsChord(root, "a", "b", "c", "d", "e", "f")
	fired := make(chan string, 8)
	c := gapsStart(t, root, gapsConf(8, time.Hour), func(c *gapsC) {
		gapsBind(t, c, chord, gapsSignal(fired, "chord"))
		gapsBindFailed(t, c, gapsSignal(fired, "failed"))
	})
	orders := [][]string{
		{"a", "b", "c", "d", "e", "f"},
		{"f", "e", "d", "c", "b", "a"},
		{"c", "a", "f", "b", "e", "d"},
	}
	for round := range 6 {
		gapsSend(t, c, orders[round%len(orders)]...)
		if !gapsAwait(c, 1) {
			t.Fatalf("BUG: round %d: chord {a..f} through the accumulator with 8 workers did not land "+
				"(GetCurrentCallbacks %d, want 1): codes reordered by collectors must still form the same set",
				round, len(c.GetCurrentCallbacks()))
		}
		c.FlushSeq()
		gapsExpect(t, fired, fmt.Sprintf("round %d", round), "chord")
	}
}

func TestGapsAccumMultiWorkerChordThenOrderedAndChord(t *testing.T) {
	t.Parallel()
	root := gapsRoot()
	ab := gapsChord(root, "a", "b")
	x := gapsPath(ab, "x")
	cd := gapsChord(x, "c", "d")
	fired := make(chan string, 8)
	c := gapsStart(t, root, gapsConf(4, time.Hour), func(c *gapsC) {
		gapsBind(t, c, ab, gapsMarkers(2)...)
		gapsBind(t, c, x, gapsMarkers(3)...)
		gapsBind(t, c, cd, gapsSignal(fired, "cd"))
		gapsBindFailed(t, c, gapsSignal(fired, "failed"))
	})
	for round := range 2 {
		what := fmt.Sprintf("round %d", round)
		// progress is visible mid-sequence: the accumulator path moves the
		// cursor at each batch, even with Workers > 1
		gapsSend(t, c, "b", "a")
		gapsMustAwait(t, c, 2, what+": at {a,b}")
		gapsSend(t, c, "x")
		gapsMustAwait(t, c, 3, what+": at {a,b}/x")
		gapsSend(t, c, "d", "c")
		gapsMustAwait(t, c, 1, what+": at {a,b}/x/{c,d}")
		c.FlushSeq()
		gapsExpect(t, fired, what, "cd")
	}
}

// ordered keys sent one batch at a time through the accumulator, several workers
func TestGapsAccumMultiWorkerOrderedSingleKeyBatches(t *testing.T) {
	t.Parallel()
	root := gapsRoot()
	a := gapsPath(root, "a")
	ab := gapsPath(root, "a", "b")
	abc := gapsPath(root, "a", "b", "c")
	fired := make(chan string, 8)
	c := gapsStart(t, root, gapsConf(4, time.Hour), func(c *gapsC) {
		gapsBind(t, c, a, gapsMarkers(1)...)
		gapsBind(t, c, ab, gapsMarkers(2)...)
		gapsBind(t, c, abc, append(gapsMarkers(2), gapsSignal(fired, "abc"))...)
		gapsBindFailed(t, c, gapsSignal(fired, "failed"))
	})
	for i, code := range []string{"a", "b", "c"} {
		gapsSend(t, c, code)
		gapsMustAwait(t, c, i+1, "after "+code)
	}
	c.FlushSeq()
	gapsExpect(t, fired, "a,b,c", "abc")
}

// ---------------------------------------------------------------------------
// (2) chord dead ends
//
// CLAUDE.md: "A code or chord that hits a dead end is tried again from root.
// If root doesn't have it either, cur becomes nil".
// ---------------------------------------------------------------------------

func TestGapsChordDeadEndRetriedFromRoot(t *testing.T) {
	t.Parallel()
	gapsWorkers(t, func(t *testing.T, workers int) {
		root := gapsRoot()
		ab := gapsChord(root, "a", "b")
		x := gapsPath(ab, "x")
		cd := gapsChord(root, "c", "d")
		fired := make(chan string, 8)
		c := gapsStart(t, root, gapsConf(workers, time.Hour), func(c *gapsC) {
			// root's marker makes a nil cursor (read as root) visible as 1
			gapsBind(t, c, root, gapsMarkers(1)...)
			gapsBind(t, c, ab, gapsMarkers(2)...)
			gapsBind(t, c, x, gapsSignal(fired, "x"))
			gapsBind(t, c, cd, append(gapsMarkers(2), gapsSignal(fired, "cd"))...)
			gapsBindFailed(t, c, gapsSignal(fired, "failed"))
		})
		gapsSend(t, c, "a", "b")
		gapsMustAwait(t, c, 2, "after {a,b}")
		gapsSend(t, c, "c", "d")
		got := gapsAwaitChange(c, 2)
		if got != 3 {
			t.Errorf("BUG: {c,d} dead-ends at {a,b} but exists at root, so it should be retried from root "+
				"and land on {c,d} (3 callbacks); GetCurrentCallbacks has %d (1 = nil cursor read as root): "+
				"the accumulate batch in lib/classify/worker.go:305-307 does validate().cur.GetChord(ev) "+
				"with no retry from root", got)
		}
		c.FlushSeq()
		var res string
		select {
		case res = <-fired:
		case <-time.After(gapsWait):
			t.Fatalf("nothing fired within %v of FlushSeq", gapsWait)
		}
		if res != "cd" {
			t.Errorf("BUG: sequence {a,b},{c,d} fired %q, want \"cd\" ({c,d} should be retried from root; "+
				"lib/classify/worker.go:305-307 leaves cur nil instead)", res)
		}
	})
}

// a chord that is nowhere in the trie leaves the sequence on a dead path, so
// the failed list fires once when it ends, and the next sequence starts fresh
func TestGapsChordDeadEndEverywhereFiresFailedOnce(t *testing.T) {
	t.Parallel()
	gapsWorkers(t, func(t *testing.T, workers int) {
		for _, tc := range []struct {
			name   string
			prefix bool // send {a,b} first, so the dead end is mid-path
		}{{"from-root", false}, {"mid-path", true}} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				root := gapsRoot()
				ab := gapsChord(root, "a", "b")
				x := gapsPath(ab, "x")
				fired := make(chan string, 8)
				c := gapsStart(t, root, gapsConf(workers, time.Hour), func(c *gapsC) {
					gapsBind(t, c, root, gapsMarkers(1)...)
					gapsBind(t, c, ab, gapsMarkers(2)...)
					gapsBind(t, c, x, gapsSignal(fired, "x"))
					gapsBindFailed(t, c, gapsSignal(fired, "failed"))
				})
				gapsMustAwait(t, c, 1, "at start")
				if tc.prefix {
					gapsSend(t, c, "a", "b")
					gapsMustAwait(t, c, 2, "after {a,b}")
				}
				// {p,q} then {r,s}: both dead everywhere, still one sequence
				gapsSend(t, c, "p", "q")
				if tc.prefix {
					gapsMustAwait(t, c, 1, "after {p,q} (nil cursor read as root)")
				} else {
					// a nil cursor reads as root, so this batch is unobservable;
					// wait well past the accumulate threshold so {p,q} and {r,s}
					// are separate batches. A stall that merges them only weakens
					// the test (still one dead sequence), it can't fail it falsely.
					time.Sleep(3 * gapsAccumThr)
				}
				gapsSend(t, c, "r", "s")
				// unobservable too (nil -> nil); same reasoning
				time.Sleep(3 * gapsAccumThr)
				c.FlushSeq()
				gapsExpect(t, fired, "dead chords", "failed")

				// next sequence starts from root
				gapsSend(t, c, "b", "a")
				gapsMustAwait(t, c, 2, "next sequence {a,b}")
				gapsSend(t, c, "x")
				gapsMustAwait(t, c, 1, "next sequence x")
				c.FlushSeq()
				gapsExpect(t, fired, "next sequence", "x")
			})
		}
	})
}

// ---------------------------------------------------------------------------
// (3) ordered (1-key batch) then chord, through the accumulator
// ---------------------------------------------------------------------------

func TestGapsOrderedThenChord(t *testing.T) {
	t.Parallel()
	root := gapsRoot()
	a := gapsPath(root, "a")
	bc := gapsChord(a, "b", "c")
	fired := make(chan string, 8)
	c := gapsStart(t, root, gapsConf(1, time.Hour), func(c *gapsC) {
		gapsBind(t, c, root, gapsMarkers(1)...)
		gapsBind(t, c, a, gapsMarkers(2)...)
		gapsBind(t, c, bc, append(gapsMarkers(2), gapsSignal(fired, "bc"))...)
		gapsBindFailed(t, c, gapsSignal(fired, "failed"))
	})
	gapsSend(t, c, "a")
	gapsMustAwait(t, c, 2, "after a")
	gapsSend(t, c, "c", "b")
	gapsMustAwait(t, c, 3, "after {b,c}")
	c.FlushSeq()
	gapsExpect(t, fired, "a,{b,c}", "bc")
	gapsMustAwait(t, c, 1, "back at root")

	// a then a lone b is not the chord {b,c}: dead path, failed fires
	gapsSend(t, c, "a")
	gapsMustAwait(t, c, 2, "after a")
	gapsSend(t, c, "b")
	gapsMustAwait(t, c, 1, "after lone b (nil cursor read as root)")
	c.FlushSeq()
	gapsExpect(t, fired, "a then lone b", "failed")
}

// ---------------------------------------------------------------------------
// (4) failed-list OnStates gating for chord sequences
// ---------------------------------------------------------------------------

func TestGapsFailedGatingChordDeadEnd(t *testing.T) {
	t.Parallel()
	gapsWorkers(t, func(t *testing.T, workers int) {
		root := gapsRoot()
		ab := gapsChord(root, "a", "b")
		gapsPath(ab, "x")
		fired := make(chan string, 8)
		c := gapsStart(t, root, gapsConf(workers, time.Hour), func(c *gapsC) {
			gapsBind(t, c, root, gapsMarkers(1)...)
			gapsBind(t, c, ab, gapsMarkers(2)...)
			gapsBindFailed(t, c,
				gapsSignal(fired, "plain"),
				gapsSignal(fired, "armed", "armed"),
				gapsSignal(fired, "both", "armed", "loud"),
			)
		})
		run := func(what string, want ...string) {
			t.Helper()
			gapsSend(t, c, "a", "b")
			gapsMustAwait(t, c, 2, what+": after {a,b}")
			gapsSend(t, c, "p", "q")
			gapsMustAwait(t, c, 1, what+": after dead {p,q}")
			c.FlushSeq()
			gapsExpect(t, fired, what, want...)
		}
		run("no states", "plain")
		c.SetState("armed", true)
		run("armed", "plain", "armed")
		c.SetState("loud", true)
		run("armed+loud", "plain", "armed", "both")
		c.SetState("armed", false)
		run("loud only", "plain")
	})
}

// a chord sequence ending on a node with no bindings fails; it ends here by the
// sequence threshold (reset by the accumulate batch), not by FlushSeq. The
// threshold is long so the x step below has ~4 accumulate thresholds of slack.
func TestGapsFailedGatingChordPrefixNode(t *testing.T) {
	t.Parallel()
	gapsWorkers(t, func(t *testing.T, workers int) {
		root := gapsRoot()
		ab := gapsChord(root, "a", "b")
		x := gapsPath(ab, "x")
		fired := make(chan string, 8)
		c := gapsStart(t, root, gapsConf(workers, 5*gapsAccumThr), func(c *gapsC) {
			// root's marker (1) vs {a,b}'s nothing (0) makes the {a,b} batch
			// visible; markers at {a,b} itself would stop it counting as failed
			gapsBind(t, c, root, gapsMarkers(1)...)
			gapsBind(t, c, x, gapsSignal(fired, "x"))
			gapsBindFailed(t, c,
				gapsSignal(fired, "plain"),
				gapsSignal(fired, "armed", "armed"),
			)
		})
		gapsSend(t, c, "a", "b")
		gapsExpect(t, fired, "{a,b} unarmed", "plain")
		c.SetState("armed", true)
		gapsSend(t, c, "b", "a")
		gapsExpect(t, fired, "{a,b} armed", "plain", "armed")
		// a full match does not fire the failed list
		gapsMustAwait(t, c, 1, "back at root")
		gapsSend(t, c, "a", "b")
		gapsMustAwait(t, c, 0, "after {a,b}") // its own batch before x
		gapsSend(t, c, "x")
		gapsExpect(t, fired, "{a,b},x", "x")
	})
}
