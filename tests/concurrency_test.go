package tests

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// ---------------------------------------------------------------------------
// helpers (all prefixed conc)
// ---------------------------------------------------------------------------

type (
	concTP   = classify.TrustedProcesser[string, string]
	concID   = classify.Identity[string, string]
	concTrie = classify.Trie[string, string]
	concC    = classify.Classifier[string, string]
)

const (
	concWait  = 3 * time.Second // upper bound on any expected event
	concQuiet = 150 * time.Millisecond
	concNever = "conc-never-set" // a state nobody sets, so markers never fire
)

func concRoot() *concTrie { return trie.New[string, []concID]() }

// walk/create an ordered path of single-key children
func concPath(n *concTrie, keys ...string) *concTrie {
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

// create (or replace) a chord child of n
func concChord(n *concTrie, keys ...string) *concTrie {
	set := trie.SetOf(keys...)
	if child, ok := n.GetChord(set); ok {
		return child
	}
	n.SetChord(set)
	child, _ := n.GetChord(set)
	return child
}

// a classifier that is started and stopped (with a bounded wait) at cleanup
func concStart(t *testing.T, root *concTrie, conf classify.ClassifierSettings, bind func(c *concC)) *concC {
	t.Helper()
	c := classify.With(root, conf)
	if bind != nil {
		bind(c)
	}
	c.Start()
	t.Cleanup(func() { concStop(t, c) })
	return c
}

func concStop(t *testing.T, c *concC) {
	t.Helper()
	select {
	case <-c.Stop():
	case <-time.After(concWait):
		t.Errorf("Stop(): done not closed within %v", concWait)
	}
}

func concMustBind(t *testing.T, c *concC, n *concTrie, id concID) {
	t.Helper()
	if err := c.Bind(n, id); err != nil {
		t.Fatalf("Bind: %v", err)
	}
}

// an identity that is visible to GetCurrentCallbacks but never fires
func concMarker() concID {
	return concID{OnStates: []string{concNever}, Callback: func(*concTP) {}}
}

// an identity whose callback signals ch (non-blocking)
func concSignal(ch chan<- string, name string) concID {
	return concID{Callback: func(*concTP) {
		select {
		case ch <- name:
		default:
		}
	}}
}

func concExpect(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	select {
	case got := <-ch:
		if got != want {
			t.Fatalf("fired %q, want %q", got, want)
		}
	case <-time.After(concWait):
		t.Fatalf("callback %q did not fire within %v", want, concWait)
	}
}

func concExpectNone(t *testing.T, ch <-chan string, d time.Duration) {
	t.Helper()
	select {
	case got := <-ch:
		t.Fatalf("unexpected callback %q fired", got)
	case <-time.After(d):
	}
}

// poll until GetCurrentCallbacks reports n callbacks
func concAwaitCallbacks(t *testing.T, c *concC, n int, what string) {
	t.Helper()
	deadline := time.Now().Add(concWait)
	for {
		got := len(c.GetCurrentCallbacks())
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: GetCurrentCallbacks has %d callbacks, want %d (after %v)", what, got, n, concWait)
		}
		time.Sleep(time.Millisecond)
	}
}

// FlushAccum until GetCurrentCallbacks reports n callbacks. Only for a batch of
// ONE code still on its way to the accumulator: flushing an empty accumulator
// does nothing and a single code cannot be split, so repeating is harmless,
// whereas a sleep-then-flush can run before the collector got the code
func concFlushAccumUntil(t *testing.T, c *concC, n int, what string) {
	t.Helper()
	deadline := time.Now().Add(concWait)
	for len(c.GetCurrentCallbacks()) != n {
		if time.Now().After(deadline) {
			t.Fatalf("%s: GetCurrentCallbacks has %d callbacks, want %d (after %v of FlushAccum)",
				what, len(c.GetCurrentCallbacks()), n, concWait)
		}
		c.FlushAccum()
		time.Sleep(2 * time.Millisecond)
	}
}

func concSend(t *testing.T, c *concC, codes ...string) {
	t.Helper()
	for _, code := range codes {
		if err := c.Send(code); err != nil {
			t.Fatalf("Send(%q): %v", code, err)
		}
	}
}

// returns the panic value of f, or nil
func concPanics(f func()) (r any) {
	defer func() { r = recover() }()
	f()
	return nil
}

func concAccumConf(size int, method classify.FullBufferMethod, accumThreshold, seqThreshold time.Duration) classify.ClassifierSettings {
	return classify.ClassifierSettings{
		Workers:     1,
		Processor:   classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: seqThreshold},
		Accumulator: classify.Settings{BufferSize: size, FullBufferMethod: method, Threshold: accumThreshold},
	}
}

// ---------------------------------------------------------------------------
// (1) multi-worker mode
// ---------------------------------------------------------------------------

// a long ordered sequence sent from one goroutine still matches when several
// collectors may reorder it: pending is sorted by send time at the timeout
func TestConcMultiWorkerTimeoutMatchesInSendOrder(t *testing.T) {
	t.Parallel()
	const n = 16
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%02d", i)
	}
	root := concRoot()
	end := concPath(root, keys...)
	fired := make(chan string, 8)
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   8,
		Processor: classify.Settings{BufferSize: 256, FullBufferMethod: classify.HANG, Threshold: 100 * time.Millisecond},
	}, func(c *concC) {
		concMustBind(t, c, end, concSignal(fired, "end"))
		if err := c.BindFailed(concSignal(fired, "failed")); err != nil {
			t.Fatal(err)
		}
	})
	for round := range 3 {
		concSend(t, c, keys...)
		select {
		case got := <-fired:
			if got != "end" {
				t.Fatalf("round %d: fired %q, want end (codes were walked out of send order)", round, got)
			}
		case <-time.After(concWait):
			t.Fatalf("round %d: no callback within %v", round, concWait)
		}
	}
}

// same, ending with FlushSeq instead of the threshold
func TestConcMultiWorkerFlushSeqMatchesInSendOrder(t *testing.T) {
	t.Parallel()
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	root := concRoot()
	end := concPath(root, keys...)
	fired := make(chan string, 8)
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   4,
		Processor: classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: time.Hour},
	}, func(c *concC) {
		concMustBind(t, c, end, concSignal(fired, "end"))
		if err := c.BindFailed(concSignal(fired, "failed")); err != nil {
			t.Fatal(err)
		}
	})
	for range 3 {
		concSend(t, c, keys...)
		time.Sleep(50 * time.Millisecond) // let the collectors queue everything (no hook exists)
		c.FlushSeq()
		concExpect(t, fired, "end")
	}
	// a flush with nothing pending is an empty sequence and fires nothing
	c.FlushSeq()
	concExpectNone(t, fired, concQuiet)
}

// with Workers > 1 the cursor does not move until the sequence ends
func TestConcMultiWorkerNoMidSequenceProgress(t *testing.T) {
	t.Parallel()
	root := concRoot()
	a := concPath(root, "a")
	ab := concPath(root, "a", "b")
	abc := concPath(root, "a", "b", "c")
	fired := make(chan string, 4)
	// a 1-slot event buffer gives back-pressure: a HANG Send returns only once
	// the previous code has been taken by a collector, so after the sends
	// below a and b are known to have reached the collectors
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   4,
		Processor: classify.Settings{BufferSize: 1, FullBufferMethod: classify.HANG, Threshold: 400 * time.Millisecond},
	}, func(c *concC) {
		concMustBind(t, c, a, concMarker())
		concMustBind(t, c, ab, concMarker())
		concMustBind(t, c, ab, concMarker())
		concMustBind(t, c, abc, concSignal(fired, "abc"))
	})
	concSend(t, c, "a", "b", "c")
	// a single worker would show a/ab within microseconds of taking the code;
	// with Workers > 1 the cursor must stay at root for the whole window (if
	// the threshold ends the sequence early, the cursor is at root anyway)
	for end := time.Now().Add(100 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if got := len(c.GetCurrentCallbacks()); got != 0 {
			t.Fatalf("mid-sequence: GetCurrentCallbacks has %d callbacks, want 0 (no mid-sequence progress with Workers > 1)", got)
		}
	}
	concExpect(t, fired, "abc")
	if got := len(c.GetCurrentCallbacks()); got != 0 {
		t.Fatalf("after the sequence: GetCurrentCallbacks has %d, want 0 (cursor reset to root)", got)
	}
}

// contrast: with 1 worker the cursor advances immediately
func TestConcSingleWorkerShowsMidSequenceProgress(t *testing.T) {
	t.Parallel()
	root := concRoot()
	a := concPath(root, "a")
	ab := concPath(root, "a", "b")
	fired := make(chan string, 4)
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: 16, FullBufferMethod: classify.HANG, Threshold: time.Hour},
	}, func(c *concC) {
		concMustBind(t, c, a, concMarker())
		concMustBind(t, c, ab, concMarker())
		concMustBind(t, c, ab, concSignal(fired, "ab"))
	})
	concSend(t, c, "a")
	concAwaitCallbacks(t, c, 1, "after a")
	concSend(t, c, "b")
	concAwaitCallbacks(t, c, 2, "after a,b")
	c.FlushSeq()
	concExpect(t, fired, "ab")
	concAwaitCallbacks(t, c, 0, "after flush")
}

// collectors are conf.Workers goroutines. With validates its settings and
// panics on <= 0 (as it does for Processor.BufferSize), so Workers <= 0 must
// panic rather than build a classifier that accepts codes and never reads them
func TestConcWithNonPositiveWorkersPanics(t *testing.T) {
	t.Parallel()
	for _, workers := range []int{0, -1} {
		t.Run(fmt.Sprintf("Workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			root := concRoot()
			conf := classify.ClassifierSettings{
				Workers:   workers,
				Processor: classify.Settings{BufferSize: 4, FullBufferMethod: classify.HANG, Threshold: 20 * time.Millisecond},
			}
			if concPanics(func() { classify.With(root, conf) }) == nil {
				t.Errorf("BUG: With accepted Workers=%d; it must panic on Workers <= 0, like it does for "+
					"Processor.BufferSize <= 0 (unvalidated, no collectors start and codes are silently ignored)", workers)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// (2) accumulator mode
// ---------------------------------------------------------------------------

// codes arriving together are grouped by the accumulator Threshold into one
// chord; the sequence then ends on the processor Threshold
func TestConcAccumThresholdGroupsChord(t *testing.T) {
	t.Parallel()
	root := concRoot()
	abc := concChord(root, "a", "b", "c")
	fired := make(chan string, 4)
	c := concStart(t, root, concAccumConf(16, classify.HANG, 40*time.Millisecond, 200*time.Millisecond), func(c *concC) {
		concMustBind(t, c, abc, concSignal(fired, "abc"))
		if err := c.BindFailed(concSignal(fired, "failed")); err != nil {
			t.Fatal(err)
		}
	})
	// order inside a chord must not matter
	for _, order := range [][]string{{"a", "b", "c"}, {"c", "a", "b"}, {"b", "c", "a"}} {
		concSend(t, c, order...)
		concExpect(t, fired, "abc")
	}
}

// FlushAccum groups whatever is in the accumulator into a chord
func TestConcAccumFlushAccumGroupsChord(t *testing.T) {
	t.Parallel()
	root := concRoot()
	ab := concChord(root, "a", "b")
	fired := make(chan string, 4)
	c := concStart(t, root, concAccumConf(16, classify.HANG, time.Hour, time.Hour), func(c *concC) {
		concMustBind(t, c, ab, concSignal(fired, "ab"))
	})
	concSend(t, c, "b", "a")
	time.Sleep(50 * time.Millisecond) // let the collector fill accum (no hook exists)
	if got := len(c.GetCurrentCallbacks()); got != 0 {
		t.Fatalf("before FlushAccum: %d callbacks, want 0 (codes must wait in the accumulator)", got)
	}
	c.FlushAccum()
	concAwaitCallbacks(t, c, 1, "after FlushAccum")
	concExpectNone(t, fired, 30*time.Millisecond) // processor threshold is an hour
	c.FlushSeq()
	concExpect(t, fired, "ab")
}

// a chord followed by ordered keys: each accumulator batch of one key is a
// plain child step
func TestConcAccumChordThenOrderedKeys(t *testing.T) {
	t.Parallel()
	root := concRoot()
	n1 := concChord(root, "a", "b")
	n2 := concPath(n1, "c")
	n3 := concPath(n2, "d")
	fired := make(chan string, 4)
	c := concStart(t, root, concAccumConf(16, classify.HANG, time.Hour, time.Hour), func(c *concC) {
		concMustBind(t, c, n1, concMarker())
		concMustBind(t, c, n2, concMarker())
		concMustBind(t, c, n2, concMarker())
		concMustBind(t, c, n3, concMarker())
		concMustBind(t, c, n3, concMarker())
		concMustBind(t, c, n3, concSignal(fired, "ab-c-d"))
		if err := c.BindFailed(concSignal(fired, "failed")); err != nil {
			t.Fatal(err)
		}
	})
	// a 2-code chord cannot be flushed repeatedly (that could split it), so it
	// gets a settle time; the 1-code batches are flushed until they land
	concSend(t, c, "b", "a")
	time.Sleep(40 * time.Millisecond)
	c.FlushAccum()
	concAwaitCallbacks(t, c, 1, "after batch {b,a}")
	concSend(t, c, "c")
	concFlushAccumUntil(t, c, 2, "after batch {c}")
	concSend(t, c, "d")
	concFlushAccumUntil(t, c, 3, "after batch {d}")
	c.FlushSeq()
	concExpect(t, fired, "ab-c-d")
}

// DROP: once the accumulator is full, further codes are discarded
func TestConcAccumDropDiscardsOverflow(t *testing.T) {
	t.Parallel()
	root := concRoot()
	ab := concChord(root, "a", "b")
	abc := concChord(root, "a", "b", "c")
	cOnly := concChord(root, "c") // catches a c that was kept for a later batch
	fired := make(chan string, 4)
	conf := concAccumConf(2, classify.DROP, time.Hour, time.Hour)
	// 1-slot event buffer: each HANG Send returns only once the single collector
	// took the previous code, and it handles codes in order, so when the last
	// Send returns the first c has been fully handled (dropped)
	conf.Processor.BufferSize = 1
	c := concStart(t, root, conf, func(c *concC) {
		concMustBind(t, c, ab, concSignal(fired, "ab"))
		concMustBind(t, c, abc, concSignal(fired, "abc"))
		concMustBind(t, c, cOnly, concSignal(fired, "c"))
	})
	concSend(t, c, "a", "b", "c", "c", "c") // every c overflows the 2-slot accumulator
	time.Sleep(50 * time.Millisecond)       // the last two c's are still in flight
	c.FlushAccum()
	concAwaitCallbacks(t, c, 1, "after FlushAccum")
	c.FlushSeq()
	concExpect(t, fired, "ab")
	// c was dropped, not kept for later: a kept c would make the chord {c}
	c.FlushAccum()
	time.Sleep(30 * time.Millisecond)
	c.FlushSeq()
	concExpectNone(t, fired, concQuiet)
}

// HANG: the collector waits for room; nothing is flushed until asked, and the
// overflowing code then lands in the next batch
func TestConcAccumHangWaitsForRoom(t *testing.T) {
	t.Parallel()
	root := concRoot()
	ab := concChord(root, "a", "b")
	abc := concPath(ab, "c")
	fired := make(chan string, 4)
	c := concStart(t, root, concAccumConf(2, classify.HANG, time.Hour, time.Hour), func(c *concC) {
		concMustBind(t, c, ab, concMarker())
		concMustBind(t, c, abc, concMarker())
		concMustBind(t, c, abc, concSignal(fired, "ab-c"))
	})
	concSend(t, c, "a", "b", "c")
	time.Sleep(60 * time.Millisecond)
	if got := len(c.GetCurrentCallbacks()); got != 0 {
		t.Fatalf("HANG must not flush by itself: %d callbacks, want 0", got)
	}
	c.FlushAccum()
	concAwaitCallbacks(t, c, 1, "after first FlushAccum")
	// c is pushed once room was made; flush until it has been taken
	concFlushAccumUntil(t, c, 2, "after c was pushed")
	c.FlushSeq()
	concExpect(t, fired, "ab-c")
}

// FLUSH: a full accumulator flushes itself to make room
func TestConcAccumFlushMakesRoom(t *testing.T) {
	t.Parallel()
	root := concRoot()
	ab := concChord(root, "a", "b")
	abc := concPath(ab, "c")
	fired := make(chan string, 4)
	c := concStart(t, root, concAccumConf(2, classify.FLUSH, time.Hour, time.Hour), func(c *concC) {
		concMustBind(t, c, ab, concMarker())
		concMustBind(t, c, abc, concMarker())
		concMustBind(t, c, abc, concSignal(fired, "ab-c"))
	})
	concSend(t, c, "a", "b", "c")
	// no FlushAccum call: c overflowing must flush {a,b} by itself
	concAwaitCallbacks(t, c, 1, "after overflow")
	concFlushAccumUntil(t, c, 2, "after flushing c")
	c.FlushSeq()
	concExpect(t, fired, "ab-c")
}

// ---------------------------------------------------------------------------
// (3) TrustedProcesser
// ---------------------------------------------------------------------------

type concTPResult struct {
	getState, satisfies, notSatisfies bool
	syncGet, syncSat                  bool
	syncCbs, cbsAtRoot, cbsAtB        int
	nestedGet                         bool
	panicked                          any
}

func TestConcTrustedProcesserInsideCallback(t *testing.T) {
	t.Parallel()
	root := concRoot()
	x := concPath(root, "x")
	b := concPath(root, "b")
	fired := make(chan string, 4)
	results := make(chan concTPResult, 1)
	ready := make(chan struct{}, 1)
	proceed := make(chan struct{}, 1)

	cbX := func(tp *concTP) {
		var r concTPResult
		defer func() {
			r.panicked = recover()
			results <- r
		}()
		tp.SetState("s1", true)
		r.getState = tp.GetState("s1")
		r.satisfies = tp.Satisfies(concID{OnStates: []string{"s1"}})
		r.notSatisfies = !tp.Satisfies(concID{OnStates: []string{"s1", "s2"}})
		tp.Synchronized(func() {
			tp.SetStateAsync("s2", true)
			r.syncGet = tp.GetStateAsync("s2")
			r.syncSat = tp.SatisfiesAsync(concID{OnStates: []string{"s1", "s2"}})
			r.syncCbs = len(tp.GetCurrentCallbacksAsync())
		})
		r.cbsAtRoot = len(tp.GetCurrentCallbacks())
		nested := make(chan bool, 1)
		tp.Fire(func(tp2 *concTP) { nested <- tp2.GetState("s2") })
		select {
		case r.nestedGet = <-nested:
		default: // Fire must be synchronous
		}
		// let the test start the next sequence, then end it from here
		ready <- struct{}{}
		select {
		case <-proceed:
		case <-time.After(concWait):
			return
		}
		r.cbsAtB = len(tp.GetCurrentCallbacks())
		tp.FlushSeq()
	}

	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: 16, FullBufferMethod: classify.HANG, Threshold: time.Hour},
	}, func(c *concC) {
		concMustBind(t, c, x, concID{Callback: cbX})
		concMustBind(t, c, b, concSignal(fired, "b"))
	})

	concSend(t, c, "x")
	concAwaitCallbacks(t, c, 1, "cursor at x") // else FlushSeq may end an empty sequence
	c.FlushSeq()
	select {
	case <-ready:
	case r := <-results:
		t.Fatalf("callback x returned early: %+v", r)
	case <-time.After(concWait):
		t.Fatal("callback x did not run")
	}
	concSend(t, c, "b")
	concAwaitCallbacks(t, c, 1, "cursor at b")
	proceed <- struct{}{}

	var r concTPResult
	select {
	case r = <-results:
	case <-time.After(concWait):
		t.Fatal("callback x did not finish")
	}
	if r.panicked != nil {
		t.Fatalf("TrustedProcesser panicked inside its callback: %v", r.panicked)
	}
	checks := []struct {
		name string
		ok   bool
	}{
		{"GetState after SetState", r.getState},
		{"Satisfies(s1)", r.satisfies},
		{"!Satisfies(s1,s2) before s2 set", r.notSatisfies},
		{"GetStateAsync in Synchronized", r.syncGet},
		{"SatisfiesAsync in Synchronized", r.syncSat},
		{"GetCurrentCallbacksAsync at root == 0", r.syncCbs == 0},
		{"GetCurrentCallbacks at root == 0", r.cbsAtRoot == 0},
		{"nested Fire ran synchronously with a live handle", r.nestedGet},
		{"GetCurrentCallbacks sees cursor at b", r.cbsAtB == 1},
	}
	for _, ch := range checks {
		if !ch.ok {
			t.Errorf("inside callback: %s failed (%+v)", ch.name, r)
		}
	}
	// FlushSeq from the callback ended the b sequence (threshold is an hour)
	concExpect(t, fired, "b")
	if !c.GetState("s1") || !c.GetState("s2") {
		t.Errorf("states set through the TrustedProcesser are not visible on the classifier")
	}
}

func TestConcTrustedProcesserFlushAccumInsideCallback(t *testing.T) {
	t.Parallel()
	root := concRoot()
	x := concPath(root, "x")
	ab := concChord(root, "a", "b")
	fired := make(chan string, 4)
	ready := make(chan struct{}, 1)
	proceed := make(chan struct{}, 1)
	c := concStart(t, root, concAccumConf(16, classify.HANG, time.Hour, time.Hour), func(c *concC) {
		concMustBind(t, c, x, concID{Callback: func(tp *concTP) {
			ready <- struct{}{}
			select {
			case <-proceed:
				tp.FlushAccum()
			case <-time.After(concWait):
			}
		}})
		concMustBind(t, c, ab, concSignal(fired, "ab"))
	})
	concSend(t, c, "x")
	concFlushAccumUntil(t, c, 1, "cursor at x")
	c.FlushSeq()
	select {
	case <-ready:
	case <-time.After(concWait):
		t.Fatal("callback x did not run")
	}
	concSend(t, c, "a", "b")
	time.Sleep(40 * time.Millisecond)
	proceed <- struct{}{} // the callback flushes the accumulator
	concAwaitCallbacks(t, c, 1, "cursor at {a,b} after tp.FlushAccum")
	c.FlushSeq()
	concExpect(t, fired, "ab")
}

func concAllTPMethods(tp *concTP) map[string]func() {
	id := concID{OnStates: []string{"s"}}
	return map[string]func(){
		"Synchronized":             func() { tp.Synchronized(func() {}) },
		"SetState":                 func() { tp.SetState("s", true) },
		"SetStateAsync":            func() { tp.SetStateAsync("s", true) },
		"GetState":                 func() { tp.GetState("s") },
		"GetStateAsync":            func() { tp.GetStateAsync("s") },
		"Satisfies":                func() { tp.Satisfies(id) },
		"SatisfiesAsync":           func() { tp.SatisfiesAsync(id) },
		"GetCurrentCallbacks":      func() { tp.GetCurrentCallbacks() },
		"GetCurrentCallbacksAsync": func() { tp.GetCurrentCallbacksAsync() },
		"Fire":                     func() { tp.Fire(func(*concTP) {}) },
		"FlushSeq":                 func() { tp.FlushSeq() },
		"FlushAccum":               func() { tp.FlushAccum() },
	}
}

// a TrustedProcesser retained from a real sequence callback panics on every
// method once the callback has returned (contract_test enumerates methods by reflect)
func TestConcTrustedProcesserRetainedFromSequencePanics(t *testing.T) {
	t.Parallel()
	root := concRoot()
	x := concPath(root, "x")
	keep := make(chan *concTP, 1)
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: 4, FullBufferMethod: classify.HANG, Threshold: 20 * time.Millisecond},
	}, func(c *concC) {
		concMustBind(t, c, x, concID{Callback: func(tp *concTP) { keep <- tp }})
	})
	concSend(t, c, "x")
	var tp *concTP
	select {
	case tp = <-keep:
	case <-time.After(concWait):
		t.Fatal("callback did not fire")
	}
	// the handle is deactivated just after the callback returns
	deadline := time.Now().Add(concWait)
	for concPanics(func() { tp.GetState("s") }) == nil {
		if time.Now().After(deadline) {
			t.Fatal("retained TrustedProcesser never became inactive")
		}
		time.Sleep(time.Millisecond)
	}
	for name, f := range concAllTPMethods(tp) {
		if concPanics(f) == nil {
			t.Errorf("%s on a retained TrustedProcesser did not panic", name)
		}
	}
}

// ---------------------------------------------------------------------------
// (4) race stress
// ---------------------------------------------------------------------------

func concStress(t *testing.T, conf classify.ClassifierSettings, sendMethod classify.FullBufferMethod) {
	root := concRoot()
	abc := concPath(root, "a", "b", "c")
	ab := concPath(root, "a", "b")
	chord := concChord(root, "a", "d")
	var fires atomic.Int64
	cb := func(tp *concTP) {
		fires.Add(1)
		tp.SetState("cb", !tp.GetState("cb"))
		_ = tp.GetCurrentCallbacks()
		tp.Synchronized(func() {
			tp.SetStateAsync("sync", true)
			_ = tp.SatisfiesAsync(concID{OnStates: []string{"cb", "sync"}})
			_ = tp.GetCurrentCallbacksAsync()
		})
		tp.Fire(func(tp2 *concTP) { _ = tp2.Satisfies(concID{OnStates: []string{"s0"}}) })
	}
	c := concStart(t, root, conf, func(c *concC) {
		concMustBind(t, c, abc, concID{Callback: cb})
		concMustBind(t, c, ab, concID{OnStates: []string{"s0"}, Callback: cb})
		concMustBind(t, c, chord, concID{Callback: cb})
		if err := c.BindFailed(concID{OnStates: []string{"s1"}, Callback: cb}); err != nil {
			t.Fatal(err)
		}
	})

	codes := []string{"a", "b", "c", "d"}
	var sent atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }) }
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				select {
				case <-stop: // a failed run stops sending instead of blocking after Stop
					return
				default:
				}
				_ = c.Send(codes[(g+i)%len(codes)], sendMethod)
				sent.Add(1)
			}
		})
	}
	var bg sync.WaitGroup
	for g := range 4 {
		bg.Go(func() {
			s := fmt.Sprintf("s%d", g%2)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					// spinners never block: yield so that with GOMAXPROCS=1 they
					// cannot starve the senders and workers into a false timeout
					runtime.Gosched()
				}
				c.SetState(s, i%2 == 0)
				_ = c.GetState(s)
				_ = c.Satisfies(concID{OnStates: []string{"s0", "s1"}})
			}
		})
	}
	for range 2 {
		bg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					// spinners never block: yield so that with GOMAXPROCS=1 they
					// cannot starve the senders and workers into a false timeout
					runtime.Gosched()
				}
				_ = c.GetCurrentCallbacks()
				c.Synchronized(func() {
					c.SetStateAsync("outer", true)
					_ = c.GetCurrentCallbacksAsync()
				})
			}
		})
	}
	bg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Microsecond):
				c.FlushSeq()
				c.FlushAccum()
			}
		}
	})

	sendersDone := make(chan struct{})
	go func() { wg.Wait(); close(sendersDone) }()
	select {
	case <-sendersDone:
	case <-time.After(15 * time.Second):
		halt()
		t.Fatalf("senders did not finish within 15s (deadlock?): %d of %d sends done, %d callbacks fired", sent.Load(), 8*200, fires.Load())
	}
	time.Sleep(20 * time.Millisecond)
	halt()
	bgDone := make(chan struct{})
	go func() { bg.Wait(); close(bgDone) }()
	select {
	case <-bgDone:
	case <-time.After(5 * time.Second):
		t.Fatal("background readers/writers did not finish within 5s (deadlock?)")
	}
	t.Logf("callbacks fired: %d", fires.Load())
}

func TestConcStressSingleWorker(t *testing.T) {
	t.Parallel()
	concStress(t, classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: time.Millisecond},
	}, classify.HANG)
}

func TestConcStressMultiWorker(t *testing.T) {
	t.Parallel()
	concStress(t, classify.ClassifierSettings{
		Workers:   4,
		Processor: classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: time.Millisecond},
	}, classify.HANG)
}

func TestConcStressAccumulator(t *testing.T) {
	t.Parallel()
	// DROP so a stopped batch worker can never leave a collector hung
	concStress(t, classify.ClassifierSettings{
		Workers:     2,
		Processor:   classify.Settings{BufferSize: 64, FullBufferMethod: classify.HANG, Threshold: time.Millisecond},
		Accumulator: classify.Settings{BufferSize: 8, FullBufferMethod: classify.DROP, Threshold: 500 * time.Microsecond},
	}, classify.HANG)
}

// Start/Stop cycling while codes flow in (DROP sends, so a stopped run never blocks Send)
func TestConcStressRestartWhileSending(t *testing.T) {
	t.Parallel()
	root := concRoot()
	ab := concPath(root, "a", "b")
	var fires atomic.Int64
	c := concStart(t, root, classify.ClassifierSettings{
		Workers:   3,
		Processor: classify.Settings{BufferSize: 16, FullBufferMethod: classify.DROP, Threshold: time.Millisecond},
	}, func(c *concC) {
		concMustBind(t, c, ab, concID{Callback: func(tp *concTP) { fires.Add(1); tp.SetState("x", true) }})
	})
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					// spinners never block: yield so that with GOMAXPROCS=1 they
					// cannot starve the senders and workers into a false timeout
					runtime.Gosched()
				}
				_ = c.Send([]string{"a", "b"}[(g+i)%2])
				c.SetState("y", i%2 == 0)
				_ = c.GetCurrentCallbacks()
			}
		})
	}
	cycled := make(chan struct{})
	go func() {
		defer close(cycled)
		for range 20 {
			c.Start()
			time.Sleep(time.Millisecond)
			select {
			case <-c.Stop():
			case <-time.After(concWait):
				t.Errorf("Stop() during restart cycling did not finish within %v", concWait)
				return
			}
		}
		c.Start()
	}()
	select {
	case <-cycled:
	case <-time.After(20 * time.Second):
		t.Error("restart cycling did not finish within 20s (deadlock?)")
	}
	close(stop)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("senders did not exit within 5s")
	}
	t.Logf("callbacks fired: %d", fires.Load())
}
