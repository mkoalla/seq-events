package tests

import (
	"sort"
	"strings"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// End-to-end ordered sequence recognition: one collector worker, no accumulator.

type seqID = classify.Identity[string, string]
type seqTrie = classify.Trie[string, string]
type seqTP = classify.TrustedProcesser[string, string]

const (
	seqLongThreshold = 10 * time.Second       // never reached: sequences end via FlushSeq
	seqSettleDelay   = 40 * time.Millisecond  // lets the collector process sent codes
	seqWaitTimeout   = 2 * time.Second        // bound on waiting for an expected callback
	seqQuietWindow   = 150 * time.Millisecond // window in which nothing else may fire
)

func seqNewRoot() *seqTrie {
	return trie.New[string, []seqID]()
}

// seqPath returns the node at root/codes..., creating missing nodes (and
// keeping existing ones, since SetChild replaces a child)
func seqPath(root *seqTrie, codes ...string) *seqTrie {
	n := root
	for _, c := range codes {
		child, ok := n.GetChild(c)
		if !ok {
			n.SetChild(c)
			child, _ = n.GetChild(c)
		}
		n = child
	}
	return n
}

// seqNew builds a single-worker, accumulator-less classifier and stops it in Cleanup
func seqNew(t *testing.T, root *seqTrie, threshold time.Duration) *classify.Classifier[string, string] {
	t.Helper()
	c := classify.With(root, classify.ClassifierSettings{
		Workers: 1,
		Processor: classify.Settings{
			BufferSize:       64,
			FullBufferMethod: classify.HANG,
			Threshold:        threshold,
		},
	})
	t.Cleanup(func() {
		select {
		case <-c.Stop():
		case <-time.After(seqWaitTimeout):
			t.Errorf("Stop did not finish within %v", seqWaitTimeout)
		}
	})
	return c
}

// seqRecorder hands out callbacks that report their label on a buffered channel
type seqRecorder struct{ ch chan string }

func seqNewRecorder() *seqRecorder { return &seqRecorder{ch: make(chan string, 256)} }

func (r *seqRecorder) cb(label string) func(*seqTP) {
	return func(*seqTP) { r.ch <- label }
}

func (r *seqRecorder) id(label string, states ...string) seqID {
	return seqID{OnStates: states, Callback: r.cb(label)}
}

// expect waits (bounded) for exactly the labels in want (as a multiset), then
// checks that nothing else fires within the quiet window
func (r *seqRecorder) expect(t *testing.T, what string, want ...string) {
	t.Helper()
	var got []string
	deadline := time.After(seqWaitTimeout)
collect:
	for len(got) < len(want) {
		select {
		case l := <-r.ch:
			got = append(got, l)
		case <-deadline:
			break collect
		}
	}
	quiet := time.After(seqQuietWindow)
drain:
	for {
		select {
		case l := <-r.ch:
			got = append(got, l)
		case <-quiet:
			break drain
		}
	}
	sort.Strings(got)
	w := append([]string(nil), want...)
	sort.Strings(w)
	if strings.Join(got, ",") != strings.Join(w, ",") {
		t.Errorf("%s: fired %v, want %v", what, got, w)
	}
}

func seqSend(t *testing.T, c *classify.Classifier[string, string], codes ...string) {
	t.Helper()
	for _, code := range codes {
		if err := c.Send(code); err != nil {
			t.Fatalf("Send(%q): %v", code, err)
		}
	}
}

// seqEnd sends codes, lets the single collector process them, then ends the sequence
func seqEnd(t *testing.T, c *classify.Classifier[string, string], codes ...string) {
	t.Helper()
	seqSend(t, c, codes...)
	time.Sleep(seqSettleDelay)
	c.FlushSeq()
}

func seqBind(t *testing.T, c *classify.Classifier[string, string], n *seqTrie, ids ...seqID) {
	t.Helper()
	for _, id := range ids {
		if err := c.Bind(n, id); err != nil {
			t.Fatalf("Bind: %v", err)
		}
	}
}

func seqBindFailed(t *testing.T, c *classify.Classifier[string, string], ids ...seqID) {
	t.Helper()
	for _, id := range ids {
		if err := c.BindFailed(id); err != nil {
			t.Fatalf("BindFailed: %v", err)
		}
	}
}

// seqWaitCallbacks polls GetCurrentCallbacks until it has n entries (bounded)
func seqWaitCallbacks(t *testing.T, c *classify.Classifier[string, string], n int, what string) {
	t.Helper()
	deadline := time.Now().Add(seqWaitTimeout)
	for {
		got := len(c.GetCurrentCallbacks())
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: GetCurrentCallbacks has %d entries, want %d", what, got, n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestSeqFlushFiresFullPath(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a", "b", "c"), r.id("abc"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a", "b", "c")
	r.expect(t, "a,b,c then FlushSeq", "abc")
}

func TestSeqThresholdTimeoutEndsSequence(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, 150*time.Millisecond)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a", "b"), r.id("ab"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqSend(t, c, "a", "b") // no FlushSeq: inactivity ends it
	r.expect(t, "a,b then timeout", "ab")

	// the timer only restarts on a code, so nothing more fires while idle
	r.expect(t, "idle after timeout")

	seqSend(t, c, "a", "b")
	r.expect(t, "second a,b then timeout", "ab")
}

func TestSeqPrefixVsFullPath(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a"))
	seqBind(t, c, seqPath(root, "a", "b"), r.id("ab"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a")
	r.expect(t, "prefix a (bound)", "a")

	seqEnd(t, c, "a", "b")
	r.expect(t, "full a,b", "ab")
}

func TestSeqPrefixWithoutBindingsFails(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a", "b"), r.id("ab"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a")
	r.expect(t, "unbound prefix a", "failed")

	seqEnd(t, c, "a", "b")
	r.expect(t, "full a,b after failed prefix", "ab")
}

func TestSeqNilCallbacksCountAsNoCallbacks(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), seqID{}, seqID{OnStates: []string{"s"}})
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a")
	r.expect(t, "node with only nil callbacks", "failed")
}

func TestSeqMultipleIdentitiesAllFire(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	n := seqPath(root, "a", "b")
	seqBind(t, c, n, r.id("one"), r.id("two"), r.id("three"), seqID{} /* nil callback is skipped */)
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a", "b")
	r.expect(t, "three identities on one node", "one", "two", "three")
}

func TestSeqOnStatesGating(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	n := seqPath(root, "a")
	seqBind(t, c, n,
		r.id("empty"),
		r.id("s1", "s1"),
		r.id("s1s2", "s1", "s2"),
		r.id("s3", "s3"),
		r.id("s1s3", "s1", "s3"),
	)
	seqBindFailed(t, c, r.id("failed"))
	c.SetState("s1", true)
	c.SetState("s2", true)
	c.SetState("s3", false)
	c.Start()

	seqEnd(t, c, "a")
	r.expect(t, "s1,s2 true; s3 false", "empty", "s1", "s1s2")

	c.SetState("s1", false)
	c.SetState("s3", true)
	seqEnd(t, c, "a")
	r.expect(t, "s1 false; s2,s3 true", "empty", "s3")
}

func TestSeqAllGatedOffDoesNotFireFailed(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a", "off"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	// the node has a callback, so the sequence matched; states just suppress it.
	// wait until the cursor is at a: an early flush would make this pass vacuously
	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 1, "after a")
	c.FlushSeq()
	r.expect(t, "matched but state-gated")
}

func TestSeqFailedListOncePerSequence(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a", "b"), r.id("ab"))
	seqBindFailed(t, c, r.id("f1"), r.id("f2"), r.id("fGated", "nope"))
	c.Start()

	// several dead codes in one sequence still fail once; gated identities stay off
	seqEnd(t, c, "z", "y", "x", "w")
	r.expect(t, "four dead codes in one sequence", "f1", "f2")

	// a dead end after a live prefix fails too
	seqEnd(t, c, "a", "z")
	r.expect(t, "dead path a,z", "f1", "f2")
}

func TestSeqFailedNotOnEmptyOrSuccess(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	c.FlushSeq()
	r.expect(t, "empty sequence")

	seqEnd(t, c, "a")
	r.expect(t, "successful sequence", "a")

	c.FlushSeq()
	r.expect(t, "empty sequence after success")
}

// CLAUDE.md: "An empty sequence (cursor still at root) fires nothing"
func TestSeqEmptySequenceIgnoresRootBindings(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, root, r.id("root"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	c.FlushSeq()
	// BUG if this fails: the batch worker fires the root node's identities when
	// cur == root (lib/classify/worker.go, _BATCH_SEQUENCE)
	r.expect(t, "BUG: empty sequence (FlushSeq with no codes) should fire nothing")
}

// CLAUDE.md: "A code or chord that hits a dead end is tried again from root."
func TestSeqDeadEndRetriesFromRoot(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqPath(root, "a") // a exists but has no child b
	seqBind(t, c, seqPath(root, "b"), r.id("b"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqSend(t, c, "a", "b")
	// b is retried from root, so the cursor should now be at root/b
	time.Sleep(seqSettleDelay)
	if n := len(c.GetCurrentCallbacks()); n != 1 {
		t.Errorf("BUG: after a,b (b not under a, but under root) the cursor should be at root/b "+
			"with 1 callback, got %d: seq.advance (lib/classify/worker.go) sets cur to nil on a dead end "+
			"instead of retrying the code from root", n)
	}
	c.FlushSeq()
	r.expect(t, "BUG: a,b should retry b from root and fire b", "b")
}

// independent of the retry rule: after a dead end, a later code starts from root
func TestSeqCodeAfterDeadPathStartsFromRoot(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "b", "c"), r.id("bc"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	// z is dead everywhere; b,c then walk from root
	seqEnd(t, c, "z", "b", "c")
	r.expect(t, "z,b,c", "bc")
}

func TestSeqConsecutiveSequencesResetCursor(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a", "b"), r.id("ab"))
	seqBind(t, c, seqPath(root, "b"), r.id("b"))
	seqBind(t, c, seqPath(root, "a", "b", "b"), r.id("abb"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqEnd(t, c, "a", "b")
	r.expect(t, "first a,b", "ab")

	// if the cursor were not reset this would walk to a/b/b
	seqEnd(t, c, "b")
	r.expect(t, "b after a,b", "b")

	seqEnd(t, c, "a", "z")
	r.expect(t, "dead a,z", "failed")

	seqEnd(t, c, "a", "b", "b")
	r.expect(t, "a,b,b after failure", "abb")
}

func TestSeqGetCurrentCallbacksTracksProgress(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a1"))
	seqPath(root, "a", "b") // unbound middle node
	seqBind(t, c, seqPath(root, "a", "b", "c"), r.id("abc1"), r.id("abc2"), seqID{})
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqWaitCallbacks(t, c, 0, "at root")

	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 1, "after a")

	seqSend(t, c, "b")
	seqWaitCallbacks(t, c, 0, "after a,b (unbound node)")

	seqSend(t, c, "c")
	seqWaitCallbacks(t, c, 2, "after a,b,c (nil callback skipped)")

	for _, cb := range c.GetCurrentCallbacks() {
		if cb == nil {
			t.Errorf("GetCurrentCallbacks returned a nil callback")
		}
	}

	c.FlushSeq()
	seqWaitCallbacks(t, c, 0, "after FlushSeq (back at root)")
	r.expect(t, "a,b,c", "abc1", "abc2")

	// a dead path reads as root
	seqSend(t, c, "z")
	time.Sleep(seqSettleDelay)
	if n := len(c.GetCurrentCallbacks()); n != 0 {
		t.Errorf("after dead code z: GetCurrentCallbacks has %d entries, want 0 (root)", n)
	}
	c.FlushSeq()
	r.expect(t, "dead z", "failed")
}

// CLAUDE.md: "Each code advance resets the Threshold timer, so a sequence ends
// after a period of inactivity": a sequence longer than Threshold overall, but
// with every gap well under it, is still one sequence
func TestSeqThresholdResetsOnEachCode(t *testing.T) {
	t.Parallel()
	const threshold = 300 * time.Millisecond
	const gap = 100 * time.Millisecond
	root := seqNewRoot()
	c := seqNew(t, root, threshold)
	r := seqNewRecorder()
	codes := []string{"a", "b", "c", "d", "e"}
	seqBind(t, c, seqPath(root, codes...), r.id("abcde"))
	for i := range codes {
		seqBind(t, c, seqPath(root, codes[:i]...), r.id("prefix"+strings.Join(codes[:i], "")))
	}
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	start := time.Now()
	for i, code := range codes {
		if i > 0 {
			time.Sleep(gap)
		}
		seqSend(t, c, code)
	}
	if el := time.Since(start); el <= threshold {
		t.Fatalf("setup: sending took %v, must exceed Threshold %v", el, threshold)
	}
	r.expect(t, "5 codes 100ms apart, Threshold 300ms", "abcde")
}

// FlushSeq ends the sequence before Threshold; the still-armed timer firing
// later must not end (and fire) the same sequence a second time
func TestSeqFlushBeforeThresholdNoDoubleFire(t *testing.T) {
	t.Parallel()
	const threshold = 200 * time.Millisecond
	root := seqNewRoot()
	c := seqNew(t, root, threshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 1, "after a")
	c.FlushSeq()
	r.expect(t, "a then FlushSeq", "a")

	// past the threshold of the last code: the timer fires on an empty sequence
	time.Sleep(threshold)
	r.expect(t, "after the stale Threshold timer")
}

// states are checked when the sequence ends, not when its codes arrive
func TestSeqStatesCheckedAtSequenceEnd(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a", "s"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	// false while the code arrives, true by the end
	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 1, "after a (s false)")
	c.SetState("s", true)
	c.FlushSeq()
	r.expect(t, "s turned true before the end", "a")

	// true while the code arrives, false by the end: gated off, still a match
	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 1, "after a (s true)")
	c.SetState("s", false)
	c.FlushSeq()
	r.expect(t, "s turned false before the end")
}

// fireSatisfied: "all checked against the same states". A callback that sets a
// state cannot enable another identity of the same sequence end
func TestSeqStatesSnapshotPerSequenceEnd(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, seqLongThreshold)
	r := seqNewRecorder()
	n := seqPath(root, "a")
	setter := seqID{Callback: func(tp *seqTP) {
		tp.SetState("s", true)
		r.ch <- "setter"
	}}
	seqBind(t, c, n, setter, r.id("gated", "s"))
	seqBindFailed(t, c, r.id("failed"))
	c.Start()

	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 2, "after a")
	c.FlushSeq()
	r.expect(t, "first a: s false at the end", "setter")
	if !c.GetState("s") {
		t.Fatalf("setter callback did not set s")
	}

	seqSend(t, c, "a")
	seqWaitCallbacks(t, c, 2, "after second a")
	c.FlushSeq()
	r.expect(t, "second a: s true at the end", "setter", "gated")
}

// the failed list fires once per failed sequence, also when Threshold ends it,
// and the failed list itself is state-gated at the end of the sequence
func TestSeqFailedOncePerSequenceOnThreshold(t *testing.T) {
	t.Parallel()
	root := seqNewRoot()
	c := seqNew(t, root, 100*time.Millisecond)
	r := seqNewRecorder()
	seqBind(t, c, seqPath(root, "a"), r.id("a"))
	seqBindFailed(t, c, r.id("failed"), r.id("failedS", "s"))
	c.Start()

	seqSend(t, c, "z", "y", "x")
	r.expect(t, "three dead codes, Threshold end", "failed")

	c.SetState("s", true)
	seqSend(t, c, "z")
	r.expect(t, "dead z with s true", "failed", "failedS")

}
