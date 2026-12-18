package tests

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// ---- helpers (all prefixed with bind) ----

type bindTrie = classify.Trie[int, string]
type bindID = classify.Identity[int, string]
type bindClassifier = classify.Classifier[int, string]

const bindWait = 2 * time.Second

func bindNewTrie() *bindTrie {
	return trie.New[int, []bindID]()
}

func bindConf(maxBindings int) classify.ClassifierSettings {
	return classify.ClassifierSettings{
		Workers:     1,
		MaxBindings: maxBindings,
		Processor: classify.Settings{
			BufferSize:       16,
			FullBufferMethod: classify.HANG,
			Threshold:        20 * time.Millisecond,
		},
	}
}

// an identity tagged by Activate[0]; its callback (if ch != nil) sends the tag
func bindTagged(tag int, ch chan<- int) bindID {
	id := bindID{Activate: []int{tag}}
	if ch != nil {
		id.Callback = func(*classify.TrustedProcesser[int, string]) { ch <- tag }
	}
	return id
}

// tags of the identities currently bound at node, in order
func bindTags(node *bindTrie) []int {
	ids, _ := node.Value()
	tags := make([]int, 0, len(ids))
	for _, id := range ids {
		tags = append(tags, id.Activate[0])
	}
	return tags
}

func bindExpectTags(t *testing.T, node *bindTrie, want ...int) {
	t.Helper()
	if want == nil {
		want = []int{}
	}
	if got := bindTags(node); !slices.Equal(got, want) {
		t.Fatalf("node bindings = %v, want %v", got, want)
	}
}

func bindExpectErr(t *testing.T, got, want error, what string) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: err = %v, want %v", what, got, want)
	}
}

// start c and stop it (waiting for its workers) when the test ends
func bindStart(t *testing.T, c *bindClassifier) {
	t.Helper()
	c.Start()
	t.Cleanup(func() { bindStopWait(t, c) })
}

func bindStopWait(t *testing.T, c *bindClassifier) {
	t.Helper()
	select {
	case <-c.Stop():
	case <-time.After(bindWait):
		t.Errorf("Stop: workers did not exit within %v", bindWait)
	}
}

// receive exactly n tags from ch, then make sure no more arrive for a short while
func bindCollect(t *testing.T, ch <-chan int, n int) []int {
	t.Helper()
	got := make([]int, 0, n)
	deadline := time.After(bindWait)
	for len(got) < n {
		select {
		case v := <-ch:
			got = append(got, v)
		case <-deadline:
			t.Fatalf("timed out: got %v, wanted %d callbacks", got, n)
		}
	}
	select {
	case v := <-ch:
		t.Fatalf("unexpected extra callback %d (already got %v)", v, got)
	case <-time.After(100 * time.Millisecond):
	}
	slices.Sort(got)
	return got
}

// run one sequence that ends on a dead path (code 999 has no node), so the
// failed list fires; returns the sorted tags that fired
func bindFireFailed(t *testing.T, c *bindClassifier, ch <-chan int, n int) []int {
	t.Helper()
	if err := c.Send(999); err != nil {
		t.Fatalf("Send: %v", err)
	}
	c.FlushSeq() // the Threshold timer covers a flush that beats the code
	return bindCollect(t, ch, n)
}

// ---- node bindings ----

func TestBindAppendsInOrder(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	root.SetChild(1)
	node, _ := root.GetChild(1)
	c := classify.With(root, bindConf(0))

	if _, ok := node.Value(); ok {
		t.Fatalf("fresh node should have no value")
	}
	for i := range 3 {
		if err := c.Bind(node, bindTagged(i, nil)); err != nil {
			t.Fatalf("Bind %d: %v", i, err)
		}
	}
	bindExpectTags(t, node, 0, 1, 2)
	if _, ok := node.Value(); !ok {
		t.Fatalf("bound node should report a valid value")
	}
	bindExpectTags(t, root) // other nodes untouched
}

func TestBindPreservesExistingValue(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	root.SetChild(1, []bindID{bindTagged(10, nil)})
	node, _ := root.GetChild(1)
	c := classify.With(root, bindConf(0))

	if err := c.Bind(node, bindTagged(11, nil)); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	bindExpectTags(t, node, 10, 11)
}

// MaxBindings caps the identities at a node, including ones the caller put
// there with SetValue before handing the trie over
func TestBindMaxBindingsCountsPresetValue(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	root.SetChild(1, []bindID{bindTagged(10, nil), bindTagged(11, nil)})
	node, _ := root.GetChild(1)
	c := classify.With(root, bindConf(2))
	bindExpectErr(t, c.Bind(node, bindTagged(12, nil)), classify.ErrBindLimit, "Bind onto a preset full node")
	bindExpectTags(t, node, 10, 11)
}

func TestBindMaxBindingsPositive(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(2))

	for i := range 2 {
		if err := c.Bind(root, bindTagged(i, nil)); err != nil {
			t.Fatalf("Bind %d: %v", i, err)
		}
	}
	bindExpectErr(t, c.Bind(root, bindTagged(2, nil)), classify.ErrBindLimit, "Bind over cap")
	bindExpectTags(t, root, 0, 1) // unchanged by the refused Bind

	// the cap is per node
	root.SetChild(5)
	other, _ := root.GetChild(5)
	if err := c.Bind(other, bindTagged(50, nil)); err != nil {
		t.Fatalf("Bind on other node: %v", err)
	}

	// removing one makes room again
	if err := c.Unbind(root, 0); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	if err := c.Bind(root, bindTagged(3, nil)); err != nil {
		t.Fatalf("Bind after Unbind: %v", err)
	}
	bindExpectTags(t, root, 1, 3)
	bindExpectErr(t, c.Bind(root, bindTagged(4, nil)), classify.ErrBindLimit, "Bind over cap again")
}

func TestBindMaxBindingsOne(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(1))
	if err := c.Bind(root, bindTagged(0, nil)); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	bindExpectErr(t, c.Bind(root, bindTagged(1, nil)), classify.ErrBindLimit, "second Bind")
	bindExpectTags(t, root, 0)
}

func TestBindMaxBindingsUnbounded(t *testing.T) {
	t.Parallel()
	makers := map[string]func(*bindTrie) *bindClassifier{
		"0":       func(r *bindTrie) *bindClassifier { return classify.With(r, bindConf(0)) },
		"-1":      func(r *bindTrie) *bindClassifier { return classify.With(r, bindConf(-1)) },
		"default": func(r *bindTrie) *bindClassifier { return classify.NewClassifier(r) },
	}
	for name, mk := range makers {
		root := bindNewTrie()
		c := mk(root)
		want := make([]int, 0, 20)
		for i := range 20 {
			if err := c.Bind(root, bindTagged(i, nil)); err != nil {
				t.Fatalf("MaxBindings %s: Bind %d: %v", name, i, err)
			}
			want = append(want, i)
			if err := c.BindFailed(bindTagged(i, nil)); err != nil {
				t.Fatalf("MaxBindings %s: BindFailed %d: %v", name, i, err)
			}
		}
		bindExpectTags(t, root, want...)
	}
}

func TestBindUnbindAll(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))
	for i := range 3 {
		_ = c.Bind(root, bindTagged(i, nil))
	}
	if err := c.Unbind(root); err != nil {
		t.Fatalf("Unbind(): %v", err)
	}
	bindExpectTags(t, root)

	// on an already-empty node too
	if err := c.Unbind(root); err != nil {
		t.Fatalf("Unbind() on empty: %v", err)
	}
	bindExpectTags(t, root)

	// and binding works again afterwards
	if err := c.Bind(root, bindTagged(7, nil)); err != nil {
		t.Fatalf("Bind after Unbind(): %v", err)
	}
	bindExpectTags(t, root, 7)
}

// Unbind on a node that never had bindings has nothing to remove, so it must
// leave the node exactly as it was: still without a value, the same as a
// node Bind was never called on (TestBindAppendsInOrder)
func TestBindUnbindOnUnboundNodeChangesNothing(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	root.SetChild(1)
	node, _ := root.GetChild(1)
	c := classify.With(root, bindConf(0))

	bindExpectErr(t, c.Unbind(node, 0), classify.ErrIndex, "Unbind(0) on unbound node")
	if _, ok := node.Value(); ok {
		t.Fatalf("failed Unbind(0) gave an unbound node a value")
	}
	if err := c.Unbind(node); err != nil {
		t.Fatalf("Unbind(): %v", err)
	}
	if _, ok := node.Value(); ok {
		t.Errorf("BUG: Unbind() on a node with no bindings marked it as holding a value " +
			"(Unbind calls node.SetValue(nil) even when nothing was removed)")
	}
}

func TestBindUnbindIndices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		idx  []int
		want []int
	}{
		{"first", []int{0}, []int{1, 2, 3, 4}},
		{"last", []int{4}, []int{0, 1, 2, 3}},
		{"several", []int{1, 3}, []int{0, 2, 4}},
		{"unsorted", []int{4, 0, 2}, []int{1, 3}},
		{"duplicates", []int{1, 1, 1}, []int{0, 2, 3, 4}},
		{"every index", []int{0, 1, 2, 3, 4}, []int{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := bindNewTrie()
			c := classify.With(root, bindConf(0))
			for i := range 5 {
				_ = c.Bind(root, bindTagged(i, nil))
			}
			if err := c.Unbind(root, tc.idx...); err != nil {
				t.Fatalf("Unbind(%v): %v", tc.idx, err)
			}
			bindExpectTags(t, root, tc.want...)
		})
	}
}

func TestBindUnbindOutOfRangeChangesNothing(t *testing.T) {
	t.Parallel()
	cases := [][]int{
		{3},
		{-1},
		{0, 3},  // valid then invalid
		{-1, 0}, // invalid then valid
	}
	for _, idx := range cases {
		root := bindNewTrie()
		c := classify.With(root, bindConf(0))
		for i := range 3 {
			_ = c.Bind(root, bindTagged(i, nil))
		}
		bindExpectErr(t, c.Unbind(root, idx...), classify.ErrIndex, "Unbind out of range")
		bindExpectTags(t, root, 0, 1, 2)
	}

	// any index on a node with no bindings
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))
	bindExpectErr(t, c.Unbind(root, 0), classify.ErrIndex, "Unbind on empty node")
	bindExpectTags(t, root)
}

// Bind only appends and Unbind builds a new slice, so a slice read earlier
// keeps its elements
func TestBindLeavesHandedOutSlice(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))
	var held [][]bindID
	for i := range 4 {
		_ = c.Bind(root, bindTagged(i, nil))
		v, _ := root.Value()
		held = append(held, v)
	}
	if err := c.Unbind(root, 0, 2); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	if err := c.Bind(root, bindTagged(9, nil)); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	bindExpectTags(t, root, 1, 3, 9)
	for n, v := range held {
		for i, id := range v {
			if id.Activate[0] != i || len(v) != n+1 {
				t.Fatalf("snapshot %d changed: elem %d = %d (len %d)", n, i, id.Activate[0], len(v))
			}
		}
	}
}

// ---- ErrRunning ----

func TestBindRefusedWhileRunning(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))
	_ = c.Bind(root, bindTagged(0, nil))
	_ = c.BindFailed(bindTagged(100, nil))

	c.Start()
	t.Cleanup(func() { bindStopWait(t, c) })

	bindExpectErr(t, c.Bind(root, bindTagged(1, nil)), classify.ErrRunning, "Bind")
	bindExpectErr(t, c.Unbind(root), classify.ErrRunning, "Unbind()")
	bindExpectErr(t, c.Unbind(root, 0), classify.ErrRunning, "Unbind(0)")
	bindExpectErr(t, c.BindFailed(bindTagged(101, nil)), classify.ErrRunning, "BindFailed")
	bindExpectErr(t, c.UnbindFailed(), classify.ErrRunning, "UnbindFailed()")
	bindExpectErr(t, c.UnbindFailed(0), classify.ErrRunning, "UnbindFailed(0)")
	bindExpectTags(t, root, 0)

	// a restart is still running
	c.Start()
	bindExpectErr(t, c.Bind(root, bindTagged(1, nil)), classify.ErrRunning, "Bind after restart")

	bindStopWait(t, c)
	if err := c.Bind(root, bindTagged(1, nil)); err != nil {
		t.Fatalf("Bind after Stop: %v", err)
	}
	if err := c.Unbind(root, 0); err != nil {
		t.Fatalf("Unbind after Stop: %v", err)
	}
	bindExpectTags(t, root, 1)
	if err := c.BindFailed(bindTagged(101, nil)); err != nil {
		t.Fatalf("BindFailed after Stop: %v", err)
	}
	if err := c.UnbindFailed(0); err != nil {
		t.Fatalf("UnbindFailed after Stop: %v", err)
	}

	// Stop marks it stopped immediately, before its done channel closes
	c.Start()
	done := c.Stop()
	if err := c.Bind(root, bindTagged(2, nil)); err != nil {
		t.Fatalf("Bind right after Stop (before done): %v", err)
	}
	select {
	case <-done:
	case <-time.After(bindWait):
		t.Fatalf("Stop did not finish")
	}
	bindExpectTags(t, root, 1, 2)
}

func TestBindAllowedBeforeStartAndAfterRedundantStop(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))
	bindStopWait(t, c) // Stop before Start
	bindStopWait(t, c)
	if err := c.Bind(root, bindTagged(0, nil)); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := c.BindFailed(bindTagged(1, nil)); err != nil {
		t.Fatalf("BindFailed: %v", err)
	}
}

// Bind racing Start/Stop: each call is either refused with ErrRunning or
// applied in full, and the workers never race with it. Run with -race.
//
// The toggler only flushes empty sequences, so the batch worker reads root's
// bindings under mx (that is what Bind on root races against) but never runs
// fireFailed, whose own race is TestBindFailedAfterStopRacesDrainingWorker.
// (Codes are avoided: "1,1" would end on a dead path, see
// TestSeqDeadEndRetriesFromRoot, and fail.)
func TestBindRacesStartStop(t *testing.T) {
	t.Parallel()
	root := bindNewTrie()
	c := classify.With(root, bindConf(0))

	var fired atomic.Int64
	cb := func(*classify.TrustedProcesser[int, string]) { fired.Add(1) }

	const binders, perBinder = 4, 200
	var okNode, okFailed, toggles atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})

	toggled := make(chan struct{})
	go func() {
		defer close(toggled)
		for {
			select {
			case <-stop:
				return
			default:
			}
			c.Start()
			c.FlushSeq()
			time.Sleep(100 * time.Microsecond) // stay running long enough to refuse some binds
			<-c.Stop()
			toggles.Add(1)
		}
	}()
	for g := range binders {
		wg.Go(func() {
			for i := range perBinder {
				time.Sleep(20 * time.Microsecond) // let the toggler interleave
				id := bindID{Activate: []int{g*perBinder + i}, Callback: cb}
				// root's copy has no callback: an empty sequence fires root's
				// bindings (TestSeqEmptySequenceIgnoresRootBindings), which
				// must not be counted as failed-list firings below
				switch err := c.Bind(root, bindID{Activate: id.Activate}); {
				case err == nil:
					okNode.Add(1)
				case !errors.Is(err, classify.ErrRunning):
					t.Errorf("Bind: unexpected err %v", err)
				}
				switch err := c.BindFailed(id); {
				case err == nil:
					okFailed.Add(1)
				case !errors.Is(err, classify.ErrRunning):
					t.Errorf("BindFailed: unexpected err %v", err)
				}
			}
		})
	}
	wg.Wait()
	close(stop)
	<-toggled
	bindStopWait(t, c)
	t.Logf("%d toggles; %d Bind / %d BindFailed of %d succeeded",
		toggles.Load(), okNode.Load(), okFailed.Load(), binders*perBinder)

	if got, want := len(bindTags(root)), int(okNode.Load()); got != want {
		t.Fatalf("root holds %d bindings, but %d Bind calls succeeded", got, want)
	}
	// every successful BindFailed is in the failed list: one failing sequence fires each once
	bindStart(t, c)
	time.Sleep(150 * time.Millisecond) // a flush left pending by the toggler runs now
	fired.Store(0)
	_ = c.Send(999)
	c.FlushSeq()
	want := okFailed.Load()
	deadline := time.Now().Add(bindWait)
	for fired.Load() < want && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if got := fired.Load(); got != want {
		t.Fatalf("failed list fired %d callbacks, but %d BindFailed calls succeeded", got, want)
	}
}

// Stop marks the classifier stopped at once (TestBindRefusedWhileRunning), so
// BindFailed/UnbindFailed may run while the old batch worker is still
// finishing a sequence. That worker reads the failed list (fireFailed) with
// no lock, on the assumption that it "only runs while started". With -race
// this test reports the data race.
//
// Deliberately not parallel: the race detector blames every test running at
// the time, so this one runs alone in the sequential phase.
func TestBindFailedAfterStopRacesDrainingWorker(t *testing.T) {
	t.Log("BUG (if -race reports a data race here): worker.go fireFailed reads " +
		"p.failed without mx while BindFailed/UnbindFailed write it under mx; " +
		"Stop() clears dead before the batch worker has exited")
	c := classify.With(bindNewTrie(), bindConf(0))
	_ = c.BindFailed(bindTagged(0, nil)) // no callback: firing must not create a happens-before edge
	for range 5 {
		c.Start()
		_ = c.Send(999)
		c.FlushSeq()
		time.Sleep(40 * time.Millisecond) // the failing sequence ends (flush or Threshold)
		done := c.Stop()
		if err := c.BindFailed(bindTagged(1, nil)); err != nil {
			t.Fatalf("BindFailed after Stop: %v", err)
		}
		if err := c.UnbindFailed(1); err != nil {
			t.Fatalf("UnbindFailed after Stop: %v", err)
		}
		select {
		case <-done:
		case <-time.After(bindWait):
			t.Fatalf("Stop did not finish")
		}
	}
}

// ---- failed list (observed by firing) ----

func TestBindFailedFiresAll(t *testing.T) {
	t.Parallel()
	ch := make(chan int, 16)
	c := classify.With(bindNewTrie(), bindConf(0))
	for i := range 3 {
		if err := c.BindFailed(bindTagged(i, ch)); err != nil {
			t.Fatalf("BindFailed %d: %v", i, err)
		}
	}
	bindStart(t, c)
	if got := bindFireFailed(t, c, ch, 3); !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("fired %v, want [0 1 2]", got)
	}
	// once per sequence: a second failing sequence fires them again, once each
	if got := bindFireFailed(t, c, ch, 3); !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("second sequence fired %v, want [0 1 2]", got)
	}
}

func TestBindFailedMaxBindings(t *testing.T) {
	t.Parallel()
	ch := make(chan int, 16)
	root := bindNewTrie()
	c := classify.With(root, bindConf(2))
	for i := range 2 {
		if err := c.BindFailed(bindTagged(i, ch)); err != nil {
			t.Fatalf("BindFailed %d: %v", i, err)
		}
	}
	bindExpectErr(t, c.BindFailed(bindTagged(2, ch)), classify.ErrBindLimit, "BindFailed over cap")

	// the failed list's cap is separate from node caps
	for i := range 2 {
		if err := c.Bind(root, bindTagged(10+i, nil)); err != nil {
			t.Fatalf("Bind %d with full failed list: %v", i, err)
		}
	}

	// room again after UnbindFailed
	if err := c.UnbindFailed(0); err != nil {
		t.Fatalf("UnbindFailed: %v", err)
	}
	if err := c.BindFailed(bindTagged(3, ch)); err != nil {
		t.Fatalf("BindFailed after UnbindFailed: %v", err)
	}
	bindExpectErr(t, c.BindFailed(bindTagged(4, ch)), classify.ErrBindLimit, "BindFailed over cap again")

	bindStart(t, c)
	if got := bindFireFailed(t, c, ch, 2); !slices.Equal(got, []int{1, 3}) {
		t.Fatalf("fired %v, want [1 3]", got)
	}
}

func TestBindUnbindFailedIndices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		idx  []int
		want []int
	}{
		{"unsorted", []int{3, 0}, []int{1, 2}},
		{"duplicates", []int{2, 2}, []int{0, 1, 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ch := make(chan int, 16)
			c := classify.With(bindNewTrie(), bindConf(0))
			for i := range 4 {
				_ = c.BindFailed(bindTagged(i, ch))
			}
			if err := c.UnbindFailed(tc.idx...); err != nil {
				t.Fatalf("UnbindFailed(%v): %v", tc.idx, err)
			}
			bindStart(t, c)
			if got := bindFireFailed(t, c, ch, len(tc.want)); !slices.Equal(got, tc.want) {
				t.Fatalf("fired %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBindUnbindFailedAll(t *testing.T) {
	t.Parallel()
	ch := make(chan int, 16)
	c := classify.With(bindNewTrie(), bindConf(0))
	for i := range 3 {
		_ = c.BindFailed(bindTagged(i, ch))
	}
	if err := c.UnbindFailed(); err != nil {
		t.Fatalf("UnbindFailed(): %v", err)
	}
	if err := c.UnbindFailed(); err != nil { // already empty
		t.Fatalf("UnbindFailed() on empty: %v", err)
	}
	bindExpectErr(t, c.UnbindFailed(0), classify.ErrIndex, "UnbindFailed(0) on empty")
	bindStart(t, c)
	if got := bindFireFailed(t, c, ch, 0); len(got) != 0 {
		t.Fatalf("fired %v, want nothing", got)
	}
}

func TestBindUnbindFailedOutOfRangeChangesNothing(t *testing.T) {
	t.Parallel()
	ch := make(chan int, 16)
	c := classify.With(bindNewTrie(), bindConf(0))
	for i := range 3 {
		_ = c.BindFailed(bindTagged(i, ch))
	}
	for _, idx := range [][]int{{3}, {-1}, {0, 3}} {
		bindExpectErr(t, c.UnbindFailed(idx...), classify.ErrIndex, "UnbindFailed out of range")
	}
	bindStart(t, c)
	if got := bindFireFailed(t, c, ch, 3); !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("fired %v, want [0 1 2] (failed list should be unchanged)", got)
	}
}

// Unbind on a node makes a sequence that ends there count as failed
func TestBindUnbindNodeMakesSequenceFail(t *testing.T) {
	t.Parallel()
	ch := make(chan int, 16)
	root := bindNewTrie()
	root.SetChild(1)
	node, _ := root.GetChild(1)
	c := classify.With(root, bindConf(0))
	_ = c.Bind(node, bindTagged(1, ch))
	_ = c.BindFailed(bindTagged(100, ch))

	bindStart(t, c)
	_ = c.Send(1)
	c.FlushSeq()
	if got := bindCollect(t, ch, 1); !slices.Equal(got, []int{1}) {
		t.Fatalf("bound sequence fired %v, want [1]", got)
	}
	bindStopWait(t, c)

	if err := c.Unbind(node); err != nil {
		t.Fatalf("Unbind: %v", err)
	}
	c.Start()
	_ = c.Send(1)
	c.FlushSeq()
	if got := bindCollect(t, ch, 1); !slices.Equal(got, []int{100}) {
		t.Fatalf("after Unbind fired %v, want the failed list [100]", got)
	}
}

// ---- trie root handling ----

func TestBindProvidedRootIsUsed(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"NewClassifier", "With"} {
		ch := make(chan int, 16)
		root := bindNewTrie()
		root.SetChild(1)
		node, _ := root.GetChild(1)

		var c *bindClassifier
		if name == "NewClassifier" {
			c = classify.NewClassifier(root)
		} else {
			c = classify.With(root, bindConf(0))
		}
		if err := c.Bind(node, bindTagged(1, ch)); err != nil {
			t.Fatalf("%s: Bind: %v", name, err)
		}
		bindExpectTags(t, node, 1)

		// the classifier walks the caller's trie: code 1 reaches node and fires
		bindStart(t, c)
		if err := c.Send(1); err != nil {
			t.Fatalf("%s: Send: %v", name, err)
		}
		c.FlushSeq()
		if got := bindCollect(t, ch, 1); !slices.Equal(got, []int{1}) {
			t.Fatalf("%s: fired %v, want [1]", name, got)
		}

		// later shape changes to the same trie are seen too (no copy was taken)
		bindStopWait(t, c)
		root.SetChild(2)
		n2, _ := root.GetChild(2)
		_ = c.Bind(n2, bindTagged(2, ch))
		c.Start()
		_ = c.Send(2)
		c.FlushSeq()
		if got := bindCollect(t, ch, 1); !slices.Equal(got, []int{2}) {
			t.Fatalf("%s: fired %v, want [2]", name, got)
		}
	}
}

// a nil (or missing) root gets a fresh empty trie: the classifier runs, and
// every non-empty sequence fails on it
func TestBindNilRootCreatesTrie(t *testing.T) {
	t.Parallel()
	makers := map[string]func() *bindClassifier{
		"NewClassifier()":    func() *bindClassifier { return classify.NewClassifier[int, string]() },
		"NewClassifier(nil)": func() *bindClassifier { return classify.NewClassifier[int, string](nil) },
		"With(nil)":          func() *bindClassifier { return classify.With[int, string](nil, bindConf(0)) },
	}
	for name, mk := range makers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ch := make(chan int, 16)
			c := mk()
			if err := c.BindFailed(bindTagged(7, ch)); err != nil {
				t.Fatalf("BindFailed: %v", err)
			}
			bindStart(t, c)
			if got := bindFireFailed(t, c, ch, 1); !slices.Equal(got, []int{7}) {
				t.Fatalf("fired %v, want [7]", got)
			}
		})
	}
}

// two classifiers created with nil roots keep separate failed lists (caps are per classifier)
func TestBindNilRootsAreIndependent(t *testing.T) {
	t.Parallel()
	a := classify.With[int, string](nil, bindConf(1))
	b := classify.With[int, string](nil, bindConf(1))
	if err := a.BindFailed(bindTagged(0, nil)); err != nil {
		t.Fatalf("a.BindFailed: %v", err)
	}
	if err := b.BindFailed(bindTagged(0, nil)); err != nil {
		t.Fatalf("b.BindFailed (failed lists must be per classifier): %v", err)
	}
}
