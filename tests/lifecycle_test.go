package tests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// ---- helpers ---------------------------------------------------------------

type lifeClassifier = classify.Classifier[string, string]
type lifeTrie = classify.Trie[string, string]
type lifeIdentity = classify.Identity[string, string]
type lifeTP = classify.TrustedProcesser[string, string]

const lifeWait = 5 * time.Second

func lifeNewRoot() *lifeTrie {
	return trie.New[string, []lifeIdentity]()
}

// root with a single child under key; returns root and that child
func lifeRootWithChild(key string) (*lifeTrie, *lifeTrie) {
	root := lifeNewRoot()
	root.SetChild(key)
	child, ok := root.GetChild(key)
	if !ok {
		panic("lifeRootWithChild: child missing")
	}
	return root, child
}

// an identity whose callback reports on the returned channel
func lifeSignalIdentity() (lifeIdentity, chan struct{}) {
	fired := make(chan struct{}, 64)
	return lifeIdentity{Callback: func(*lifeTP) { fired <- struct{}{} }}, fired
}

func lifeSettings(buf int, m classify.FullBufferMethod, threshold time.Duration) classify.ClassifierSettings {
	return classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: buf, FullBufferMethod: m, Threshold: threshold},
	}
}

// waits on a done chan; reports whether it closed in time
func lifeWaitClosed(ch <-chan struct{}, d time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(d):
		return false
	}
}

// Stop and require its done chan to close
func lifeStop(t *testing.T, c *lifeClassifier) {
	t.Helper()
	if !lifeWaitClosed(c.Stop(), lifeWait) {
		t.Errorf("BUG: Stop()'s done channel did not close within %v", lifeWait)
	}
}

// Start and register a Stop in cleanup
func lifeStart(t *testing.T, c *lifeClassifier) {
	t.Helper()
	c.Start()
	t.Cleanup(func() { lifeStop(t, c) })
}

// stop c at cleanup even if never started (bounded, never hangs)
func lifeCleanupStop(t *testing.T, c *lifeClassifier) {
	t.Cleanup(func() { lifeWaitClosed(c.Stop(), lifeWait) })
}

func lifeExpectFire(t *testing.T, fired <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-fired:
	case <-time.After(lifeWait):
		t.Fatalf("callback did not fire within %v: %s", lifeWait, what)
	}
}

// poll until cond holds or timeout
func lifeEventually(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(time.Millisecond)
	}
}

// run f in a goroutine and report whether it returned within d
func lifeReturnsWithin(d time.Duration, f func()) bool {
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	return lifeWaitClosed(done, d)
}

var lifeLabelSeq atomic.Int64

// counts goroutines that carry label lifeleak=id and are running classify code.
// pprof labels are inherited by child goroutines, so this is unaffected by
// parallel tests (unlike runtime.NumGoroutine)
func lifeCountLabelled(id string) int {
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
	want := fmt.Sprintf("%q:%q", "lifeleak", id)
	n := 0
	for _, block := range strings.Split(buf.String(), "\n\n") {
		if !strings.Contains(block, want) || !strings.Contains(block, "seq-events/lib/classify.") {
			continue
		}
		head, _, _ := strings.Cut(block, " @ ")
		head = strings.TrimSpace(head[strings.LastIndex(head, "\n")+1:])
		if k, err := strconv.Atoi(head); err == nil {
			n += k
		}
	}
	return n
}

// runs f with a unique pprof label; returns the label id
func lifeLabelled(f func(id string)) {
	id := "L" + strconv.FormatInt(lifeLabelSeq.Add(1), 10)
	pprof.Do(context.Background(), pprof.Labels("lifeleak", id), func(context.Context) { f(id) })
}

// ---- Start/Stop ordering ---------------------------------------------------

func TestLifeStopBeforeStart(t *testing.T) {
	t.Parallel()
	c := classify.With[string, string](nil, lifeSettings(4, classify.DROP, time.Hour))
	for i := range 2 {
		if !lifeWaitClosed(c.Stop(), lifeWait) {
			t.Fatalf("Stop #%d before Start: done did not close", i)
		}
	}
	root, child := lifeRootWithChild("a")
	c = classify.With(root, lifeSettings(4, classify.DROP, time.Hour))
	c.Stop()
	// still bindable and usable afterwards
	id, fired := lifeSignalIdentity()
	if err := c.Bind(child, id); err != nil {
		t.Fatal(err)
	}
	lifeStart(t, c)
	if err := c.Send("a"); err != nil {
		t.Fatal(err)
	}
	if !lifeEventually(lifeWait, func() bool { return len(c.GetCurrentCallbacks()) == 1 }) {
		t.Fatal("code not processed after Stop-before-Start then Start")
	}
	c.FlushSeq()
	lifeExpectFire(t, fired, "after Stop-before-Start")
}

func TestLifeRunningGatesBind(t *testing.T) {
	t.Parallel()
	root, child := lifeRootWithChild("a")
	c := classify.With(root, lifeSettings(4, classify.DROP, time.Hour))
	lifeCleanupStop(t, c)
	if err := c.Bind(child, lifeIdentity{}); err != nil {
		t.Fatalf("Bind before Start: %v", err)
	}
	c.Start()
	if err := c.Bind(child, lifeIdentity{}); !errors.Is(err, classify.ErrRunning) {
		t.Fatalf("Bind while running: got %v, want ErrRunning", err)
	}
	if err := c.BindFailed(lifeIdentity{}); !errors.Is(err, classify.ErrRunning) {
		t.Fatalf("BindFailed while running: got %v, want ErrRunning", err)
	}
	if err := c.Unbind(child); !errors.Is(err, classify.ErrRunning) {
		t.Fatalf("Unbind while running: got %v, want ErrRunning", err)
	}
	if err := c.UnbindFailed(); !errors.Is(err, classify.ErrRunning) {
		t.Fatalf("UnbindFailed while running: got %v, want ErrRunning", err)
	}
	// (bind_test.go covers the refused calls changing nothing)
	done := c.Stop()
	// Stop clears the running state as soon as it returns
	if err := c.Bind(child, lifeIdentity{}); err != nil {
		t.Fatalf("Bind right after Stop: %v", err)
	}
	if !lifeWaitClosed(done, lifeWait) {
		t.Fatal("Stop done did not close")
	}
}

func TestLifeRepeatedStop(t *testing.T) {
	t.Parallel()
	root, child := lifeRootWithChild("a")
	c := classify.With(root, lifeSettings(4, classify.DROP, time.Hour))
	lifeCleanupStop(t, c)
	c.Start()
	d1, d2, d3 := c.Stop(), c.Stop(), c.Stop()
	for i, d := range []chan struct{}{d1, d2, d3} {
		if !lifeWaitClosed(d, lifeWait) {
			t.Fatalf("Stop #%d: done did not close", i+1)
		}
	}
	if err := c.Bind(child, lifeIdentity{}); err != nil {
		t.Fatalf("Bind after repeated Stop: %v", err)
	}
}

func TestLifeRepeatedStartKeepsOneRun(t *testing.T) {
	t.Parallel()
	lifeLabelled(func(lbl string) {
		root, child := lifeRootWithChild("a")
		// Workers > 1 buffers codes in pending, invisible until the sequence
		// ends; a short threshold (reset after the code is queued) ends it
		conf := lifeSettings(8, classify.DROP, 20*time.Millisecond)
		conf.Workers = 3
		c := classify.With(root, conf)
		id, fired := lifeSignalIdentity()
		if err := c.Bind(child, id); err != nil {
			t.Fatal(err)
		}
		c.Start()
		// a goroutine that has not been scheduled yet shows no classify frame,
		// so take the count once it is non-zero and has stopped changing
		single, stable := 0, 0
		if !lifeEventually(lifeWait, func() bool {
			n := lifeCountLabelled(lbl)
			if n > 0 && n == single {
				stable++
			} else {
				single, stable = n, 0
			}
			return stable >= 20
		}) {
			t.Fatalf("after Start: classify goroutine count never settled (last %d)", single)
		}
		c.Start()
		c.Start()
		// Start waits out the previous run, so only one run's workers exist:
		// the same number as after a single Start
		if !lifeEventually(lifeWait, func() bool { return lifeCountLabelled(lbl) == single }) {
			t.Errorf("after 3x Start: %d classify goroutines, want %d (as after one Start)", lifeCountLabelled(lbl), single)
		}
		if err := c.Send("a"); err != nil {
			t.Fatal(err)
		}
		lifeExpectFire(t, fired, "after repeated Start")
		select {
		case <-fired:
			t.Error("callback fired twice for one sequence after repeated Start")
		case <-time.After(50 * time.Millisecond):
		}
		lifeStop(t, c)
		if !lifeEventually(lifeWait, func() bool { return lifeCountLabelled(lbl) == 0 }) {
			t.Errorf("after Stop: %d classify goroutines remain", lifeCountLabelled(lbl))
		}
	})
}

func TestLifeStartStopCycles(t *testing.T) {
	t.Parallel()
	root, child := lifeRootWithChild("a")
	c := classify.With(root, lifeSettings(8, classify.DROP, time.Hour))
	id, fired := lifeSignalIdentity()
	if err := c.Bind(child, id); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		c.Start()
		if !lifeWaitClosed(c.Stop(), lifeWait) {
			t.Fatalf("cycle %d: Stop done did not close", i)
		}
	}
	lifeStart(t, c)
	if err := c.Send("a"); err != nil {
		t.Fatal(err)
	}
	if !lifeEventually(lifeWait, func() bool { return len(c.GetCurrentCallbacks()) == 1 }) {
		t.Fatal("code not processed after cycles")
	}
	c.FlushSeq()
	lifeExpectFire(t, fired, "after Start/Stop cycles")
}

// a done chan from an earlier Stop must close even if Start begins a new run
func TestLifeStopDoneIndependentOfNextRun(t *testing.T) {
	t.Parallel()
	c := classify.With[string, string](nil, lifeSettings(8, classify.DROP, time.Hour))
	c.Start()
	d1 := c.Stop()
	c.Start()
	t.Cleanup(func() { lifeStop(t, c) })
	if !lifeWaitClosed(d1, lifeWait) {
		t.Fatal("first run's done did not close after a new Start")
	}
}

// ---- goroutine leaks -------------------------------------------------------

func TestLifeNoGoroutineLeak(t *testing.T) {
	t.Parallel()
	lifeLabelled(func(lbl string) {
		root, child := lifeRootWithChild("a")
		conf := lifeSettings(64, classify.DROP, 5*time.Millisecond)
		conf.Workers = 4
		c := classify.With(root, conf)
		var hits atomic.Int64
		if err := c.Bind(child, lifeIdentity{Callback: func(*lifeTP) { hits.Add(1) }}); err != nil {
			t.Fatal(err)
		}
		for range 5 {
			c.Start()
			for range 10 {
				_ = c.Send("a")
			}
			c.FlushSeq()
			c.FlushAccum()
			if !lifeWaitClosed(c.Stop(), lifeWait) {
				t.Fatal("Stop done did not close")
			}
		}
		// callbacks run in their own goroutines (classify.Fire); let them finish too
		if !lifeEventually(lifeWait, func() bool { return lifeCountLabelled(lbl) == 0 }) {
			var buf bytes.Buffer
			_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
			t.Fatalf("leaked %d classify goroutines after Stop:\n%s", lifeCountLabelled(lbl), buf.String())
		}
	})
}

func TestLifeConcurrentStartStop(t *testing.T) {
	t.Parallel()
	lifeLabelled(func(lbl string) {
		conf := lifeSettings(16, classify.DROP, time.Millisecond)
		conf.Workers = 2
		c := classify.With[string, string](nil, conf)
		var wg sync.WaitGroup
		var stuck atomic.Int64
		for g := range 4 {
			wg.Go(func() {
				for i := range 25 {
					if (g+i)%2 == 0 {
						c.Start()
					} else if !lifeWaitClosed(c.Stop(), lifeWait) {
						stuck.Add(1)
					}
					_ = c.Send("x")
					c.FlushSeq()
				}
			})
		}
		if !lifeReturnsWithin(30*time.Second, wg.Wait) {
			t.Fatal("concurrent Start/Stop deadlocked")
		}
		if stuck.Load() != 0 {
			t.Errorf("%d Stop done channels never closed", stuck.Load())
		}
		if !lifeWaitClosed(c.Stop(), lifeWait) {
			t.Fatal("final Stop done did not close")
		}
		if !lifeEventually(lifeWait, func() bool { return lifeCountLabelled(lbl) == 0 }) {
			t.Fatalf("leaked %d classify goroutines", lifeCountLabelled(lbl))
		}
	})
}

// Stop must end the run (and Stop's done must close) even when a collector is
// stuck pushing to a full HANG accumulator.
//
// The blocked collector leaks for the rest of the test binary. It is started
// outside lifeLabelled, so it carries no "lifeleak" pprof label and cannot be
// counted by the label-scoped leak checks of parallel tests. It holds no lock
// (accumulate runs before processEvent would take mx). Otherwise the run never ends, the
// next Start blocks forever in wg.Wait while holding the lifecycle lock, and
// Bind/Stop then block too.
func TestLifeStopWithFullHangAccumulator(t *testing.T) {
	t.Parallel()
	conf := lifeSettings(1, classify.HANG, time.Hour)
	conf.Accumulator = classify.Settings{BufferSize: 1, FullBufferMethod: classify.HANG, Threshold: time.Hour}
	c := classify.With[string, string](nil, conf)
	c.Start()
	// event buffer of 1: when the 3rd Send returns, "b" has been taken by the
	// collector, which is now blocked pushing "b" into the full accumulator
	if !lifeReturnsWithin(lifeWait, func() {
		_ = c.Send("a")
		_ = c.Send("b")
		_ = c.Send("c")
	}) {
		t.Fatal("Sends did not complete")
	}
	if !lifeWaitClosed(c.Stop(), 2*time.Second) {
		t.Errorf("BUG: Stop()'s done never closes while a collector is blocked on a full HANG " +
			"accumulator (worker.go:185 accumulate: `c.accum <- code` does not select on dead); expected the run to " +
			"end, actual: workers leak and a later Start() would deadlock in wg.Wait holding c.life")
	}
}

// ---- Send ------------------------------------------------------------------

func TestLifeSendDropFull(t *testing.T) {
	t.Parallel()
	c := classify.With[string, string](nil, lifeSettings(2, classify.DROP, time.Hour))
	lifeCleanupStop(t, c)
	// stopped: nothing drains, so the buffer fills
	for i := range 2 {
		if err := c.Send("x"); err != nil {
			t.Fatalf("Send #%d with room: %v", i, err)
		}
	}
	for i := range 3 {
		if err := c.Send("x"); !errors.Is(err, classify.ErrFullBuffer) {
			t.Fatalf("Send on full DROP buffer (#%d): got %v, want ErrFullBuffer", i, err)
		}
	}
	c.Start()
	// the collector drains the buffer, so DROP sends succeed again
	if !lifeEventually(lifeWait, func() bool { return c.Send("y") == nil }) {
		t.Fatal("DROP Send still failing after Start drained the buffer")
	}
}

func TestLifeSendHangBlocksUntilDrained(t *testing.T) {
	t.Parallel()
	c := classify.With[string, string](nil, lifeSettings(1, classify.HANG, time.Hour))
	lifeCleanupStop(t, c)
	if err := c.Send("x"); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { res <- c.Send("y") }()
	select {
	case err := <-res:
		t.Fatalf("HANG Send on a full buffer returned (%v) while nothing drains", err)
	case <-time.After(100 * time.Millisecond):
	}
	c.Start()
	select {
	case err := <-res:
		if err != nil {
			t.Fatalf("HANG Send returned %v after drain, want nil", err)
		}
	case <-time.After(lifeWait):
		t.Fatal("HANG Send still blocked after Start drained the buffer")
	}
}

func TestLifeSendOverride(t *testing.T) {
	t.Parallel()

	t.Run("DropOnHangClassifier", func(t *testing.T) {
		t.Parallel()
		c := classify.With[string, string](nil, lifeSettings(1, classify.HANG, time.Hour))
		lifeCleanupStop(t, c)
		if err := c.Send("x"); err != nil {
			t.Fatal(err)
		}
		var err error
		if !lifeReturnsWithin(lifeWait, func() { err = c.Send("y", classify.DROP) }) {
			t.Fatal("Send with DROP override blocked on a full buffer")
		}
		if !errors.Is(err, classify.ErrFullBuffer) {
			t.Fatalf("DROP override on full buffer: got %v, want ErrFullBuffer", err)
		}
	})

	t.Run("HangOnDropClassifier", func(t *testing.T) {
		t.Parallel()
		c := classify.With[string, string](nil, lifeSettings(1, classify.DROP, time.Hour))
		lifeCleanupStop(t, c)
		if err := c.Send("x"); err != nil {
			t.Fatal(err)
		}
		if err := c.Send("y"); !errors.Is(err, classify.ErrFullBuffer) {
			t.Fatalf("default DROP: got %v, want ErrFullBuffer", err)
		}
		res := make(chan error, 1)
		go func() { res <- c.Send("y", classify.HANG) }()
		select {
		case err := <-res:
			t.Fatalf("HANG override returned (%v) on a full buffer", err)
		case <-time.After(100 * time.Millisecond):
		}
		c.Start()
		select {
		case err := <-res:
			if err != nil {
				t.Fatalf("HANG override: %v", err)
			}
		case <-time.After(lifeWait):
			t.Fatal("HANG override still blocked after Start")
		}
	})

	t.Run("FlushRejected", func(t *testing.T) {
		t.Parallel()
		for _, base := range []classify.FullBufferMethod{classify.DROP, classify.HANG} {
			c := classify.With[string, string](nil, lifeSettings(1, base, time.Hour))
			lifeCleanupStop(t, c)
			// empty buffer: still rejected, and nothing is enqueued
			for _, m := range []classify.FullBufferMethod{classify.FLUSH} {
				var err error
				if !lifeReturnsWithin(lifeWait, func() { err = c.Send("x", m) }) {
					t.Fatalf("base %v: Send override %v blocked", base, m)
				}
				if !errors.Is(err, classify.ErrUnsupportedMethod) {
					t.Fatalf("base %v: Send override %v on empty buffer: got %v, want ErrUnsupportedMethod", base, m, err)
				}
			}
			if err := c.Send("x", classify.DROP); err != nil {
				t.Fatalf("base %v: rejected Send enqueued something (buffer now full): %v", base, err)
			}
			// full buffer: rejected, not blocking
			var err error
			if !lifeReturnsWithin(lifeWait, func() { err = c.Send("x", classify.FLUSH) }) {
				t.Fatalf("base %v: FLUSH Send blocked on full buffer", base)
			}
			if !errors.Is(err, classify.ErrUnsupportedMethod) {
				t.Fatalf("base %v: FLUSH on full buffer: got %v, want ErrUnsupportedMethod", base, err)
			}
		}
	})
}

// ---- With / NewClassifier --------------------------------------------------

func lifeExpectPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Errorf("%s: expected panic", what)
		}
	}()
	f()
}

func TestLifeWithPanics(t *testing.T) {
	t.Parallel()
	lifeExpectPanic(t, "Processor FLUSH", func() {
		classify.With[string, string](nil, lifeSettings(4, classify.FLUSH, time.Hour))
	})
	// With validates sizes: Processor.BufferSize <= 0 panics
	for _, size := range []int{0, -1} {
		lifeExpectPanic(t, fmt.Sprintf("Processor.BufferSize=%d", size), func() {
			classify.With[string, string](nil, lifeSettings(size, classify.DROP, time.Hour))
		})
	}
	// FLUSH is fine for the accumulator
	conf := lifeSettings(4, classify.DROP, time.Hour)
	conf.Accumulator = classify.Settings{BufferSize: 4, FullBufferMethod: classify.FLUSH, Threshold: time.Hour}
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("With panicked on Accumulator FLUSH: %v", r)
			}
		}()
		c := classify.With[string, string](nil, conf)
		lifeWaitClosed(c.Stop(), lifeWait)
	}()
}

// Only documented defaults are asserted: NewClassifier uses root[0] (a fresh
// trie when absent/nil), Workers defaults to 1, and a sequence ends by itself
// after a period of inactivity (Threshold). The concrete buffer size, buffer
// method and threshold value live only in _DEFAULT_SETTINGS and are
// deliberately not pinned here.
func TestLifeNewClassifierDefaults(t *testing.T) {
	t.Parallel()
	root, child := lifeRootWithChild("a")
	c := classify.NewClassifier(root)
	id, fired := lifeSignalIdentity()
	if err := c.Bind(child, id); err != nil {
		t.Fatal(err)
	}
	lifeStart(t, c)
	start := time.Now()
	if err := c.Send("a"); err != nil {
		t.Fatal(err)
	}
	// no FlushSeq: the default Threshold must end the sequence on its own.
	// With the default single worker and no accumulator the cursor advances
	// straight away, so progress is visible while the sequence is open
	sawProgress := false
	deadline := time.After(lifeWait)
wait:
	for {
		select {
		case <-fired:
			break wait
		case <-deadline:
			t.Fatalf("default classifier did not end the sequence by inactivity within %v", lifeWait)
		default:
			if !sawProgress && len(c.GetCurrentCallbacks()) == 1 {
				sawProgress = true
			}
			time.Sleep(time.Millisecond)
		}
	}
	// only demand visible progress if the sequence stayed open long enough to poll it
	if elapsed := time.Since(start); !sawProgress && elapsed > 100*time.Millisecond {
		t.Errorf("cursor showed no progress during a %v-long sequence (default should be 1 worker, no accumulator)", elapsed)
	}

	// nil root / no root: a usable classifier over a fresh trie
	for _, c2 := range []*lifeClassifier{classify.NewClassifier[string, string](), classify.NewClassifier[string, string](nil)} {
		c2.Start()
		if !lifeReturnsWithin(lifeWait, func() {
			if err := c2.Send("zzz"); err != nil {
				t.Errorf("Send on NewClassifier with no root: %v", err)
			}
		}) {
			t.Error("Send on a running default classifier blocked")
		}
		c2.FlushSeq()
		if !lifeWaitClosed(c2.Stop(), lifeWait) {
			t.Error("Stop done did not close for NewClassifier with no root")
		}
	}
}

// ---- FlushSeq / FlushAccum -------------------------------------------------

func TestLifeFlushNeverBlocks(t *testing.T) {
	t.Parallel()
	conf := lifeSettings(8, classify.DROP, time.Hour)
	conf.Accumulator = classify.Settings{BufferSize: 8, FullBufferMethod: classify.DROP, Threshold: time.Hour}
	for _, withAccum := range []bool{false, true} {
		cf := conf
		if !withAccum {
			cf.Accumulator = classify.Settings{}
		}
		c := classify.With[string, string](nil, cf)
		lifeCleanupStop(t, c)
		hammer := func() {
			var wg sync.WaitGroup
			for range 4 {
				wg.Go(func() {
					for range 200 {
						c.FlushSeq()
						c.FlushAccum()
					}
				})
			}
			wg.Wait()
		}
		if !lifeReturnsWithin(lifeWait, hammer) {
			t.Fatalf("accum=%v: FlushSeq/FlushAccum blocked while stopped", withAccum)
		}
		c.Start()
		if !lifeReturnsWithin(lifeWait, hammer) {
			t.Fatalf("accum=%v: FlushSeq/FlushAccum blocked while running", withAccum)
		}
		if !lifeWaitClosed(c.Stop(), lifeWait) {
			t.Fatalf("accum=%v: Stop done did not close", withAccum)
		}
		if !lifeReturnsWithin(lifeWait, hammer) {
			t.Fatalf("accum=%v: FlushSeq/FlushAccum blocked after Stop", withAccum)
		}
	}
}

func TestLifeFlushSeqWhileStoppedHonoured(t *testing.T) {
	t.Parallel()
	root, child := lifeRootWithChild("a")
	c := classify.With(root, lifeSettings(8, classify.DROP, time.Hour))
	id, fired := lifeSignalIdentity()
	if err := c.Bind(child, id); err != nil {
		t.Fatal(err)
	}
	lifeStart(t, c)
	if err := c.Send("a"); err != nil {
		t.Fatal(err)
	}
	if !lifeEventually(lifeWait, func() bool { return len(c.GetCurrentCallbacks()) == 1 }) {
		t.Fatal("code not processed")
	}
	lifeStop(t, c)
	select {
	case <-fired:
		t.Fatal("fired before any flush")
	default:
	}
	for range 3 {
		c.FlushSeq() // merged into one pending request
	}
	select {
	case <-fired:
		t.Fatal("flush ran while stopped")
	case <-time.After(50 * time.Millisecond):
	}
	c.Start()
	lifeExpectFire(t, fired, "FlushSeq requested while stopped, after Start")
	if !lifeEventually(lifeWait, func() bool { return len(c.GetCurrentCallbacks()) == 0 }) {
		t.Error("cursor not reset to root after the flush")
	}
}

func TestLifeFlushAccumWhileStoppedHonoured(t *testing.T) {
	t.Parallel()
	root := lifeNewRoot()
	root.SetChord(trie.SetOf("a", "b"))
	chordNode, ok := root.GetChord(trie.SetOf("a", "b"))
	if !ok {
		t.Fatal("chord node missing")
	}
	conf := lifeSettings(1, classify.HANG, time.Hour)
	conf.Accumulator = classify.Settings{BufferSize: 8, FullBufferMethod: classify.DROP, Threshold: time.Hour}
	c := classify.With(root, conf)
	id, fired := lifeSignalIdentity()
	if err := c.Bind(chordNode, id); err != nil {
		t.Fatal(err)
	}
	lifeStart(t, c)
	// event buffer of 1: when the 4th Send returns, the collector has taken the
	// 3rd code, so "a" and "b" have both been pushed into the accumulator
	if !lifeReturnsWithin(lifeWait, func() {
		for _, code := range []string{"a", "b", "a", "a"} {
			_ = c.Send(code)
		}
	}) {
		t.Fatal("Sends did not complete")
	}
	lifeStop(t, c)
	if n := len(c.GetCurrentCallbacks()); n != 0 {
		t.Fatalf("chord applied before any accumulate flush (%d callbacks)", n)
	}
	for range 3 {
		c.FlushAccum()
	}
	c.Start()
	if !lifeEventually(lifeWait, func() bool { return len(c.GetCurrentCallbacks()) == 1 }) {
		t.Fatal("FlushAccum requested while stopped was not honoured after Start")
	}
	c.FlushSeq()
	lifeExpectFire(t, fired, "chord after FlushAccum requested while stopped")
}
