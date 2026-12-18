package tests

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"seq-events/lib/classify"
	"seq-events/lib/trie"
)

// Documented contracts from CLAUDE.md and the doc comments that no other file
// covers: flush merging, Synchronized exclusivity, TrustedProcesser parity and
// deactivation, independent callbacks, the failed list's storage, and the
// NewClassifier defaults.

type (
	contractTP   = classify.TrustedProcesser[string, string]
	contractID   = classify.Identity[string, string]
	contractTrie = classify.Trie[string, string]
	contractC    = classify.Classifier[string, string]
)

const (
	contractWait   = 3 * time.Second        // upper bound on any expected event
	contractQuiet  = 200 * time.Millisecond // window in which nothing may happen
	contractSettle = 200 * time.Millisecond // time for a start-up flush to be consumed
	contractNever  = "contract-never-set"   // a state nobody sets
)

func contractRoot() *contractTrie { return trie.New[string, []contractID]() }

func contractPath(n *contractTrie, keys ...string) *contractTrie {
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

func contractChord(n *contractTrie, keys ...string) *contractTrie {
	set := trie.SetOf(keys...)
	if child, ok := n.GetChord(set); ok {
		return child
	}
	n.SetChord(set)
	child, _ := n.GetChord(set)
	return child
}

func contractConf(threshold time.Duration) classify.ClassifierSettings {
	return classify.ClassifierSettings{
		Workers:   1,
		Processor: classify.Settings{BufferSize: 16, FullBufferMethod: classify.HANG, Threshold: threshold},
	}
}

// stop c at cleanup, waiting (bounded) for its workers
func contractCleanupStop(t *testing.T, c *contractC) {
	t.Cleanup(func() {
		select {
		case <-c.Stop():
		case <-time.After(contractWait):
			t.Errorf("Stop(): done not closed within %v", contractWait)
		}
	})
}

func contractBind(t *testing.T, c *contractC, n *contractTrie, ids ...contractID) {
	t.Helper()
	for _, id := range ids {
		if err := c.Bind(n, id); err != nil {
			t.Fatalf("Bind: %v", err)
		}
	}
}

// an identity whose callback signals ch (non-blocking)
func contractSignal(ch chan<- string, name string) contractID {
	return contractID{Callback: func(*contractTP) {
		select {
		case ch <- name:
		default:
		}
	}}
}

// visible to GetCurrentCallbacks, never fires
func contractMarker() contractID {
	return contractID{OnStates: []string{contractNever}, Callback: func(*contractTP) {}}
}

func contractSend(t *testing.T, c *contractC, codes ...string) {
	t.Helper()
	for _, code := range codes {
		if err := c.Send(code); err != nil {
			t.Fatalf("Send(%q): %v", code, err)
		}
	}
}

func contractAwaitCallbacks(t *testing.T, c *contractC, n int, what string) {
	t.Helper()
	deadline := time.Now().Add(contractWait)
	for {
		got := len(c.GetCurrentCallbacks())
		if got == n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: GetCurrentCallbacks has %d callbacks, want %d (after %v)", what, got, n, contractWait)
		}
		time.Sleep(time.Millisecond)
	}
}

// for a quiet window: GetCurrentCallbacks stays at n and nothing arrives on ch
func contractHolds(t *testing.T, c *contractC, ch <-chan string, n int, d time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		select {
		case got := <-ch:
			t.Fatalf("%s: callback %q fired", what, got)
		default:
		}
		if got := len(c.GetCurrentCallbacks()); got != n {
			t.Fatalf("%s: GetCurrentCallbacks has %d callbacks, want it to stay %d", what, got, n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func contractPanics(f func()) (r any) {
	defer func() { r = recover() }()
	f()
	return nil
}

// calls every exported method of tp with zero-value arguments; each must panic
func contractRequireAllPanic(t *testing.T, tp *contractTP, what string) {
	t.Helper()
	if tp == nil {
		t.Fatal("Fire did not run the callback")
	}
	v := reflect.ValueOf(tp)
	if v.NumMethod() == 0 {
		t.Fatal("TrustedProcesser has no exported methods")
	}
	for i := range v.NumMethod() {
		mv := v.Method(i)
		args := make([]reflect.Value, mv.Type().NumIn())
		for j := range args {
			args[j] = reflect.Zero(mv.Type().In(j))
		}
		if contractPanics(func() { mv.Call(args) }) == nil {
			t.Errorf("%s: method %s did not panic", what, v.Type().Method(i).Name)
		}
	}
}

// ---------------------------------------------------------------------------
// (1) flush requests merge into one
// ---------------------------------------------------------------------------

// CLAUDE.md: "Their channels hold one pending request, so repeated requests
// merge into one, and a request made while stopped runs on the next Start()".
// repeated FlushSeq calls while stopped must become a single flush: once it has run,
// a later code is not cut off by any leftover flush
func TestContractFlushSeqRequestsMerge(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	a := contractPath(root, "a")
	fired := make(chan string, 8)
	c := classify.With(root, contractConf(time.Hour))
	contractBind(t, c, a, contractSignal(fired, "a"))

	for range 5 {
		c.FlushSeq()
	}
	c.Start()
	contractCleanupStop(t, c)
	time.Sleep(contractSettle) // the one merged flush runs on an empty sequence

	contractSend(t, c, "a")
	contractAwaitCallbacks(t, c, 1, "cursor at a")
	contractHolds(t, c, fired, 1, contractQuiet,
		"after the merged start-up flush (a leftover flush would end the sequence)")

	// the sequence still ends on request
	c.FlushSeq()
	select {
	case got := <-fired:
		if got != "a" {
			t.Fatalf("fired %q, want a", got)
		}
	case <-time.After(contractWait):
		t.Fatalf("callback did not fire within %v of FlushSeq", contractWait)
	}
}

// same for FlushAccum: with a 1h accumulator threshold, after the merged
// start-up flush no batch lands until FlushAccum is called once more
func TestContractFlushAccumRequestsMerge(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	ab := contractChord(root, "a", "b")
	conf := contractConf(time.Hour)
	conf.Accumulator = classify.Settings{BufferSize: 8, FullBufferMethod: classify.HANG, Threshold: time.Hour}
	c := classify.With(root, conf)
	contractBind(t, c, ab, contractMarker())

	for range 5 {
		c.FlushAccum()
	}
	c.Start()
	contractCleanupStop(t, c)
	time.Sleep(contractSettle) // the one merged flush runs on an empty accumulator

	contractSend(t, c, "a", "b")
	// a leftover flush would batch a and/or b on its own: {a} or {a,b}
	// reached early, or {a} then {b} walking off into a dead end
	contractHolds(t, c, nil, 0, contractQuiet, "codes accumulated, no FlushAccum yet")

	c.FlushAccum()
	contractAwaitCallbacks(t, c, 1, "cursor at chord {a,b} after one FlushAccum")
}

// ---------------------------------------------------------------------------
// (2) Synchronized exclusivity
// ---------------------------------------------------------------------------

// Synchronized holds stateMx.Lock: SetState from another goroutine waits until
// f exits
func TestContractSynchronizedExcludesSetState(t *testing.T) {
	t.Parallel()
	c := classify.With(contractRoot(), contractConf(time.Hour))
	returned := make(chan struct{})
	var sawState bool
	c.Synchronized(func() {
		go func() {
			c.SetState("s", true)
			close(returned)
		}()
		select {
		case <-returned:
			t.Error("SetState returned while Synchronized's f was running")
		case <-time.After(contractQuiet):
		}
		sawState = c.GetStateAsync("s")
	})
	if sawState {
		t.Error("state changed by another goroutine while Synchronized's f was running")
	}
	select {
	case <-returned:
	case <-time.After(contractWait):
		t.Fatalf("SetState did not return within %v after Synchronized exited", contractWait)
	}
	if !c.GetState("s") {
		t.Error("SetState after Synchronized was lost")
	}
}

// Synchronized holds mx.RLock: the cursor is read-only inside f, so a code sent
// inside f (1 worker) does not move it until f returns
func TestContractSynchronizedFreezesCursor(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	a := contractPath(root, "a")
	c := classify.With(root, contractConf(time.Hour))
	contractBind(t, c, a, contractMarker())
	c.Start()
	contractCleanupStop(t, c)

	c.Synchronized(func() {
		if err := c.Send("a"); err != nil {
			t.Errorf("Send inside Synchronized: %v", err)
			return
		}
		time.Sleep(contractQuiet)
		if n := len(c.GetCurrentCallbacksAsync()); n != 0 {
			t.Errorf("cursor advanced inside Synchronized (saw %d callbacks)", n)
		}
	})
	contractAwaitCallbacks(t, c, 1, "cursor at a after Synchronized returned")
}

// ---------------------------------------------------------------------------
// (3) TrustedProcesser wrapper parity
// ---------------------------------------------------------------------------

// methods defined directly on *Classifier (classify.go); everything else in its
// exported method set is promoted from the embedded processor and needs a
// TrustedProcesser wrapper (CLAUDE.md: "A new exported processor method needs a
// matching wrapper in trusted_processor.go")
var contractClassifierOnly = map[string]bool{
	"Bind": true, "Unbind": true, "BindFailed": true, "UnbindFailed": true,
	"Start": true, "Stop": true, "Send": true,
}

// in/out types of a method type obtained from reflect.Type.Method (receiver first)
func contractSig(m reflect.Method) (in, out []reflect.Type) {
	for i := 1; i < m.Type.NumIn(); i++ {
		in = append(in, m.Type.In(i))
	}
	for i := range m.Type.NumOut() {
		out = append(out, m.Type.Out(i))
	}
	return
}

func TestContractTrustedProcesserParity(t *testing.T) {
	t.Parallel()
	cT := reflect.TypeFor[*contractC]()
	tpT := reflect.TypeFor[*contractTP]()

	for name := range contractClassifierOnly {
		if _, ok := cT.MethodByName(name); !ok {
			t.Errorf("Classifier-only method %s not found on *Classifier (stale exclusion list)", name)
		}
	}

	promoted := 0
	for i := range cT.NumMethod() {
		m := cT.Method(i)
		if !m.IsExported() || contractClassifierOnly[m.Name] {
			continue
		}
		promoted++
		w, ok := tpT.MethodByName(m.Name)
		if !ok {
			t.Errorf("*TrustedProcesser has no wrapper for processor method %s", m.Name)
			continue
		}
		cin, cout := contractSig(m)
		win, wout := contractSig(w)
		if !reflect.DeepEqual(cin, win) || !reflect.DeepEqual(cout, wout) {
			t.Errorf("%s: *TrustedProcesser signature %v differs from *Classifier %v", m.Name, w.Type, m.Type)
		}
	}
	if promoted == 0 {
		t.Fatal("no promoted processor methods found on *Classifier")
	}

	st := reflect.TypeFor[contractTP]()
	for i := range st.NumField() {
		f := st.Field(i)
		if f.IsExported() {
			t.Errorf("TrustedProcesser has exported field %s", f.Name)
		}
		if f.Anonymous {
			t.Errorf("TrustedProcesser embeds %s (its methods would bypass check())", f.Type)
		}
	}
}

// every exported TrustedProcesser method, found by reflection, panics on a
// retained handle once its callback has returned
func TestContractTrustedProcesserAllMethodsPanicWhenInactive(t *testing.T) {
	t.Parallel()
	c := classify.With(contractRoot(), contractConf(time.Hour))
	var kept *contractTP
	c.Fire(func(tp *contractTP) { kept = tp })
	contractRequireAllPanic(t, kept, "inactive handle")
}

// ---------------------------------------------------------------------------
// (4) Fire deactivates the handle even when the callback panics
// ---------------------------------------------------------------------------

func TestContractFireDeactivatesAfterPanic(t *testing.T) {
	t.Parallel()
	c := classify.With(contractRoot(), contractConf(time.Hour))
	var kept *contractTP
	p := contractPanics(func() {
		c.Fire(func(tp *contractTP) {
			kept = tp
			panic("contract: callback panic")
		})
	})
	if p == nil {
		t.Fatal("the callback's panic did not propagate out of Fire")
	}
	contractRequireAllPanic(t, kept, "after a panicking callback")
}

// ---------------------------------------------------------------------------
// (5) callbacks run independently
// ---------------------------------------------------------------------------

// two identities on one node: each signals that it started, then blocks until
// it sees the other has started. Both can only succeed if they run at the same
// time, whatever order they are started in
func TestContractCallbacksRunIndependently(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	a := contractPath(root, "a")
	entered := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	results := make(chan bool, 2)
	mk := func(i int) contractID {
		return contractID{Callback: func(*contractTP) {
			close(entered[i])
			select {
			case <-entered[1-i]: // the other started while this one is blocked
				results <- true
			case <-time.After(contractWait):
				results <- false
			}
		}}
	}
	c := classify.With(root, contractConf(time.Hour))
	contractBind(t, c, a, mk(0), mk(1))
	c.Start()
	contractCleanupStop(t, c)

	contractSend(t, c, "a")
	contractAwaitCallbacks(t, c, 2, "cursor at a")
	c.FlushSeq()
	for range 2 {
		select {
		case ok := <-results:
			if !ok {
				t.Error("a callback blocked the other: it never saw the other start")
			}
		case <-time.After(2 * contractWait):
			t.Fatal("callbacks did not finish")
		}
	}
}

// ---------------------------------------------------------------------------
// (6) the failed list is not stored in the trie
// ---------------------------------------------------------------------------

func TestContractFailedListNotInTrie(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	c := classify.With(root, contractConf(time.Hour))
	if err := c.BindFailed(contractID{Callback: func(*contractTP) {}}); err != nil {
		t.Fatalf("BindFailed: %v", err)
	}
	if ids, ok := root.Value(); ok || len(ids) != 0 {
		t.Errorf("BindFailed stored a value in the trie root: ok=%v, %d identities", ok, len(ids))
	}
	if n := len(c.GetCurrentCallbacks()); n != 0 {
		t.Errorf("GetCurrentCallbacks at root after BindFailed: %d callbacks, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// (7) NewClassifier defaults to one worker
// ---------------------------------------------------------------------------

// with the default single worker the cursor advances as soon as the code is
// collected (with > 1 it would not move until the sequence ends)
func TestContractNewClassifierSingleWorkerAdvances(t *testing.T) {
	t.Parallel()
	root := contractRoot()
	a := contractPath(root, "a")
	c := classify.NewClassifier(root)
	contractBind(t, c, a, contractMarker())
	c.Start()
	contractCleanupStop(t, c)

	contractSend(t, c, "a")
	contractAwaitCallbacks(t, c, 1, "cursor at a with the default settings")
}

// ---- mutant-killing additions ----------------------------------------------

// an unset state reads false, and an identity requiring it is not satisfied
func TestContractUnsetStateIsFalse(t *testing.T) {
	t.Parallel()
	c := classify.With[string, string](nil, contractConf(time.Hour))
	if c.GetState("never-set") {
		t.Error("GetState of an unset state = true, want false")
	}
	id := contractID{OnStates: []string{"never-set"}, Callback: func(*contractTP) {}}
	if c.Satisfies(id) {
		t.Error("Satisfies(identity requiring an unset state) = true, want false")
	}
	c.Synchronized(func() {
		if c.GetStateAsync("never-set") {
			t.Error("GetStateAsync of an unset state = true, want false")
		}
	})
	c.SetState("never-set", true)
	if !c.GetState("never-set") || !c.Satisfies(id) {
		t.Error("state set true must read true and satisfy")
	}
	c.SetState("never-set", false)
	if c.GetState("never-set") || c.Satisfies(id) {
		t.Error("state set false must read false and not satisfy")
	}
}

// the accumulator threshold alone (no FlushAccum) must end accumulation,
// whatever the accumulator's full-buffer method
func contractAccumThreshold(t *testing.T, method classify.FullBufferMethod) {
	t.Parallel()
	root := contractRoot()
	node := contractChord(root, "a", "b")
	conf := contractConf(time.Hour) // the sequence never times out on its own
	conf.Accumulator = classify.Settings{BufferSize: 8, FullBufferMethod: method, Threshold: 30 * time.Millisecond}
	c := classify.With(root, conf)
	contractBind(t, c, node, contractMarker())
	c.Start()
	contractCleanupStop(t, c)
	contractSend(t, c, "a", "b")
	contractAwaitCallbacks(t, c, 1, "chord matched by accumulator threshold alone")
}

func TestContractAccumThresholdDrop(t *testing.T)  { contractAccumThreshold(t, classify.DROP) }
func TestContractAccumThresholdFlush(t *testing.T) { contractAccumThreshold(t, classify.FLUSH) }

var contractLabelSeq atomic.Int64

// goroutines carrying label contractrun=id that are running classify code
func contractCountLabelled(id string) int {
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
	want := fmt.Sprintf("%q:%q", "contractrun", id)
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

// runs f under a fresh pprof label; goroutines it starts inherit the label
func contractLabelled(f func()) (id string) {
	id = "R" + strconv.FormatInt(contractLabelSeq.Add(1), 10)
	pprof.Do(context.Background(), pprof.Labels("contractrun", id), func(context.Context) { f() })
	return id
}

func contractWaitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(contractWait):
		t.Fatalf("%s: done not closed within %v", what, contractWait)
	}
}

// once Stop's done channel is closed, the workers have exited: no polling
func TestContractStopDoneMeansWorkersGone(t *testing.T) {
	t.Parallel()
	for i := range 10 {
		conf := contractConf(time.Hour)
		conf.Workers = 3
		c := classify.With[string, string](nil, conf)
		lbl := contractLabelled(c.Start)
		done := c.Stop() // called outside the label, so its waiter goroutine is not counted
		contractWaitDone(t, done, "Stop")
		if n := contractCountLabelled(lbl); n != 0 {
			t.Fatalf("iteration %d: %d classify goroutines still alive right after Stop's done closed", i, n)
		}
	}
}

// Start must wait out a previous run that is still busy. The test pins the
// first run's collector inside processEvent: Synchronized holds mx.RLock, so a
// code sent inside f leaves the collector blocked on mx.Lock. A correct Start
// cannot return until f releases the lock; one that skips the wait returns at
// once. Unlike TestContractStartWaitsOutPreviousRun this does not depend on
// the old workers being slow to exit.
func TestContractStartBlocksOnBusyPreviousRun(t *testing.T) {
	t.Parallel()
	conf := contractConf(time.Hour)
	conf.Workers = 1
	c := classify.With[string, string](nil, conf)
	c.Start()
	restarted := make(chan struct{})
	returnedEarly := false
	c.Synchronized(func() {
		if err := c.Send("a"); err != nil {
			return
		}
		time.Sleep(50 * time.Millisecond) // collector takes "a" and blocks on mx.Lock
		go func() { c.Start(); close(restarted) }()
		select {
		case <-restarted:
			returnedEarly = true
		case <-time.After(200 * time.Millisecond):
		}
	})
	select {
	case <-restarted:
	case <-time.After(contractWait):
		t.Fatalf("second Start did not return within %v after the previous run was released", contractWait)
	}
	contractWaitDone(t, c.Stop(), "Stop")
	if returnedEarly {
		t.Fatalf("second Start returned while the previous run's collector was still busy; " +
			"Start must stop and wait out the previous run (CLAUDE.md, Lifecycle)")
	}
}
