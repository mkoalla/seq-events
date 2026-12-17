package classify

import (
	"seq-events/lib/trie"
	"slices"
	"sync"
	"time"
)

type Trie[Code comparable, State comparable] = trie.Trie[Code, []Identity[Code, State]]
type seq[Code comparable, State comparable] struct {
	root *Trie[Code, State]
	cur  *Trie[Code, State]
}

func (s *seq[C, S]) reset() *seq[C, S] {
	s.cur = s.root
	return s
}

// step through codes in order; a badpath leaves cur nil until the next validate
func (s *seq[C, S]) advance(codes ...C) *seq[C, S] {
	for _, code := range codes {
		s.cur, _ = s.validate().cur.GetChild(code)
	}
	return s
}

// reset the seq to root if reached a badpath
// root should never be nil
func (s *seq[C, S]) validate() *seq[C, S] {
	if s.cur == nil {
		return s.reset()
	}
	return s
}

type processor[Code comparable, State comparable] struct {
	// lock order: mx before stateMx; never take mx while holding stateMx
	mx      sync.RWMutex // guards seq.cur and pending: Lock to modify, RLock to read
	accum   chan Code
	seq     seq[Code, State]
	pending []timedCode[Code]       // Workers > 1 only: codes not yet walked, in arrival order
	failed  []Identity[Code, State] // fires when a sequence ends with no callbacks; edited only while stopped

	stateMx sync.RWMutex   // separate for states
	states  map[State]bool // a simple state table to slightly reduce others' boilerplate
	flush   flushChans
	timers  batchTimers
}

type flushChans struct {
	seq   chan struct{}
	accum chan struct{}
}

type batchTimers struct {
	seq   *time.Timer
	accum *time.Timer
}

// run f with both locks held, so every *Async method is safe inside it
// (states read/write, seq.cur read-only); f must not call the locking variants
func (p *processor[Code, State]) Synchronized(f func()) {
	p.mx.RLock()
	defer p.mx.RUnlock()
	p.stateMx.Lock()
	defer p.stateMx.Unlock()
	f()
}
func (p *processor[_, State]) SetState(s State, val bool) {
	p.stateMx.Lock()
	defer p.stateMx.Unlock()
	p.SetStateAsync(s, val)
}
func (p *processor[Code, State]) SetStateAsync(s State, val bool) {
	p.states[s] = val
}

func (p *processor[_, State]) GetState(s State) bool {
	p.stateMx.RLock()
	defer p.stateMx.RUnlock()
	return p.GetStateAsync(s)
}
func (p *processor[Code, State]) GetStateAsync(s State) bool {
	val, _ := p.states[s]
	return val
}
func (p *processor[Code, State]) Satisfies(id Identity[Code, State]) bool {
	p.stateMx.RLock()
	defer p.stateMx.RUnlock()
	return p.SatisfiesAsync(id)
}
func (p *processor[Code, State]) SatisfiesAsync(id Identity[Code, State]) bool {
	for _, s := range id.OnStates {
		if !p.states[s] {
			return false
		}
	}
	return true
}

// the callbacks bound at the current trie traversal (nil callbacks skipped)
func (p *processor[Code, State]) GetCurrentCallbacksAsync() []func(*TrustedProcesser[Code, State]) {
	ids := p.getCurrentIdentitiesAsync()
	cbs := make([]func(*TrustedProcesser[Code, State]), 0, len(ids))
	for _, id := range ids {
		if id.Callback != nil {
			cbs = append(cbs, id.Callback)
		}
	}
	return cbs
}
func (p *processor[Code, State]) GetCurrentCallbacks() []func(*TrustedProcesser[Code, State]) {
	p.mx.RLock()
	defer p.mx.RUnlock()
	return p.GetCurrentCallbacksAsync()
}

// give the callback temporary access to the processor
// batch worker calls in goroutine, so sequential order not guaranteed
func (p *processor[Code, State]) Fire(callback func(*TrustedProcesser[Code, State])) {
	if callback == nil {
		return
	}
	tp := TrustedProcesser[Code, State]{p: p}
	tp.active.Store(true)
	defer tp.active.Store(false)
	callback(&tp)
}

// raced passes to size one chan get dropped (which is intentional)
// until worker actually flushes
func (p *processor[Code, State]) FlushSeq() {
	select {
	case p.flush.seq <- struct{}{}:
	default:
	}
}
func (p *processor[Code, State]) FlushAccum() {
	select {
	case p.flush.accum <- struct{}{}:
	default:
	}
}

// read-only (safe under RLock): a nil cur is treated as root without writing it back;
// the next writer's validate() performs the actual reset
func (p *processor[Code, State]) getCurrentIdentitiesAsync() []Identity[Code, State] {
	cur := p.seq.cur
	if cur == nil {
		cur = p.seq.root
	}
	ids, _ := cur.Value()
	return slices.Clone(ids) // default is nil so fine
}

// fire each identity whose states hold, all checked against the same states.
// takes stateMx, so the caller must not hold mx (lock order)
func (p *processor[Code, State]) fireSatisfied(ids []Identity[Code, State]) {
	if len(ids) == 0 {
		return
	}
	p.stateMx.RLock()
	defer p.stateMx.RUnlock()
	for _, id := range ids {
		if p.SatisfiesAsync(id) {
			go p.Fire(id.Callback)
		}
	}
}

// a sequence ended without reaching any callback. failed only changes while
// stopped, and the batch worker only runs while started, so no lock is needed
func (p *processor[Code, State]) fireFailed() {
	p.fireSatisfied(p.failed)
}

func (c *Classifier[Code, State]) accumulate(code Code, override ...FullBufferMethod) {
	method := c.conf.Accumulator.FullBufferMethod
	if len(override) > 0 {
		method = override[0]
	}
	if method == HANG {
		c.accum <- code
		c.timers.accum.Reset(c.conf.Accumulator.Threshold)
		return
	}
	//
	select {
	case c.accum <- code:
		c.timers.accum.Reset(c.conf.Accumulator.Threshold)
		return
	default:
		break
	}
	switch method {
	case DROP:
		break
	case FLUSH:
		c.FlushAccum()
		c.accumulate(code, HANG)
		return
	}

}
func (c *Classifier[Code, State]) processEvent(ev timedCode[Code]) {
	if c.accum != nil {
		c.accumulate(ev.code)
		return
	}

	c.mx.Lock()
	if c.conf.Workers > 1 {
		c.pending = append(c.pending, ev)
	} else {
		// safe to directly add
		c.seq.advance(ev.code)
	}
	c.mx.Unlock()
	// may make option to check if a leaf node (no children) -> fire asap
	// for continuity, nrn
	c.timers.seq.Reset(c.conf.Processor.Threshold)
}

// listens to c.event
func (c *Classifier[_, _]) startCollectorWorker(dead <-chan struct{}) {
loop:
	for {
		select {
		case <-dead:
			break loop
		case ev := <-c.event:
			c.processEvent(ev)
		}
	}
}

type batchAction uint8

const (
	_BATCH_SEQUENCE batchAction = iota
	_BATCH_ACCUMULATE
)

// processes from timer
func (c *Classifier[Code, State]) startBatchWorker(dead <-chan struct{}) {
loop:
	for {
		var action batchAction
		select {
		case <-dead:
			break loop
		case <-c.flush.seq:
			action = _BATCH_SEQUENCE
		case <-c.flush.accum:
			action = _BATCH_ACCUMULATE
		case <-c.timers.seq.C:
			action = _BATCH_SEQUENCE
		case <-c.timers.accum.C:
			action = _BATCH_ACCUMULATE
		}
		//
		switch action {
		case _BATCH_SEQUENCE:
			// the sequence ends here: take its match and restart from root
			c.mx.Lock()
			if len(c.pending) > 0 {
				slices.SortFunc(c.pending, timedCodeCmp)
				for _, ev := range c.pending {
					c.seq.advance(ev.code)
				}
				c.pending = c.pending[:0]
			}
			// failed: codes arrived (cur moved off root) but the last node,
			// or a badpath (nil), has no callbacks
			cur := c.seq.cur
			var ids []Identity[Code, State]
			if cur != nil {
				ids, _ = cur.Value()
				ids = slices.Clone(ids)
			}
			failed := cur != c.seq.root && !slices.ContainsFunc(ids, hasCallback)
			c.seq.reset()
			c.mx.Unlock()

			// after releasing mx to keep the lock order (no nesting)
			if failed {
				c.fireFailed()
			} else {
				c.fireSatisfied(ids)
			}
			continue loop
		case _BATCH_ACCUMULATE:
			n := len(c.accum) // batch worker is the only receiver, so n stays valid
			if n == 0 {
				continue loop
			}
			ev := make(trie.Set[Code], n)
			for range n {
				ev[<-c.accum] = struct{}{}
			}

			c.mx.Lock()
			c.seq.cur, _ = c.seq.
				validate().cur. // should never be nil afterwards
				GetChord(ev)    // & ensure a badpath immediately resets
			c.mx.Unlock()
			c.timers.seq.Reset(c.conf.Processor.Threshold)
			continue loop
		}
	}
}
