package classify

import (
	"seq-events/lib/trie"
	"sync"
	"time"
)

type Trie[Code comparable, State comparable] = trie.Trie[Code, *Identity[Code, State]]
type seq[Code comparable, State comparable] struct {
	root *Trie[Code, State]
	cur  *Trie[Code, State]
}

func (s *seq[C, S]) reset() *seq[C, S] {
	s.cur = s.root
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
	mx    sync.RWMutex // guards seq.cur: Lock to advance/reset, RLock to read
	accum chan Code
	seq   seq[Code, State]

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

// enable safe use of async operations
func (p *processor[Code, State]) Synchronized(f func()) {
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

// attempt to invoke the callback at current trie traversal
func (p *processor[Code, State]) GetCurrentCallbackAsync() func(*TrustedProcesser[Code, State]) {
	id := p.getCurrentIdentityAsync()
	if id == nil {
		return nil
	}

	return id.Callback
}
func (p *processor[Code, State]) GetCurrentCallback() func(*TrustedProcesser[Code, State]) {
	p.mx.RLock()
	defer p.mx.RUnlock()
	return p.GetCurrentCallbackAsync()
}

// give the callback temporary access to the processor
// batch worker calls in goroutine, so sequential order not guaranteed
func (p *processor[Code, State]) Fire(callback func(*TrustedProcesser[Code, State])) {
	if callback == nil {
		return
	}
	tp := TrustedProcesser[Code, State]{processor: p}
	tp.valid.Store(true)
	defer tp.valid.Store(false)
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
func (p *processor[Code, State]) getCurrentIdentityAsync() *Identity[Code, State] {
	cur := p.seq.cur
	if cur == nil {
		cur = p.seq.root
	}
	id, _ := cur.Value()
	return id // default is nil so fine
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
func (c *Classifier[Code, State]) processEvent(code Code) {
	if c.accum != nil {
		c.accumulate(code)
		return
	}

	// direct method
	c.mx.Lock()
	c.seq.cur, _ = c.seq.
		validate().cur. // should never be nil afterwards
		GetChild(code)  // & ensure a badpath immediately resets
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
		case code := <-c.event:
			c.processEvent(code)
		}
	}
}

type batchAction uint8

const (
	_BATCH_SEQUENCE batchAction = iota
	_BATCH_ACCUMULATE
)

// processes from timer
func (c *Classifier[Code, _]) startBatchWorker(dead <-chan struct{}) {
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
			c.mx.RLock()
			id := c.getCurrentIdentityAsync()
			ok := id != nil && c.Satisfies(*id)
			c.mx.RUnlock()

			if ok {
				go c.Fire(id.Callback)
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
