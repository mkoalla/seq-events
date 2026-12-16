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

// reset the seq to root if reached a badpath
func (s *seq[C, S]) validate() *seq[C, S] {
	if s.cur == nil {
		s.cur = s.root
	}
	return s
}

type processor[Code comparable, State comparable] struct {
	mx    sync.Mutex // workers use RLock since their writes are thread safe; processor uses Lock
	accum chan Code
	seq   seq[Code, State]

	stateMx sync.RWMutex   // separate for states
	states  map[State]bool // a simple state table to slightly reduce others' boilerplate
	timer   time.Timer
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
func (p *processor[Code, State]) fire() {
	p.mx.Lock()
	defer p.mx.Unlock()
	//
	t := p.seq.validate().cur
	if t == nil {
		return // shouldn't happen
	}
	id, ok := t.Value()
	if !ok {
		return
	}

	go id.Callback(p)
}

func (p *processor[Code, State]) flushSeq() {
	p.fire()
}

// defer the batch worker to activate next
// should make a direct function to flush async
func (p *processor[Code, State]) flushAccum() {
	p.timer.Stop()
}
func (c *Classifier[Code, State]) accumulate(code Code) {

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
	// select {
	// case c.seq <- []Code{code}:
	// 	return

	// }
}

func (c *Classifier[_, _]) startWorker() {
loop:
	for {
		select {
		case _, ok := <-c.dead:
			if !ok {
				break loop
			}
		case code := <-c.event:
			c.processEvent(code)
		}
	}
}
