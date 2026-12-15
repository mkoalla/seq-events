package classify

import (
	"seq-events/lib/trie"
	"sync"
)

type Trie[Code comparable, State comparable] = trie.Trie[Code, *Identity[Code, State]]
type seq[Code comparable, State comparable] struct {
	root *Trie[Code, State]
	cur  *Trie[Code, State]
}

type processor[Code comparable, State comparable] struct {
	mx    sync.RWMutex // workers use RLock since their writes are thread safe; processor uses Lock
	accum chan Code
	seq[Code, State]
}

func (c *Classifier[Code, State]) flushSeq() {
	return // todo once processor is finalized
}

func (c *Classifier[Code, State]) accumulate(code Code) {

}
func (c *Classifier[Code, State]) processEvent(code Code) {
	if c.accum != nil {
		c.accumulate(code)
		return
	}
	// direct method

	c.mx.RLock()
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
