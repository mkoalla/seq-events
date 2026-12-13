package classify

import "sync"

type processor[Code comparable] struct {
	mx    sync.RWMutex // workers use RLock since their writes are thread safe; processor uses Lock
	accum []Code
	seq   [][]Code
}

func (c *Classifier[Code, State]) processEvent(code Code) {
	return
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
