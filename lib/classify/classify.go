package classify

import (
	"sync"
)

type ClassifierActiveState = int32

type Classifier[Code comparable, State comparable] struct {
	wg    sync.WaitGroup
	dead  chan struct{}
	event chan Code
}

type Identity[Code comparable, State comparable] struct {
	Activate []Code
	OnStates []State
	Callback func(*Classifier[Code, State])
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

func (c *Classifier[_, _]) Stop() (done chan struct{}) {
	close(c.dead)

	// optional wait-for-completion
	done = make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	return
}

const EVENT_BUFFER uint = 256

func NewClassifier[Code comparable, State comparable]() *Classifier[Code, State] {
	c := Classifier[Code, State]{
		wg:    sync.WaitGroup{},
		dead:  make(chan struct{}),
		event: make(chan Code, EVENT_BUFFER),
	}
	c.startWorker()
	return &c
}
