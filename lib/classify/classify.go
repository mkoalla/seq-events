package classify

import (
	"sync"
	"time"
)

type FullBufferMethod uint8

const (
	DROP FullBufferMethod = iota
	HANG
)

type Settings struct {
	BufferSize int
	FullBufferMethod
	Threshold time.Duration
}
type ClassifierSettings struct {
	Processor   Settings
	Accumulator Settings
	Workers     int
}

var _DEFAULT_SETTINGS = ClassifierSettings{
	Workers: 3,
	Processor: Settings{
		FullBufferMethod: HANG,
		BufferSize:       1 << 8,
		Threshold:        500 * time.Millisecond,
	},
	// accum unused
}

type Classifier[Code comparable, State comparable] struct {
	wg    sync.WaitGroup
	conf  ClassifierSettings
	accum processor[Code]
	dead  chan struct{}
	event chan Code
}

type Identity[Code comparable, State comparable] struct {
	Activate []Code
	OnStates []State
	Callback func(*Classifier[Code, State])
}

func NewClassifier[Code comparable, State comparable]() *Classifier[Code, State] {
	return With[Code, State](_DEFAULT_SETTINGS)
}
func With[Code comparable, State comparable](conf ClassifierSettings) *Classifier[Code, State] {
	c := Classifier[Code, State]{
		wg:    sync.WaitGroup{},
		conf:  conf,
		dead:  make(chan struct{}),
		event: make(chan Code, conf.Processor.BufferSize),
	}
	c.startWorker()
	return &c
}

func (c *Classifier[Code, _]) Send(code Code) {
	c.event <- code
}
func (c *Classifier[_, _]) Start() {
	<-c.Stop()
	for range c.conf.Workers {
		go c.startWorker()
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
