package classify

import (
	"errors"
	"seq-events/lib/trie"
	"sync"
	"time"
)

type FullBufferMethod uint8

const (
	DROP FullBufferMethod = iota
	HANG
	FLUSH // accumulator only: flushing makes room there, but not in the event buffer
)

var (
	ErrFullBuffer        = errors.New("buffer is full")
	ErrUnsupportedMethod = errors.New("full buffer method not supported here")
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
	Workers: 1, // > 1 buffers codes and sorts them by send time at each batch
	Processor: Settings{
		FullBufferMethod: HANG,
		BufferSize:       1 << 8,
		Threshold:        500 * time.Millisecond,
	},
	// accum unused
}

type Classifier[Code comparable, State comparable] struct {
	conf ClassifierSettings
	processor[Code, State]
	life  sync.Mutex      // guards dead and wg, and serializes Start/Stop
	dead  chan struct{}   // closed to stop the current run; nil when not running
	wg    *sync.WaitGroup // the latest run's workers; new per run so it's never reused
	event chan timedCode[Code]
}

// a code stamped when it was sent, so its order survives concurrent collectors
type timedCode[Code comparable] struct {
	code Code
	at   time.Time
}

func timedCodeCmp[Code comparable](a, b timedCode[Code]) int {
	return a.at.Compare(b.at)
}

type Identity[Code comparable, State comparable] struct {
	Activate []Code
	OnStates []State
	Callback func(*TrustedProcesser[Code, State])
}

func NewClassifier[Code comparable, State comparable]() *Classifier[Code, State] {
	return With[Code, State](_DEFAULT_SETTINGS)
}
func With[Code comparable, State comparable](conf ClassifierSettings) *Classifier[Code, State] {
	if conf.Processor.BufferSize <= 0 {
		panic("invalid processor buffer size (<= 0)")
	}
	if conf.Processor.FullBufferMethod == FLUSH {
		panic("FLUSH is not supported for the processor buffer")
	}
	var accum chan Code
	if conf.Accumulator.BufferSize > 0 {
		accum = make(chan Code, conf.Accumulator.BufferSize)
	}
	trie := trie.New[Code, *Identity[Code, State]]()
	//
	c := Classifier[Code, State]{
		conf:  conf,
		event: make(chan timedCode[Code], conf.Processor.BufferSize),
		// processor
		seq:    seq[Code, State]{trie, trie},
		accum:  accum,
		states: make(map[State]bool),
		flush:  flushChans{seq: make(chan struct{}, 1), accum: make(chan struct{}, 1)},
		timers: batchTimers{
			seq:   time.NewTimer(conf.Processor.Threshold),
			accum: time.NewTimer(conf.Accumulator.Threshold),
		},
	}
	// timers must come from NewTimer (zero value panics on Reset);
	// stop them so they only fire once a worker Resets them
	c.timers.seq.Stop()
	c.timers.accum.Stop()
	return &c
}

// (re)start the workers, stopping and waiting out any previous run first
func (c *Classifier[_, _]) Start() {
	c.life.Lock()
	defer c.life.Unlock()
	if c.dead != nil {
		close(c.dead)
	}
	if c.wg != nil {
		c.wg.Wait()
	}

	dead, wg := make(chan struct{}), new(sync.WaitGroup)
	c.dead, c.wg = dead, wg
	wg.Go(func() { c.startBatchWorker(dead) })
	for range c.conf.Workers {
		wg.Go(func() { c.startCollectorWorker(dead) })
	}
}

// signal the workers to exit; safe to call repeatedly or before Start
func (c *Classifier[_, _]) Stop() (done chan struct{}) {
	c.life.Lock()
	if c.dead != nil {
		close(c.dead)
		c.dead = nil
	}
	wg := c.wg // waits on this run only, even if Start begins a new one
	c.life.Unlock()

	// optional wait-for-completion
	done = make(chan struct{})
	go func() {
		if wg != nil {
			wg.Wait()
		}
		close(done)
	}()
	return
}

func (c *Classifier[Code, _]) Send(code Code, override ...FullBufferMethod) error {
	method := c.conf.Processor.FullBufferMethod
	if len(override) > 0 {
		method = override[0]
	}
	ev := timedCode[Code]{code, time.Now()}
	switch method {
	case HANG:
		c.event <- ev
		return nil
	case DROP:
		select {
		case c.event <- ev:
			return nil
		default:
			return ErrFullBuffer
		}
	default:
		return ErrUnsupportedMethod
	}
}
