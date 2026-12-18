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
	ErrBindLimit         = errors.New("event hit MaxBindings limit")
	ErrRunning           = errors.New("failed while classifier is running")
	ErrIndex             = errors.New("binding index out of range")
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
	MaxBindings int // identities bound to one sequence; <= 0 is unbounded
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

func hasCallback[Code comparable, State comparable](id Identity[Code, State]) bool {
	return id.Callback != nil
}

// a classifier with the default settings, over root[0] if given and non-nil
func NewClassifier[Code comparable, State comparable](root ...*Trie[Code, State]) *Classifier[Code, State] {
	var r *Trie[Code, State]
	if len(root) > 0 {
		r = root[0]
	}
	return With(r, _DEFAULT_SETTINGS)
}

// a classifier over root (a new empty trie if nil) with the given settings
func With[Code comparable, State comparable](root *Trie[Code, State], conf ClassifierSettings) *Classifier[Code, State] {
	if conf.Processor.BufferSize <= 0 {
		panic("invalid processor buffer size (<= 0)")
	}
	if conf.Workers <= 0 {
		panic("invalid worker count (<= 0)")
	}
	if conf.Processor.FullBufferMethod == FLUSH {
		panic("FLUSH is not supported for the processor buffer")
	}
	var accum chan Code
	if conf.Accumulator.BufferSize > 0 {
		accum = make(chan Code, conf.Accumulator.BufferSize)
	}
	if root == nil {
		root = trie.New[Code, []Identity[Code, State]]()
	}
	//
	c := Classifier[Code, State]{
		conf:  conf,
		event: make(chan timedCode[Code], conf.Processor.BufferSize),
		// processor
		seq:    seq[Code, State]{root, root},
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

// bind id at node (a node of this classifier's trie), up to MaxBindings
//
// only while stopped
func (c *Classifier[Code, State]) Bind(node *Trie[Code, State], id Identity[Code, State]) error {
	return c.whileStopped(func() error {
		ids, _ := node.Value()
		ids, err := c.appendBinding(ids, id)
		if err == nil {
			node.SetValue(ids)
		}
		return err
	})
}

// remove node's identities at the given indices (all of them if none given);
// any index out of range fails with ErrIndex and changes nothing
//
// only while stopped
func (c *Classifier[Code, State]) Unbind(node *Trie[Code, State], idx ...int) error {
	return c.whileStopped(func() error {
		ids, _ := node.Value()
		ids, err := removeBindings(ids, idx)
		if err == nil {
			node.SetValue(ids)
		}
		return err
	})
}

// bind id to the failed list, up to MaxBindings: it fires (states permitting)
// once when a sequence ends on a node with no callbacks, or on a badpath
//
// only while stopped
func (c *Classifier[Code, State]) BindFailed(id Identity[Code, State]) error {
	return c.whileStopped(func() error {
		ids, err := c.appendBinding(c.failed, id)
		if err == nil {
			c.failed = ids
		}
		return err
	})
}

// Unbind for the failed list
//
// only while stopped
func (c *Classifier[Code, State]) UnbindFailed(idx ...int) error {
	return c.whileStopped(func() error {
		ids, err := removeBindings(c.failed, idx)
		if err == nil {
			c.failed = ids
		}
		return err
	})
}

// run f under mx, refusing with ErrRunning unless stopped
func (c *Classifier[Code, State]) whileStopped(f func() error) error {
	c.life.Lock()
	defer c.life.Unlock()
	if c.dead != nil {
		return ErrRunning
	}
	c.mx.Lock()
	defer c.mx.Unlock()
	return f()
}

func (c *Classifier[Code, State]) appendBinding(ids []Identity[Code, State], id Identity[Code, State]) ([]Identity[Code, State], error) {
	if limit := c.conf.MaxBindings; limit > 0 && len(ids) >= limit {
		return nil, ErrBindLimit
	}
	return append(ids, id), nil
}

// a new slice without the indexed entries, so a slice already handed out keeps its elements
func removeBindings[Code comparable, State comparable](ids []Identity[Code, State], idx []int) ([]Identity[Code, State], error) {
	if len(idx) == 0 {
		return nil, nil
	}
	drop := make([]bool, len(ids))
	for _, i := range idx {
		if i < 0 || i >= len(ids) {
			return nil, ErrIndex
		}
		drop[i] = true
	}
	kept := make([]Identity[Code, State], 0, len(ids))
	for i, id := range ids {
		if !drop[i] {
			kept = append(kept, id)
		}
	}
	return kept, nil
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
