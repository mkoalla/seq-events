package classify

import "sync/atomic"

// TrustedProcesser is a callback's temporary handle to the processor: every
// method works only while the callback that received it is running
type TrustedProcesser[Code comparable, State comparable] struct {
	p      *processor[Code, State]
	active atomic.Bool
}

// panics if used outside the callback's call
func (tp *TrustedProcesser[Code, State]) check() *processor[Code, State] {
	if !tp.active.Load() {
		panic("classify: TrustedProcesser cannot be used out-of-scope")
	}
	return tp.p
}

func (tp *TrustedProcesser[Code, State]) Synchronized(f func()) {
	tp.check().Synchronized(f)
}

func (tp *TrustedProcesser[Code, State]) SetState(s State, val bool) {
	tp.check().SetState(s, val)
}
func (tp *TrustedProcesser[Code, State]) SetStateAsync(s State, val bool) {
	tp.check().SetStateAsync(s, val)
}

func (tp *TrustedProcesser[Code, State]) GetState(s State) bool {
	return tp.check().GetState(s)
}
func (tp *TrustedProcesser[Code, State]) GetStateAsync(s State) bool {
	return tp.check().GetStateAsync(s)
}

func (tp *TrustedProcesser[Code, State]) Satisfies(id Identity[Code, State]) bool {
	return tp.check().Satisfies(id)
}
func (tp *TrustedProcesser[Code, State]) SatisfiesAsync(id Identity[Code, State]) bool {
	return tp.check().SatisfiesAsync(id)
}

func (tp *TrustedProcesser[Code, State]) GetCurrentCallbacks() []func(*TrustedProcesser[Code, State]) {
	return tp.check().GetCurrentCallbacks()
}
func (tp *TrustedProcesser[Code, State]) GetCurrentCallbacksAsync() []func(*TrustedProcesser[Code, State]) {
	return tp.check().GetCurrentCallbacksAsync()
}

func (tp *TrustedProcesser[Code, State]) Fire(callback func(*TrustedProcesser[Code, State])) {
	tp.check().Fire(callback)
}

func (tp *TrustedProcesser[Code, State]) FlushSeq() {
	tp.check().FlushSeq()
}
func (tp *TrustedProcesser[Code, State]) FlushAccum() {
	tp.check().FlushAccum()
}
