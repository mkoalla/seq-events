package trie

// functions will be monadic
type Trie[K comparable, V any] struct {
	value    V
	valid    bool
	children map[K]*Trie[K, V]
	parent   *Trie[K, V]
}

func New[K comparable, V any](val ...V) *Trie[K, V] {
	t := Trie[K, V]{}
	if len(val) > 0 {
		t.valid = true
		t.value = val[0]
	}
	return &t
}

func (t *Trie[K, V]) SetChild(key K, val ...V) *Trie[K, V] {

	if t.children == nil {
		t.children = make(map[K]*Trie[K, V])
	}

	c := New[K](val...)
	c.parent = t

	t.children[key] = c
	return t
}

func (t *Trie[K, V]) SetValue(val V) {
	t.valid = true
	t.value = val
}
func (t *Trie[K, V]) DropValue() {
	var deft V
	t.valid = false
	t.value = deft
}
func (t *Trie[K, V]) IsChildOf(p *Trie[K, V]) bool {
	ancestors := make(map[*Trie[K, V]]struct{})
	tmp := struct{}{}
	ancestors[t] = tmp
	for t.parent != nil {
		if _, ok := ancestors[t.parent]; ok {
			return false // circular
		}
		if t.parent == p {
			return true
		}
		t = t.parent
	}
	return false
}

func (t *Trie[K, V]) Value() (val V, ok bool) {
	return t.value, t.valid
}

func (t *Trie[K, V]) GetChild(key K) (child *Trie[K, V], ok bool) {
	if t.children == nil {
		return nil, false
	}
	child, ok = t.children[key]
	return
}
