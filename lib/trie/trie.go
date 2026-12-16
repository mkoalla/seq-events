package trie

import "hash/maphash"

var seed = maphash.MakeSeed()

// order-independent hash of a set: commutative sum of per-key hashes
func setHash[K comparable](s Set[K]) uint64 {
	var h uint64
	for k := range s {
		h += maphash.Comparable(seed, k)
	}
	return h
}

// unordered set of keys
type Set[K comparable] = map[K]struct{}

func SetOf[K comparable](keys ...K) Set[K] {
	s := make(Set[K], len(keys))
	for _, k := range keys {
		s[k] = struct{}{}
	}
	return s
}

func sameSet[K comparable](a, b Set[K]) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

// a multi-key edge
type chord[K comparable, V any] struct {
	keys  Set[K]
	child *Trie[K, V]
}

// functions will be monadic
type Trie[K comparable, V any] struct {
	value    V
	valid    bool
	children map[K]*Trie[K, V]
	chords   map[uint64][]chord[K, V] // setHash -> collision bucket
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

// set a child under a set of keys; a single-key set is the same as SetChild
func (t *Trie[K, V]) SetChord(keys Set[K], val ...V) *Trie[K, V] {
	switch len(keys) {
	case 0:
		return t
	case 1:
		for k := range keys {
			return t.SetChild(k, val...)
		}
	}

	own := make(Set[K], len(keys))
	for k := range keys {
		own[k] = struct{}{}
	}
	c := New[K](val...)
	c.parent = t

	if t.chords == nil {
		t.chords = make(map[uint64][]chord[K, V])
	}
	h := setHash(own)
	bucket := t.chords[h]
	for i := range bucket {
		if sameSet(bucket[i].keys, own) {
			bucket[i].child = c
			return t
		}
	}
	t.chords[h] = append(bucket, chord[K, V]{keys: own, child: c})
	return t
}

// accepts a single key or several (treated as an unordered set)
func (t *Trie[K, V]) GetChild(keys ...K) (child *Trie[K, V], ok bool) {
	if len(keys) == 1 {
		if t.children == nil {
			return nil, false
		}
		child, ok = t.children[keys[0]]
		return
	}
	return t.GetChord(SetOf(keys...))
}

// get the child under a set of keys; a single-key set is the same as GetChild
func (t *Trie[K, V]) GetChord(keys Set[K]) (child *Trie[K, V], ok bool) {
	switch len(keys) {
	case 0:
		return nil, false
	case 1:
		for k := range keys {
			return t.GetChild(k)
		}
	}
	if t.chords == nil {
		return nil, false
	}
	// bucket is almost always 0 or 1 entries
	for _, c := range t.chords[setHash(keys)] {
		if sameSet(c.keys, keys) {
			return c.child, true
		}
	}
	return nil, false
}
