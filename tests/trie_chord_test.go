package tests

import (
	"fmt"
	"hash/maphash"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"seq-events/lib/trie"
)

// ---------- helpers ----------

func trieChordValue[K comparable, V comparable](t *testing.T, n *trie.Trie[K, V], want V, wantOK bool) {
	t.Helper()
	if n == nil {
		t.Fatalf("node is nil")
	}
	got, ok := n.Value()
	if ok != wantOK || (wantOK && got != want) {
		t.Fatalf("Value() = (%v, %v), want (%v, %v)", got, ok, want, wantOK)
	}
}

func trieChordMustChord[K comparable, V any](t *testing.T, n *trie.Trie[K, V], s trie.Set[K]) *trie.Trie[K, V] {
	t.Helper()
	c, ok := n.GetChord(s)
	if !ok || c == nil {
		t.Fatalf("GetChord(%v) = (%p, %v), want existing child", s, c, ok)
	}
	return c
}

func trieChordMissingChord[K comparable, V any](t *testing.T, n *trie.Trie[K, V], s trie.Set[K]) {
	t.Helper()
	if c, ok := n.GetChord(s); ok || c != nil {
		t.Fatalf("GetChord(%v) = (%p, %v), want (nil, false)", s, c, ok)
	}
}

// canonical key for a set of ints: sorted, comma joined
func trieChordCanon(keys []int) string {
	s := slices.Clone(keys)
	slices.Sort(s)
	s = slices.Compact(s)
	parts := make([]string, len(s))
	for i, k := range s {
		parts[i] = fmt.Sprint(k)
	}
	return strings.Join(parts, ",")
}

// ---------- SetOf ----------

func TestTrieChordSetOf(t *testing.T) {
	t.Parallel()

	if s := trie.SetOf[int](); s == nil || len(s) != 0 {
		t.Fatalf("SetOf() = %v, want empty non-nil set", s)
	}
	s := trie.SetOf(1, 2, 2, 3, 1, 1)
	if len(s) != 3 {
		t.Fatalf("SetOf with dupes len = %d, want 3", len(s))
	}
	for _, k := range []int{1, 2, 3} {
		if _, ok := s[k]; !ok {
			t.Fatalf("SetOf missing %d", k)
		}
	}
}

// ---------- empty set ----------

func TestTrieChordEmptySet(t *testing.T) {
	t.Parallel()
	root := trie.New[int, string]()

	if got := root.SetChord(trie.SetOf[int](), "v"); got != root {
		t.Fatalf("SetChord(empty) should return receiver")
	}
	trieChordMissingChord(t, root, trie.SetOf[int]())
	trieChordMissingChord(t, root, nil) // nil set behaves as empty
	if c, ok := root.GetChild(); ok || c != nil {
		t.Fatalf("GetChild() with no keys = (%p,%v), want (nil,false)", c, ok)
	}
	// empty SetChord must not touch the node's own value
	trieChordValue(t, root, "", false)
	if got := root.SetChord(nil, "v"); got != root {
		t.Fatalf("SetChord(nil) should return receiver")
	}
	trieChordValue(t, root, "", false)
}

// ---------- order independence ----------

func TestTrieChordOrderIndependence(t *testing.T) {
	t.Parallel()
	root := trie.New[string, int]()
	if got := root.SetChord(trie.SetOf("a", "b", "c"), 7); got != root {
		t.Fatalf("SetChord should return receiver")
	}

	perms := [][]string{
		{"a", "b", "c"}, {"a", "c", "b"}, {"b", "a", "c"},
		{"b", "c", "a"}, {"c", "a", "b"}, {"c", "b", "a"},
		{"c", "c", "b", "a", "a"}, // dupes collapse
	}
	first := trieChordMustChord(t, root, trie.SetOf("a", "b", "c"))
	trieChordValue(t, first, 7, true)
	for _, p := range perms {
		if c := trieChordMustChord(t, root, trie.SetOf(p...)); c != first {
			t.Fatalf("GetChord(%v) returned different node", p)
		}
		// GetChild with several keys == GetChord
		if c, ok := root.GetChild(p...); !ok || c != first {
			t.Fatalf("GetChild(%v...) = (%p,%v), want chord child", p, c, ok)
		}
	}
}

// SetChord must copy the caller's set, so later mutation doesn't affect lookup.
func TestTrieChordSetCopied(t *testing.T) {
	t.Parallel()
	root := trie.New[int, int]()
	s := trie.SetOf(1, 2, 3)
	root.SetChord(s, 1)
	s[4] = struct{}{}
	delete(s, 1)

	trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(1, 2, 3)), 1, true)
	trieChordMissingChord(t, root, trie.SetOf(2, 3, 4))
}

// ---------- overwrite ----------

func TestTrieChordOverwrite(t *testing.T) {
	t.Parallel()
	root := trie.New[int, string]()
	root.SetChord(trie.SetOf(1, 2), "old")
	trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(1, 2)), "old", true)

	root.SetChord(trie.SetOf(2, 1), "new")
	nw := trieChordMustChord(t, root, trie.SetOf(1, 2))
	trieChordValue(t, nw, "new", true)
	if !nw.IsChildOf(root) {
		t.Fatalf("new chord child must be child of root")
	}

	// overwrite with no value -> invalid
	root.SetChord(trie.SetOf(1, 2))
	trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(1, 2)), "", false)
}

// Overwriting a chord replaces its node, exactly like SetChild overwriting a key
// (see trie_basic_test.go): the subtree is discarded and siblings are untouched.
func TestTrieChordOverwriteReplacesNode(t *testing.T) {
	t.Parallel()

	t.Run("subtree discarded", func(t *testing.T) {
		t.Parallel()
		root := trie.New[int, string]()
		root.SetChord(trie.SetOf(1, 2), "old")
		old := trieChordMustChord(t, root, trie.SetOf(1, 2))
		old.SetChild(3, "old.3")
		old.SetChord(trie.SetOf(4, 5), "old.45")

		root.SetChord(trie.SetOf(2, 1), "new")
		nw := trieChordMustChord(t, root, trie.SetOf(1, 2))
		trieChordValue(t, nw, "new", true)
		if c, ok := nw.GetChild(3); ok || c != nil {
			t.Fatalf("ordered grandchild survived chord overwrite")
		}
		trieChordMissingChord(t, nw, trie.SetOf(4, 5))
	})

	t.Run("siblings unaffected", func(t *testing.T) {
		t.Parallel()
		root := trie.New[int, string]()
		root.SetChord(trie.SetOf(1, 2), "12").SetChord(trie.SetOf(1, 3), "13").SetChild(1, "1")
		s13 := trieChordMustChord(t, root, trie.SetOf(1, 3))
		s1, _ := root.GetChild(1)
		root.SetChord(trie.SetOf(1, 2), "12b")
		if trieChordMustChord(t, root, trie.SetOf(1, 3)) != s13 {
			t.Fatalf("sibling chord {1,3} replaced by overwrite of {1,2}")
		}
		if c, _ := root.GetChild(1); c != s1 {
			t.Fatalf("ordered child 1 replaced by overwrite of chord {1,2}")
		}
	})

	t.Run("replaced node is no longer a child", func(t *testing.T) {
		t.Parallel()
		// Same contract as SetChild: the old node is unreachable from root,
		// so neither it nor its descendants should claim to be under root.
		root := trie.New[int, string]()
		root.SetChord(trie.SetOf(1, 2), "old")
		old := trieChordMustChord(t, root, trie.SetOf(1, 2))
		old.SetChild(3, "old.3")
		oldKid, _ := old.GetChild(3)
		root.SetChord(trie.SetOf(1, 2), "new")
		if old.IsChildOf(root) {
			t.Errorf("BUG: node replaced by SetChord still reports IsChildOf(root)=true; " +
				"expected false since root no longer references it (SetChord does not clear the old node's parent pointer)")
		}
		if oldKid.IsChildOf(root) {
			t.Errorf("BUG: descendant of a chord node replaced by SetChord still reports IsChildOf(root)=true")
		}
	})
}

// ---------- forced hash collisions ----------

// Named integer types: as `any` keys, values with the same bits but different
// dynamic types are distinct map keys, yet maphash.Comparable[any] hashes only
// the value bits, so they hash identically for every seed. Combined with the
// commutative SUM in setHash, this forces genuine bucket collisions, e.g.
// {A(1),B(2)}, {A(2),B(1)}, {int(1),int(2)} all share a hash.
type (
	trieChordA int64
	trieChordB int64
	trieChordC int64
)

func TestTrieChordForcedCollisionBucket(t *testing.T) {
	t.Parallel()

	mk := []func(int64) any{
		func(v int64) any { return trieChordA(v) },
		func(v int64) any { return trieChordB(v) },
		func(v int64) any { return trieChordC(v) },
		func(v int64) any { return int64(v) },
		func(v int64) any { return int(v) },
		func(v int64) any { return uint64(v) },
	}
	// Every pair {T1(1), T2(2)} (T1, T2 from mk, T1 may equal T2) sums to the
	// same hash; also {T1(0), T2(3)} sums to h(0)+h(3), a separate bucket we
	// don't rely on. Build all 36 ordered type pairs of {T1(1), T2(2)}.
	type entry struct {
		name string
		set  trie.Set[any]
	}
	var entries []entry
	for i, f := range mk {
		for j, g := range mk {
			entries = append(entries, entry{fmt.Sprintf("%d:1,%d:2", i, j), trie.SetOf(f(1), g(2))})
		}
	}

	// Precondition: confirm these really collide, otherwise the test is weaker
	// than intended (still correct, so only log).
	seed := maphash.MakeSeed()
	sum := func(s trie.Set[any]) (h uint64) {
		for k := range s {
			h += maphash.Comparable(seed, k)
		}
		return
	}
	h0 := sum(entries[0].set)
	colliding := 0
	for _, e := range entries {
		if sum(e.set) == h0 {
			colliding++
		}
	}
	if colliding < len(entries) {
		t.Logf("only %d/%d sets collide; maphash may now mix dynamic types", colliding, len(entries))
	}

	root := trie.New[any, string]()
	// register every other entry so colliding-but-unregistered sets exist
	reg := map[string]*trie.Trie[any, string]{}
	for i, e := range entries {
		if i%2 == 0 {
			root.SetChord(e.set, e.name)
		}
	}
	for i, e := range entries {
		c, ok := root.GetChord(e.set)
		if i%2 != 0 {
			if ok {
				v, _ := c.Value()
				t.Fatalf("unregistered colliding set %s matched node %q", e.name, v)
			}
			continue
		}
		if !ok {
			t.Fatalf("registered colliding set %s not found", e.name)
		}
		trieChordValue(t, c, e.name, true)
		if !c.IsChildOf(root) {
			t.Fatalf("set %s: node not a child of root", e.name)
		}
		reg[e.name] = c
	}

	// overwrite one entry in the middle of the bucket; the others must keep
	// their exact nodes and the overwritten one must not be appended twice
	mid := entries[len(entries)/2]
	if _, ok := reg[mid.name]; !ok {
		mid = entries[len(entries)/2-1]
	}
	root.SetChord(mid.set, "mid2")
	trieChordValue(t, trieChordMustChord(t, root, mid.set), "mid2", true)
	for name, node := range reg {
		if name == mid.name {
			continue
		}
		for _, e := range entries {
			if e.name == name && trieChordMustChord(t, root, e.set) != node {
				t.Fatalf("set %s: node replaced by overwrite of colliding set %s", name, mid.name)
			}
		}
	}

	// same values, colliding hash, but different cardinality must miss
	trieChordMissingChord(t, root, trie.SetOf[any](trieChordA(1), trieChordB(2), trieChordC(0)))
	// 1-key equivalence still holds for interface keys
	root.SetChord(trie.SetOf[any](trieChordA(3)), "a3")
	if c, ok := root.GetChild(trieChordA(3)); !ok {
		t.Fatalf("1-key chord {A(3)} not reachable via GetChild")
	} else {
		trieChordValue(t, c, "a3", true)
	}
	if c, ok := root.GetChild(trieChordB(3)); ok || c != nil {
		t.Fatalf("GetChild(B(3)) must not match A(3)")
	}
}

// ---------- non aliasing ----------

func TestTrieChordDistinctSetsDoNotAlias(t *testing.T) {
	t.Parallel()
	root := trie.New[int, string]()
	sets := map[string][]int{
		"ab":   {1, 2},
		"abc":  {1, 2, 3},
		"abcd": {1, 2, 3, 4},
		"ac":   {1, 3},
		"bc":   {2, 3},
		"cd":   {3, 4},
		"bd":   {2, 4},
		"ad":   {1, 4},
		"bcd":  {2, 3, 4},
	}
	for name, ks := range sets {
		root.SetChord(trie.SetOf(ks...), name)
	}
	seen := map[*trie.Trie[int, string]]string{}
	for name, ks := range sets {
		c := trieChordMustChord(t, root, trie.SetOf(ks...))
		trieChordValue(t, c, name, true)
		if other, dup := seen[c]; dup {
			t.Fatalf("sets %s and %s alias the same node", name, other)
		}
		seen[c] = name
	}
	// never-registered subset / superset / overlapping sets
	for _, ks := range [][]int{{1, 2, 3, 4, 5}, {1, 2, 4}, {1, 3, 4}, {5, 6}, {2, 5}} {
		trieChordMissingChord(t, root, trie.SetOf(ks...))
	}
	// single keys are separate from chords containing them
	for _, k := range []int{1, 2, 3, 4} {
		if c, ok := root.GetChild(k); ok || c != nil {
			t.Fatalf("GetChild(%d) should be missing; chords must not create single-key children", k)
		}
	}
}

// ---------- 1-key equivalence ----------

func TestTrieChordSingleKeyEquivalence(t *testing.T) {
	t.Parallel()

	t.Run("SetChord then GetChild", func(t *testing.T) {
		t.Parallel()
		root := trie.New[rune, int]()
		root.SetChord(trie.SetOf('a'), 1)
		c, ok := root.GetChild('a')
		if !ok {
			t.Fatalf("GetChild after 1-key SetChord missing")
		}
		trieChordValue(t, c, 1, true)
		if c2 := trieChordMustChord(t, root, trie.SetOf('a')); c2 != c {
			t.Fatalf("GetChord{a} and GetChild(a) differ")
		}
		if c3, _ := root.GetChild('a', 'a'); c3 != c {
			t.Fatalf("GetChild(a,a) (dupes collapse to 1) should equal GetChild(a)")
		}
	})

	t.Run("SetChild then GetChord", func(t *testing.T) {
		t.Parallel()
		root := trie.New[rune, int]()
		if got := root.SetChild('a', 2); got != root {
			t.Fatalf("SetChild should return receiver")
		}
		c := trieChordMustChord(t, root, trie.SetOf('a'))
		trieChordValue(t, c, 2, true)
		c2, _ := root.GetChild('a')
		if c != c2 {
			t.Fatalf("GetChord{a} and GetChild(a) differ")
		}
	})

	t.Run("they share one slot", func(t *testing.T) {
		t.Parallel()
		root := trie.New[rune, int]()
		root.SetChild('a', 1)
		root.SetChord(trie.SetOf('a', 'a'), 2) // overwrites child 'a'
		c, _ := root.GetChild('a')
		trieChordValue(t, c, 2, true)
		root.SetChild('a', 3)
		trieChordValue(t, trieChordMustChord(t, root, trie.SetOf('a')), 3, true)
	})
}

// ---------- parent links ----------

func TestTrieChordParentLinks(t *testing.T) {
	t.Parallel()
	root := trie.New[int, int]()
	root.SetChord(trie.SetOf(1, 2), 12)
	c := trieChordMustChord(t, root, trie.SetOf(1, 2))
	c.SetChild(3, 3)
	g, _ := c.GetChild(3)
	g.SetChord(trie.SetOf(4, 5, 6), 456)
	gg := trieChordMustChord(t, g, trie.SetOf(6, 5, 4))

	for _, tc := range []struct {
		name string
		n, p *trie.Trie[int, int]
		want bool
	}{
		{"chord child of root", c, root, true},
		{"grandchild of root", g, root, true},
		{"ordered child of chord", g, c, true},
		{"chord great-grandchild of root", gg, root, true},
		{"chord child of ordered child", gg, g, true},
		{"root not child of chord", root, c, false},
		{"node not child of itself", c, c, false},
		{"root not child of itself", root, root, false},
		{"child not child of descendant", c, gg, false},
		{"nil parent", gg, nil, false},
	} {
		if got := tc.n.IsChildOf(tc.p); got != tc.want {
			t.Errorf("%s: IsChildOf = %v, want %v", tc.name, got, tc.want)
		}
	}

	other := trie.New[int, int]()
	if gg.IsChildOf(other) {
		t.Errorf("node must not be child of an unrelated trie")
	}
}

// ---------- mixing chords and ordered children ----------

func TestTrieChordMixedWithOrderedChildren(t *testing.T) {
	t.Parallel()
	root := trie.New[string, string]()
	root.SetChild("a", "A").SetChild("b", "B").SetChord(trie.SetOf("a", "b"), "AB")
	root.SetChord(trie.SetOf("a", "b", "c"), "ABC")

	a, _ := root.GetChild("a")
	b, _ := root.GetChild("b")
	ab := trieChordMustChord(t, root, trie.SetOf("b", "a"))
	abc := trieChordMustChord(t, root, trie.SetOf("c", "a", "b"))
	trieChordValue(t, a, "A", true)
	trieChordValue(t, b, "B", true)
	trieChordValue(t, ab, "AB", true)
	trieChordValue(t, abc, "ABC", true)
	if a == ab || b == ab || ab == abc {
		t.Fatalf("chord and ordered children must be distinct nodes")
	}
	if _, ok := root.GetChild("c"); ok {
		t.Fatalf("no single child 'c' registered")
	}

	// overwriting a child doesn't touch chords and vice versa
	root.SetChild("a", "A2")
	trieChordValue(t, trieChordMustChord(t, root, trie.SetOf("a", "b")), "AB", true)
	root.SetChord(trie.SetOf("a", "b"), "AB2")
	a2, _ := root.GetChild("a")
	trieChordValue(t, a2, "A2", true)
	if b2, _ := root.GetChild("b"); b2 != b {
		t.Fatalf("child b changed after unrelated chord overwrite")
	}

	// sequence: ordered then chord then ordered
	a2.SetChord(trie.SetOf("x", "y"), "a.xy")
	xy := trieChordMustChord(t, a2, trie.SetOf("y", "x"))
	xy.SetChild("z", "a.xy.z")
	z, ok := xy.GetChild("z")
	if !ok {
		t.Fatalf("a -> {x,y} -> z missing")
	}
	trieChordValue(t, z, "a.xy.z", true)
	if !z.IsChildOf(root) || !z.IsChildOf(a2) || !z.IsChildOf(xy) {
		t.Fatalf("ancestry broken along mixed path")
	}
	// the chord is local to a2, not root
	trieChordMissingChord(t, root, trie.SetOf("x", "y"))
}

// SetValue / DropValue on chord children
func TestTrieChordValueOps(t *testing.T) {
	t.Parallel()
	root := trie.New[int, int]()
	root.SetChord(trie.SetOf(1, 2))
	c := trieChordMustChord(t, root, trie.SetOf(1, 2))
	trieChordValue(t, c, 0, false)
	c.SetValue(0) // zero value but valid
	trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(2, 1)), 0, true)
	c.DropValue()
	trieChordValue(t, c, 0, false)
}

// ---------- generic key types ----------

type trieChordKey struct {
	Code int
	Mod  string
}

func TestTrieChordGenericKeyTypes(t *testing.T) {
	t.Parallel()

	t.Run("struct", func(t *testing.T) {
		t.Parallel()
		root := trie.New[trieChordKey, int]()
		k1, k2, k3 := trieChordKey{1, "ctrl"}, trieChordKey{1, "alt"}, trieChordKey{2, "ctrl"}
		root.SetChord(trie.SetOf(k1, k2), 12)
		root.SetChord(trie.SetOf(k1, k3), 13)
		trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(trieChordKey{1, "alt"}, trieChordKey{1, "ctrl"})), 12, true)
		trieChordValue(t, trieChordMustChord(t, root, trie.SetOf(k3, k1)), 13, true)
		trieChordMissingChord(t, root, trie.SetOf(k2, k3))
	})

	t.Run("interface", func(t *testing.T) {
		t.Parallel()
		root := trie.New[any, string]()
		root.SetChord(trie.SetOf[any](1, "x"), "int1")
		root.SetChord(trie.SetOf[any](int64(1), "x"), "int64-1")
		trieChordValue(t, trieChordMustChord(t, root, trie.SetOf[any]("x", 1)), "int1", true)
		trieChordValue(t, trieChordMustChord(t, root, trie.SetOf[any]("x", int64(1))), "int64-1", true)
		trieChordMissingChord(t, root, trie.SetOf[any]("x", uint(1)))
	})
}

// ---------- property test vs naive reference ----------

// trieChordModel applies a stream of ops (from bytes) to a trie root and a
// reference map keyed by the canonical sorted set, then checks they agree.
// Sets of size 1 share a slot with SetChild; size 0 is a no-op.
func trieChordModel(t *testing.T, data []byte) {
	t.Helper()
	root := trie.New[int, int]()
	ref := map[string]int{} // canon -> value (or -1 = present without value)
	const universe = 10

	next := func() (byte, bool) {
		if len(data) == 0 {
			return 0, false
		}
		b := data[0]
		data = data[1:]
		return b, true
	}
	step := 0
	for {
		op, ok := next()
		if !ok {
			break
		}
		step++
		n, _ := next()
		size := int(n % 6)
		ks := make([]int, 0, size)
		for i := 0; i < size; i++ {
			b, _ := next()
			ks = append(ks, int(b%universe))
		}
		key := trieChordCanon(ks)
		set := trie.SetOf(ks...)
		switch op % 4 {
		case 0, 1: // SetChord with value
			root.SetChord(set, step)
			if len(set) > 0 {
				ref[key] = step
			}
		case 2: // SetChord without value
			root.SetChord(set)
			if len(set) > 0 {
				ref[key] = -1
			}
		case 3: // SetChild for single key via the ordered API
			if len(ks) > 0 {
				root.SetChild(ks[0], step)
				ref[trieChordCanon(ks[:1])] = step
			}
		}
	}

	// enumerate every subset of the universe and compare
	for mask := 0; mask < 1<<universe; mask++ {
		var ks []int
		for b := 0; b < universe; b++ {
			if mask&(1<<b) != 0 {
				ks = append(ks, b)
			}
		}
		key := trieChordCanon(ks)
		want, present := ref[key]
		c, ok := root.GetChord(trie.SetOf(ks...))
		if ok != present {
			t.Fatalf("set {%s}: GetChord ok=%v, reference present=%v", key, ok, present)
		}
		if !ok {
			continue
		}
		if !c.IsChildOf(root) {
			t.Fatalf("set {%s}: node not a child of root", key)
		}
		v, valid := c.Value()
		if want == -1 {
			if valid {
				t.Fatalf("set {%s}: expected no value, got %d", key, v)
			}
		} else if !valid || v != want {
			t.Fatalf("set {%s}: Value=(%d,%v), want (%d,true)", key, v, valid, want)
		}
		if len(ks) == 1 {
			if c2, ok2 := root.GetChild(ks[0]); !ok2 || c2 != c {
				t.Fatalf("set {%s}: GetChild disagrees with GetChord", key)
			}
		}
	}
}

func TestTrieChordPropertyRandom(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(20261217))
	for iter := 0; iter < 60; iter++ {
		data := make([]byte, 50+rng.Intn(600))
		rng.Read(data)
		trieChordModel(t, data)
	}
}

func FuzzTrieChordModel(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 2, 1, 2, 0, 2, 2, 1})
	f.Add([]byte{0, 3, 1, 2, 3, 2, 3, 3, 2, 1, 3, 1, 5})
	f.Add([]byte{1, 5, 9, 8, 7, 6, 5, 2, 5, 5, 6, 7, 8, 9})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			t.Skip()
		}
		trieChordModel(t, data)
	})
}
