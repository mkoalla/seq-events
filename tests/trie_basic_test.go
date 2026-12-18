package tests

import (
	"testing"

	"seq-events/lib/trie"
)

type trieBasicPoint struct {
	X, Y int
}

// trieBasicMustChild fetches a single-key child and fails the test if absent.
func trieBasicMustChild[K comparable, V any](t *testing.T, n *trie.Trie[K, V], k K) *trie.Trie[K, V] {
	t.Helper()
	c, ok := n.GetChild(k)
	if !ok || c == nil {
		t.Fatalf("GetChild(%v): got (%v, %v), want existing child", k, c, ok)
	}
	return c
}

// trieBasicWalk walks an ordered path one key at a time (GetChild with several
// keys is a chord lookup, not a path walk).
func trieBasicWalk[K comparable, V any](n *trie.Trie[K, V], path ...K) (*trie.Trie[K, V], bool) {
	cur := n
	for _, k := range path {
		c, ok := cur.GetChild(k)
		if !ok {
			return nil, false
		}
		cur = c
	}
	return cur, true
}

func TestTrieBasicNew(t *testing.T) {
	t.Parallel()

	t.Run("no value", func(t *testing.T) {
		t.Parallel()
		n := trie.New[string, int]()
		if n == nil {
			t.Fatal("New returned nil")
		}
		v, ok := n.Value()
		if ok || v != 0 {
			t.Fatalf("Value() = (%v, %v), want (0, false)", v, ok)
		}
	})

	t.Run("with value", func(t *testing.T) {
		t.Parallel()
		n := trie.New[string](42)
		v, ok := n.Value()
		if !ok || v != 42 {
			t.Fatalf("Value() = (%v, %v), want (42, true)", v, ok)
		}
	})

	t.Run("zero value is still valid", func(t *testing.T) {
		t.Parallel()
		n := trie.New[string](0)
		v, ok := n.Value()
		if !ok || v != 0 {
			t.Fatalf("Value() = (%v, %v), want (0, true)", v, ok)
		}
	})

	t.Run("extra values ignored, first wins", func(t *testing.T) {
		t.Parallel()
		n := trie.New[string](1, 2, 3)
		v, ok := n.Value()
		if !ok || v != 1 {
			t.Fatalf("Value() = (%v, %v), want (1, true)", v, ok)
		}
	})

	t.Run("distinct instances", func(t *testing.T) {
		t.Parallel()
		a := trie.New[int, int]()
		b := trie.New[int, int]()
		if a == b {
			t.Fatal("New returned the same pointer twice")
		}
		a.SetValue(5)
		if _, ok := b.Value(); ok {
			t.Fatal("setting value on one trie affected another")
		}
	})
}

func TestTrieBasicSetChildReturnsReceiver(t *testing.T) {
	t.Parallel()
	root := trie.New[string, int]()
	if got := root.SetChild("a"); got != root {
		t.Fatalf("SetChild returned %p, want receiver %p", got, root)
	}
	if got := root.SetChild("b", 1); got != root {
		t.Fatalf("SetChild with value returned %p, want receiver %p", got, root)
	}
	// chaining builds siblings, not a path
	root.SetChild("x", 1).SetChild("y", 2).SetChild("z", 3)
	for k, want := range map[string]int{"x": 1, "y": 2, "z": 3} {
		c := trieBasicMustChild(t, root, k)
		if v, ok := c.Value(); !ok || v != want {
			t.Fatalf("child %q Value() = (%v, %v), want (%v, true)", k, v, ok, want)
		}
		if !c.IsChildOf(root) {
			t.Fatalf("child %q not IsChildOf root", k)
		}
	}
	if _, ok := trieBasicWalk(root, "x", "y"); ok {
		t.Fatal("chained SetChild unexpectedly created a nested path x->y")
	}
}

func TestTrieBasicSetChildValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		vals   []int
		wantV  int
		wantOK bool
	}{
		{"no value", nil, 0, false},
		{"one value", []int{7}, 7, true},
		{"zero value", []int{0}, 0, true},
		{"many values first wins", []int{9, 8, 7}, 9, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := trie.New[string, int]()
			root.SetChild("k", tc.vals...)
			c := trieBasicMustChild(t, root, "k")
			v, ok := c.Value()
			if v != tc.wantV || ok != tc.wantOK {
				t.Fatalf("Value() = (%v, %v), want (%v, %v)", v, ok, tc.wantV, tc.wantOK)
			}
			if _, ok := root.Value(); ok {
				t.Fatal("SetChild made the parent's value valid")
			}
		})
	}
}

func TestTrieBasicSetChildOverwrite(t *testing.T) {
	t.Parallel()

	t.Run("replaces node and value", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1)
		first := trieBasicMustChild(t, root, "a")
		root.SetChild("a", 2)
		second := trieBasicMustChild(t, root, "a")
		if v, ok := second.Value(); !ok || v != 2 {
			t.Fatalf("new child Value() = (%v, %v), want (2, true)", v, ok)
		}
		// Whether the node is reused is an implementation detail; mutating a
		// handle obtained before the overwrite must not leak into the new tree.
		if first != second {
			first.SetChild("leak", 99)
			if _, ok := second.GetChild("leak"); ok {
				t.Fatal("SetChild on replaced node changed the live child")
			}
		}
	})

	t.Run("overwrite without value clears value", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1)
		root.SetChild("a")
		c := trieBasicMustChild(t, root, "a")
		if v, ok := c.Value(); ok || v != 0 {
			t.Fatalf("Value() = (%v, %v), want (0, false)", v, ok)
		}
	})

	t.Run("overwrite discards subtree", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a")
		trieBasicMustChild(t, root, "a").SetChild("b", 5)
		if _, ok := trieBasicWalk(root, "a", "b"); !ok {
			t.Fatal("setup: a->b missing")
		}
		root.SetChild("a")
		if n, ok := trieBasicWalk(root, "a", "b"); ok {
			t.Fatalf("a->b survived overwrite of a: %v", n)
		}
	})

	t.Run("siblings unaffected", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1).SetChild("b", 2)
		b := trieBasicMustChild(t, root, "b")
		root.SetChild("a", 3)
		if b2 := trieBasicMustChild(t, root, "b"); b2 != b {
			t.Fatal("overwriting a replaced sibling b")
		}
	})

	t.Run("replaced node is no longer a child", func(t *testing.T) {
		t.Parallel()
		// After SetChild overwrites key "a", the old node is unreachable from
		// root, so it should not claim to be root's child.
		root := trie.New[string, int]()
		root.SetChild("a")
		old := trieBasicMustChild(t, root, "a")
		root.SetChild("a")
		if old.IsChildOf(root) {
			t.Errorf("BUG: node replaced by SetChild still reports IsChildOf(root)=true; " +
				"expected false since root no longer references it (SetChild does not clear the old node's parent pointer)")
		}
	})
}

func TestTrieBasicGetChild(t *testing.T) {
	t.Parallel()

	t.Run("zero keys", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1)
		c, ok := root.GetChild()
		if ok || c != nil {
			t.Fatalf("GetChild() = (%v, %v), want (nil, false)", c, ok)
		}
	})

	t.Run("one key present and missing", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1)
		if c, ok := root.GetChild("a"); !ok || c == nil {
			t.Fatalf("GetChild(a) = (%v, %v)", c, ok)
		}
		if c, ok := root.GetChild("b"); ok || c != nil {
			t.Fatalf("GetChild(b) = (%v, %v), want (nil, false)", c, ok)
		}
		if c, ok := root.GetChild(""); ok || c != nil {
			t.Fatalf("GetChild(\"\") = (%v, %v), want (nil, false)", c, ok)
		}
	})

	t.Run("lookup only looks at direct children", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a")
		trieBasicMustChild(t, root, "a").SetChild("b", 1)
		if c, ok := root.GetChild("b"); ok {
			t.Fatalf("grandchild b found from root: %v", c)
		}
	})

	t.Run("many keys is chord lookup, not path walk", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a")
		trieBasicMustChild(t, root, "a").SetChild("b", 1)
		// ordered path a->b exists, but GetChild("a","b") is a chord {a,b}
		if c, ok := root.GetChild("a", "b"); ok || c != nil {
			t.Fatalf("GetChild(a,b) walked the path: (%v, %v)", c, ok)
		}
		root.SetChord(trie.SetOf("a", "b"), 2)
		c, ok := root.GetChild("b", "a")
		if !ok {
			t.Fatal("GetChild(b,a) did not find chord {a,b}")
		}
		if v, _ := c.Value(); v != 2 {
			t.Fatalf("chord value = %v, want 2", v)
		}
	})

	t.Run("many identical keys collapse to single key", func(t *testing.T) {
		t.Parallel()
		root := trie.New[string, int]()
		root.SetChild("a", 1)
		want := trieBasicMustChild(t, root, "a")
		c, ok := root.GetChild("a", "a", "a")
		if !ok || c != want {
			t.Fatalf("GetChild(a,a,a) = (%v, %v), want child a", c, ok)
		}
	})
}

func TestTrieBasicPathWalk(t *testing.T) {
	t.Parallel()
	root := trie.New[string, string]()
	paths := [][]string{
		{"a"},
		{"a", "b"},
		{"a", "b", "c"},
		{"a", "x"},
		{"q", "r", "s", "t"},
	}
	// build each path, storing the joined path as value at the leaf
	for _, p := range paths {
		cur := root
		for i, k := range p {
			next, ok := cur.GetChild(k)
			if !ok {
				cur.SetChild(k)
				next = trieBasicMustChild(t, cur, k)
			}
			if i == len(p)-1 {
				next.SetValue(trieBasicJoin(p))
			}
			cur = next
		}
	}

	tests := []struct {
		path   []string
		found  bool
		wantV  string
		wantOK bool
	}{
		{nil, true, "", false}, // root
		{[]string{"a"}, true, "a", true},
		{[]string{"a", "b"}, true, "a/b", true},
		{[]string{"a", "b", "c"}, true, "a/b/c", true},
		{[]string{"a", "x"}, true, "a/x", true},
		{[]string{"q", "r", "s", "t"}, true, "q/r/s/t", true},
		{[]string{"b"}, false, "", false},
	}
	for _, tc := range tests {
		t.Run(trieBasicJoin(tc.path), func(t *testing.T) {
			t.Parallel()
			n, ok := trieBasicWalk(root, tc.path...)
			if ok != tc.found {
				t.Fatalf("walk found=%v, want %v", ok, tc.found)
			}
			if !ok {
				return
			}
			v, vok := n.Value()
			if v != tc.wantV || vok != tc.wantOK {
				t.Fatalf("Value() = (%q, %v), want (%q, %v)", v, vok, tc.wantV, tc.wantOK)
			}
			// every node on the path is a descendant of root, and of each prefix
			if len(tc.path) > 0 && !n.IsChildOf(root) {
				t.Fatal("node not IsChildOf root")
			}
			for i := 1; i < len(tc.path); i++ {
				anc, _ := trieBasicWalk(root, tc.path[:i]...)
				if !n.IsChildOf(anc) {
					t.Fatalf("node not IsChildOf prefix %v", tc.path[:i])
				}
			}
		})
	}
}

func trieBasicJoin(p []string) string {
	if len(p) == 0 {
		return "<root>"
	}
	s := p[0]
	for _, k := range p[1:] {
		s += "/" + k
	}
	return s
}

func TestTrieBasicValueLifecycle(t *testing.T) {
	t.Parallel()
	n := trie.New[int, string]()
	check := func(step, wantV string, wantOK bool) {
		t.Helper()
		v, ok := n.Value()
		if v != wantV || ok != wantOK {
			t.Fatalf("%s: Value() = (%q, %v), want (%q, %v)", step, v, ok, wantV, wantOK)
		}
	}
	check("fresh", "", false)
	n.SetValue("x")
	check("SetValue x", "x", true)
	n.SetValue("y")
	check("SetValue y", "y", true)
	n.SetValue("")
	check("SetValue zero", "", true)
	n.DropValue()
	check("DropValue", "", false)
	n.DropValue()
	check("DropValue again", "", false)
	n.SetValue("z")
	check("SetValue after drop", "z", true)
}

func TestTrieBasicDropValueResetsToZero(t *testing.T) {
	t.Parallel()
	x := 5
	n := trie.New[int](&x)
	n.DropValue()
	v, ok := n.Value()
	if ok || v != nil {
		t.Fatalf("Value() after DropValue = (%v, %v), want (nil, false)", v, ok)
	}

}

func TestTrieBasicValueDoesNotAffectStructure(t *testing.T) {
	t.Parallel()
	root := trie.New[string, int]()
	root.SetChild("a", 1)
	a := trieBasicMustChild(t, root, "a")
	a.SetChild("b", 2)

	a.DropValue()
	if c := trieBasicMustChild(t, root, "a"); c != a {
		t.Fatal("DropValue replaced the node")
	}
	if b, ok := a.GetChild("b"); !ok {
		t.Fatal("DropValue removed children")
	} else if v, vok := b.Value(); !vok || v != 2 {
		t.Fatalf("child value changed: (%v, %v)", v, vok)
	}
	root.SetValue(9)
	if c := trieBasicMustChild(t, root, "a"); c != a {
		t.Fatal("SetValue on parent replaced child")
	}
	if _, ok := a.Value(); ok {
		t.Fatal("SetValue on parent made child valid")
	}
}

func TestTrieBasicIsChildOf(t *testing.T) {
	t.Parallel()
	// root -> a -> b -> c ; root -> x ; other is an unrelated tree
	root := trie.New[string, int]()
	root.SetChild("a").SetChild("x")
	a := trieBasicMustChild(t, root, "a")
	x := trieBasicMustChild(t, root, "x")
	a.SetChild("b")
	b := trieBasicMustChild(t, a, "b")
	b.SetChild("c")
	c := trieBasicMustChild(t, b, "c")
	other := trie.New[string, int]()
	other.SetChild("a")
	otherA := trieBasicMustChild(t, other, "a")

	tests := []struct {
		name string
		n, p *trie.Trie[string, int]
		want bool
	}{
		{"direct child", a, root, true},
		{"grandchild", b, root, true},
		{"root self", root, root, false},
		{"leaf self", c, c, false},
		{"parent of child", root, a, false},
		{"ancestor of descendant", a, c, false},
		{"sibling", x, a, false},
		{"unrelated tree same key", otherA, root, false},
		{"node of other root", a, other, false},
		{"nil parent", a, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.n.IsChildOf(tc.p); got != tc.want {
				t.Fatalf("IsChildOf = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTrieBasicSameKeyDifferentParents(t *testing.T) {
	t.Parallel()
	root := trie.New[string, int]()
	root.SetChild("a").SetChild("b")
	a := trieBasicMustChild(t, root, "a")
	b := trieBasicMustChild(t, root, "b")
	a.SetChild("k", 1)
	b.SetChild("k", 2)
	ak := trieBasicMustChild(t, a, "k")
	bk := trieBasicMustChild(t, b, "k")
	if ak == bk {
		t.Fatal("same key under different parents shares a node")
	}
	if v, _ := ak.Value(); v != 1 {
		t.Fatalf("a/k = %v, want 1", v)
	}
	if v, _ := bk.Value(); v != 2 {
		t.Fatalf("b/k = %v, want 2", v)
	}
	if !ak.IsChildOf(a) || ak.IsChildOf(b) || !bk.IsChildOf(b) || bk.IsChildOf(a) {
		t.Fatal("IsChildOf confused nodes under the same key in different parents")
	}
}

func TestTrieBasicDeepChain(t *testing.T) {
	t.Parallel()
	const depth = 100
	root := trie.New[int, int]()
	nodes := make([]*trie.Trie[int, int], 0, depth+1)
	nodes = append(nodes, root)
	cur := root
	for i := range depth {
		cur.SetChild(i, i)
		cur = trieBasicMustChild(t, cur, i)
		nodes = append(nodes, cur)
	}
	leaf := nodes[depth]
	for _, i := range []int{0, 1, depth / 2, depth - 1} {
		if !leaf.IsChildOf(nodes[i]) {
			t.Fatalf("leaf not IsChildOf node at depth %d", i)
		}
		if nodes[i].IsChildOf(leaf) {
			t.Fatalf("node at depth %d IsChildOf leaf", i)
		}
	}
	if v, ok := leaf.Value(); !ok || v != depth-1 {
		t.Fatalf("leaf Value() = (%v, %v), want (%d, true)", v, ok, depth-1)
	}
}

func TestTrieBasicValueTypes(t *testing.T) {
	t.Parallel()
	type payload struct {
		N    int
		Tags []string
	}
	root := trie.New[string, payload]()
	root.SetChild("p", payload{N: 1, Tags: []string{"x"}})
	c := trieBasicMustChild(t, root, "p")
	v, ok := c.Value()
	if !ok || v.N != 1 || len(v.Tags) != 1 || v.Tags[0] != "x" {
		t.Fatalf("Value() = (%+v, %v)", v, ok)
	}
	c.DropValue()
	if v3, ok := c.Value(); ok || v3.N != 0 || v3.Tags != nil {
		t.Fatalf("after DropValue Value() = (%+v, %v), want zero, false", v3, ok)
	}
}

func TestTrieBasicGenericKeys(t *testing.T) {
	t.Parallel()

	t.Run("int", func(t *testing.T) {
		t.Parallel()
		root := trie.New[int, string]()
		root.SetChild(0, "zero").SetChild(-1, "neg").SetChild(1<<40, "big")
		for k, want := range map[int]string{0: "zero", -1: "neg", 1 << 40: "big"} {
			v, ok := trieBasicMustChild(t, root, k).Value()
			if !ok || v != want {
				t.Fatalf("key %d: (%q, %v), want %q", k, v, ok, want)
			}
		}
		if _, ok := root.GetChild(2); ok {
			t.Fatal("found missing int key")
		}
	})

	t.Run("struct", func(t *testing.T) {
		t.Parallel()
		root := trie.New[trieBasicPoint, string]()
		root.SetChild(trieBasicPoint{1, 2}, "a").SetChild(trieBasicPoint{2, 1}, "b")
		for k, want := range map[trieBasicPoint]string{{1, 2}: "a", {2, 1}: "b"} {
			// equal value, different variable: lookup is by value equality
			key := trieBasicPoint{X: k.X, Y: k.Y}
			v, ok := trieBasicMustChild(t, root, key).Value()
			if !ok || v != want {
				t.Fatalf("key %v: (%q, %v), want %q", k, v, ok, want)
			}
		}
		if _, ok := root.GetChild(trieBasicPoint{1, 1}); ok {
			t.Fatal("found missing struct key")
		}
	})
}
