// Package javahash reproduces Java's String and List hash codes and the iteration order of the
// JDK 17 java.util.HashMap and java.util.concurrent.ConcurrentHashMap after a sequence of puts.
//
// The repair engine needs it because Java's coalesced repair segments depend on the order in
// which those maps are iterated (see RepairRunService). Each function simulates the JDK insert
// by insert, with bins as slices, and ports the JDK's sizing arithmetic exactly. The fixture in
// internal/service/testdata/runservice proves the result against a real JVM.
package javahash

import (
	"errors"
	"fmt"
	"math/bits"
	"unicode/utf16"
)

// ErrTreeified is returned when a bin would turn into a red-black tree (or, for
// ConcurrentHashMap, when treeifyBin would run at all). Java's iteration order of a tree bin is
// not emulated. It needs 9 keys whose hashes share the low bits of the table index.
var ErrTreeified = errors.New("javahash: a bin was treeified; Java's order is not emulated")

const (
	treeifyThreshold   = 8       // HashMap.TREEIFY_THRESHOLD, ConcurrentHashMap.TREEIFY_THRESHOLD
	minTreeifyCapacity = 64      // HashMap.MIN_TREEIFY_CAPACITY, ConcurrentHashMap.MIN_TREEIFY_CAPACITY
	maximumCapacity    = 1 << 30 // HashMap.MAXIMUM_CAPACITY, ConcurrentHashMap.MAXIMUM_CAPACITY
	defaultCapacity    = 16      // HashMap.DEFAULT_INITIAL_CAPACITY, ConcurrentHashMap.DEFAULT_CAPACITY
	defaultLoadFactor  = float32(0.75)
	concurrentHashBits = 0x7fffffff // ConcurrentHashMap.HASH_BITS
	maxInt32           = int32(^uint32(0) >> 1)
)

// StringHash is java.lang.String.hashCode: s[0]*31^(n-1) + ... over UTF-16 code units.
func StringHash(s string) int32 {
	var h int32
	for _, u := range utf16.Encode([]rune(s)) {
		h = 31*h + int32(u)
	}
	return h
}

// ListHash is java.util.AbstractList.hashCode over a list of strings (no nulls).
func ListHash(items []string) int32 {
	h := int32(1)
	for _, s := range items {
		h = 31*h + StringHash(s)
	}
	return h
}

// node is an entry: the index of its key in the input and its (spread) hash.
type node struct {
	idx  int
	hash int32
}

// HashMapOrder returns the iteration order of `new HashMap<>()` (and `new HashSet<>()`) after
// putting distinct keys with these hashCodes in this order, as indexes into hashes.
func HashMapOrder(hashes []int32) ([]int, error) {
	m := &hashMap{loadFactor: defaultLoadFactor}
	return m.order(hashes)
}

// HashMapOrderWithCapacity is HashMapOrder for `new HashMap<>(initialCapacity)`.
func HashMapOrderWithCapacity(hashes []int32, initialCapacity int) ([]int, error) {
	// Java: HashMap(int, float)
	if initialCapacity < 0 {
		return nil, fmt.Errorf("javahash: illegal initial capacity: %d", initialCapacity)
	}
	if initialCapacity > maximumCapacity {
		initialCapacity = maximumCapacity
	}
	m := &hashMap{loadFactor: defaultLoadFactor, threshold: tableSizeFor(int32(initialCapacity))}
	return m.order(hashes)
}

type hashMap struct {
	table      [][]node
	threshold  int32
	loadFactor float32
	size       int32
}

func (m *hashMap) order(hashes []int32) ([]int, error) {
	for i, h := range hashes {
		if err := m.putVal(node{idx: i, hash: hashMapHash(h)}); err != nil {
			return nil, err
		}
	}
	return iterate(m.table), nil
}

// hashMapHash is HashMap.hash: h ^ (h >>> 16).
func hashMapHash(h int32) int32 {
	return h ^ int32(uint32(h)>>16) //nolint:gosec // G115: reinterprets the bits, for Java's >>>
}

// tableSizeFor is HashMap.tableSizeFor.
func tableSizeFor(c int32) int32 {
	// -1 >>> numberOfLeadingZeros(cap - 1); Java masks the shift distance to 5 bits.
	n := int32(^uint32(0) >> (uint(bits.LeadingZeros32(uint32(c-1))) & 31)) //nolint:gosec // G115: reinterprets the bits, as numberOfLeadingZeros does
	switch {
	case n < 0:
		return 1
	case n >= maximumCapacity:
		return maximumCapacity
	default:
		return n + 1
	}
}

// putVal is HashMap.putVal for a key not yet in the map.
func (m *hashMap) putVal(e node) error {
	if len(m.table) == 0 {
		m.resize()
	}
	n := int32(len(m.table)) //nolint:gosec // G115: a table has at most maximumCapacity (1<<30) bins
	i := (n - 1) & e.hash
	bin := m.table[i]
	m.table[i] = append(bin, e)
	if len(bin) > 0 {
		// binCount = len(bin)-1 when the new node is linked after the last one.
		if len(bin)-1 >= treeifyThreshold-1 {
			if err := m.treeifyBin(); err != nil {
				return err
			}
		}
	}
	m.size++
	if m.size > m.threshold {
		m.resize()
	}
	return nil
}

// treeifyBin is HashMap.treeifyBin: a small table resizes instead of treeifying.
func (m *hashMap) treeifyBin() error {
	if len(m.table) < minTreeifyCapacity {
		m.resize()
		return nil
	}
	return ErrTreeified
}

// resize is HashMap.resize with the order-preserving lo/hi split of list bins.
func (m *hashMap) resize() {
	oldTab := m.table
	oldCap := int32(len(oldTab)) //nolint:gosec // G115: a table has at most maximumCapacity (1<<30) bins
	oldThr := m.threshold
	var newCap, newThr int32
	if oldCap > 0 {
		if oldCap >= maximumCapacity {
			m.threshold = maxInt32
			return
		}
		newCap = oldCap << 1
		if newCap < maximumCapacity && oldCap >= defaultCapacity {
			newThr = oldThr << 1
		}
	} else if oldThr > 0 {
		newCap = oldThr
	} else {
		newCap = defaultCapacity
		newThr = int32(defaultLoadFactor * defaultCapacity)
	}
	if newThr == 0 {
		ft := float32(newCap) * m.loadFactor
		if newCap < maximumCapacity && ft < float32(maximumCapacity) {
			newThr = int32(ft)
		} else {
			newThr = maxInt32
		}
	}
	m.threshold = newThr
	newTab := make([][]node, newCap)
	m.table = newTab
	for j, bin := range oldTab {
		if len(bin) == 1 {
			newTab[bin[0].hash&(newCap-1)] = bin
			continue
		}
		var lo, hi []node
		for _, e := range bin {
			if e.hash&oldCap == 0 {
				lo = append(lo, e)
			} else {
				hi = append(hi, e)
			}
		}
		if lo != nil {
			newTab[j] = lo
		}
		if hi != nil {
			newTab[int32(j)+oldCap] = hi
		}
	}
}

// ConcurrentHashMapOrder returns the iteration order of `new ConcurrentHashMap<>()` after
// putting distinct keys with these hashCodes in this order (put or putIfAbsent alike), as
// indexes into hashes.
func ConcurrentHashMapOrder(hashes []int32) ([]int, error) {
	var (
		table   [][]node
		sizeCtl int32 // ConcurrentHashMap() leaves sizeCtl at 0
		count   int64
	)
	for i, h := range hashes {
		e := node{idx: i, hash: spread(h)}
		// Java: initTable
		if len(table) == 0 {
			n := int32(defaultCapacity)
			if sizeCtl > 0 {
				n = sizeCtl
			}
			table = make([][]node, n)
			sizeCtl = n - int32(uint32(n)>>2) //nolint:gosec // G115: n is in 1..1<<30
		}
		n := int32(len(table)) //nolint:gosec // G115: a table has at most maximumCapacity (1<<30) bins
		idx := (n - 1) & e.hash
		binCount := len(table[idx]) // nodes walked before linking at the tail
		table[idx] = append(table[idx], e)
		if binCount >= treeifyThreshold {
			// treeifyBin: tryPresize (table < 64) or a TreeBin; neither is emulated.
			return nil, ErrTreeified
		}
		// Java: addCount(1L, binCount), single-threaded: baseCount CAS always succeeds.
		count++
		for count >= int64(sizeCtl) && len(table) < maximumCapacity {
			table = transfer(table)
			n := int32(len(table)) / 2 //nolint:gosec // G115: a table has at most maximumCapacity (1<<30) bins
			sizeCtl = (n << 1) - int32(uint32(n)>>1)
		}
	}
	return iterate(table), nil
}

// spread is ConcurrentHashMap.spread.
func spread(h int32) int32 {
	return (h ^ int32(uint32(h)>>16)) & concurrentHashBits //nolint:gosec // G115: reinterprets the bits, for Java's >>>
}

// transfer is ConcurrentHashMap.transfer for list bins: the nodes from lastRun to the end keep
// their order; every node before lastRun is prepended to its half, so those reverse.
func transfer(tab [][]node) [][]node {
	n := int32(len(tab)) //nolint:gosec // G115: a table has at most maximumCapacity (1<<30) bins
	next := make([][]node, n<<1)
	for i := n - 1; i >= 0; i-- {
		bin := tab[i]
		if len(bin) == 0 {
			continue
		}
		runBit := bin[0].hash & n
		lastRun := 0
		for p := 1; p < len(bin); p++ {
			if b := bin[p].hash & n; b != runBit {
				runBit = b
				lastRun = p
			}
		}
		var ln, hn []node
		if runBit == 0 {
			ln = append(ln, bin[lastRun:]...)
		} else {
			hn = append(hn, bin[lastRun:]...)
		}
		for p := 0; p < lastRun; p++ {
			if bin[p].hash&n == 0 {
				ln = append([]node{bin[p]}, ln...)
			} else {
				hn = append([]node{bin[p]}, hn...)
			}
		}
		next[i] = ln
		next[i+n] = hn
	}
	return next
}

// iterate walks bins 0..n-1, each front to back, as HashIterator and Traverser do.
func iterate(table [][]node) []int {
	out := []int{}
	for _, bin := range table {
		for _, e := range bin {
			out = append(out, e.idx)
		}
	}
	return out
}
