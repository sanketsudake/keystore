package skiplist

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
)

const (
	maxLevel    = 32
	probability = 0.25
)

// Entry represents a key-value pair with optional deletion marker
type Entry struct {
	Key       []byte
	Value     []byte
	Tombstone bool // true if this is a deletion marker
	SeqNum    uint64
}

// node represents a skip list node
type node struct {
	entry   Entry
	forward []*node
}

// SkipList is a concurrent skip list implementation
type SkipList struct {
	head     *node
	level    int
	size     int64
	memSize  int64 // approximate memory usage in bytes
	mu       sync.RWMutex
	seqNum   uint64
	randSrc  *rand.Rand
	randLock sync.Mutex
}

// New creates a new skip list
func New() *SkipList {
	return &SkipList{
		head: &node{
			forward: make([]*node, maxLevel),
		},
		level:   1,
		randSrc: rand.New(rand.NewSource(rand.Int63())),
	}
}

// randomLevel generates a random level for a new node
func (sl *SkipList) randomLevel() int {
	sl.randLock.Lock()
	defer sl.randLock.Unlock()

	level := 1
	for sl.randSrc.Float64() < probability && level < maxLevel {
		level++
	}
	return level
}

// Put inserts or updates a key-value pair
func (sl *SkipList) Put(key, value []byte) uint64 {
	return sl.putInternal(key, value, false)
}

// Delete marks a key as deleted (tombstone)
func (sl *SkipList) Delete(key []byte) uint64 {
	return sl.putInternal(key, nil, true)
}

func (sl *SkipList) putInternal(key, value []byte, tombstone bool) uint64 {
	sl.mu.Lock()
	defer sl.mu.Unlock()

	seq := atomic.AddUint64(&sl.seqNum, 1)
	update := make([]*node, maxLevel)
	current := sl.head

	for i := sl.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && bytes.Compare(current.forward[i].entry.Key, key) < 0 {
			current = current.forward[i]
		}
		update[i] = current
	}

	current = current.forward[0]

	// Update existing node
	if current != nil && bytes.Equal(current.entry.Key, key) {
		oldSize := len(current.entry.Value)
		current.entry.Value = value
		current.entry.Tombstone = tombstone
		current.entry.SeqNum = seq
		atomic.AddInt64(&sl.memSize, int64(len(value)-oldSize))
		return seq
	}

	// Insert new node
	level := sl.randomLevel()
	if level > sl.level {
		for i := sl.level; i < level; i++ {
			update[i] = sl.head
		}
		sl.level = level
	}

	newNode := &node{
		entry: Entry{
			Key:       key,
			Value:     value,
			Tombstone: tombstone,
			SeqNum:    seq,
		},
		forward: make([]*node, level),
	}

	for i := 0; i < level; i++ {
		newNode.forward[i] = update[i].forward[i]
		update[i].forward[i] = newNode
	}

	atomic.AddInt64(&sl.size, 1)
	atomic.AddInt64(&sl.memSize, int64(len(key)+len(value)+24)) // 24 bytes overhead estimate

	return seq
}

// Get retrieves a value by key
func (sl *SkipList) Get(key []byte) ([]byte, bool, bool) {
	sl.mu.RLock()
	defer sl.mu.RUnlock()

	current := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && bytes.Compare(current.forward[i].entry.Key, key) < 0 {
			current = current.forward[i]
		}
	}

	current = current.forward[0]
	if current != nil && bytes.Equal(current.entry.Key, key) {
		return current.entry.Value, current.entry.Tombstone, true
	}
	return nil, false, false
}

// Size returns the number of entries
func (sl *SkipList) Size() int64 {
	return atomic.LoadInt64(&sl.size)
}

// MemSize returns approximate memory usage in bytes
func (sl *SkipList) MemSize() int64 {
	return atomic.LoadInt64(&sl.memSize)
}

// Iterator provides iteration over the skip list
type Iterator struct {
	sl      *SkipList
	current *node
}

// NewIterator creates a new iterator
func (sl *SkipList) NewIterator() *Iterator {
	sl.mu.RLock()
	return &Iterator{
		sl:      sl,
		current: sl.head,
	}
}

// SeekToFirst moves to the first entry
func (it *Iterator) SeekToFirst() {
	it.current = it.sl.head.forward[0]
}

// Seek moves to the first entry >= key
func (it *Iterator) Seek(key []byte) {
	current := it.sl.head
	for i := it.sl.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && bytes.Compare(current.forward[i].entry.Key, key) < 0 {
			current = current.forward[i]
		}
	}
	it.current = current.forward[0]
}

// Valid returns true if iterator points to a valid entry
func (it *Iterator) Valid() bool {
	return it.current != nil
}

// Next advances the iterator
func (it *Iterator) Next() {
	if it.current != nil {
		it.current = it.current.forward[0]
	}
}

// Entry returns the current entry
func (it *Iterator) Entry() Entry {
	if it.current != nil {
		return it.current.entry
	}
	return Entry{}
}

// Close releases the iterator
func (it *Iterator) Close() {
	it.sl.mu.RUnlock()
}

// Entries returns all entries in sorted order (for flushing to SSTable)
// Returns deep copies to prevent data races with concurrent modifications
func (sl *SkipList) Entries() []Entry {
	sl.mu.RLock()
	defer sl.mu.RUnlock()

	entries := make([]Entry, 0, sl.size)
	current := sl.head.forward[0]
	for current != nil {
		// Deep copy the entry to prevent data races
		entry := Entry{
			Key:       make([]byte, len(current.entry.Key)),
			Value:     make([]byte, len(current.entry.Value)),
			Tombstone: current.entry.Tombstone,
			SeqNum:    current.entry.SeqNum,
		}
		copy(entry.Key, current.entry.Key)
		copy(entry.Value, current.entry.Value)
		entries = append(entries, entry)
		current = current.forward[0]
	}
	return entries
}
