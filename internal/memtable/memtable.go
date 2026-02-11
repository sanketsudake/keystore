package memtable

import (
	"sync"
	"sync/atomic"

	"github.com/sanketsudake/keystore/internal/skiplist"
)

// MemTable is an in-memory table backed by a skip list
type MemTable struct {
	sl        *skiplist.SkipList
	id        uint64
	immutable atomic.Bool
	mu        sync.RWMutex
}

// New creates a new memtable
func New(id uint64) *MemTable {
	return &MemTable{
		sl: skiplist.New(),
		id: id,
	}
}

// Put inserts or updates a key-value pair
func (m *MemTable) Put(key, value []byte) (uint64, error) {
	if m.immutable.Load() {
		return 0, ErrImmutable
	}
	seq := m.sl.Put(key, value)
	return seq, nil
}

// Delete marks a key as deleted
func (m *MemTable) Delete(key []byte) (uint64, error) {
	if m.immutable.Load() {
		return 0, ErrImmutable
	}
	seq := m.sl.Delete(key)
	return seq, nil
}

// Get retrieves a value by key
// Returns (value, tombstone, found)
func (m *MemTable) Get(key []byte) ([]byte, bool, bool) {
	return m.sl.Get(key)
}

// Size returns the number of entries
func (m *MemTable) Size() int64 {
	return m.sl.Size()
}

// MemSize returns approximate memory usage
func (m *MemTable) MemSize() int64 {
	return m.sl.MemSize()
}

// ID returns the memtable ID
func (m *MemTable) ID() uint64 {
	return m.id
}

// MakeImmutable marks the memtable as immutable
func (m *MemTable) MakeImmutable() {
	m.immutable.Store(true)
}

// IsImmutable returns true if memtable is immutable
func (m *MemTable) IsImmutable() bool {
	return m.immutable.Load()
}

// Entries returns all entries for flushing
func (m *MemTable) Entries() []skiplist.Entry {
	return m.sl.Entries()
}

// NewIterator creates an iterator
func (m *MemTable) NewIterator() *skiplist.Iterator {
	return m.sl.NewIterator()
}

// Error types
type Error string

func (e Error) Error() string { return string(e) }

const (
	ErrImmutable Error = "memtable is immutable"
)
