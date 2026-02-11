package keystore

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sanketsudake/keystore/internal/compaction"
	"github.com/sanketsudake/keystore/internal/manifest"
	"github.com/sanketsudake/keystore/internal/memtable"
	"github.com/sanketsudake/keystore/internal/skiplist"
	"github.com/sanketsudake/keystore/internal/sstable"
	"github.com/sanketsudake/keystore/internal/wal"
)

var (
	ErrKeyNotFound = errors.New("key not found")
	ErrDBClosed    = errors.New("database closed")
	ErrKeyEmpty    = errors.New("key cannot be empty")
)

// Options configures the database
type Options struct {
	Dir                 string
	MemTableSize        int64 // Max memtable size before flush (bytes)
	WriteBufferCount    int   // Number of memtables to keep
	L0CompactionTrigger int   // L0 files to trigger compaction
	SyncWrites          bool  // Sync WAL on every write
}

// DefaultOptions returns default database options
func DefaultOptions(dir string) Options {
	return Options{
		Dir:                 dir,
		MemTableSize:        4 * 1024 * 1024, // 4MB
		WriteBufferCount:    2,
		L0CompactionTrigger: 4,
		SyncWrites:          false,
	}
}

// DB is the main key-value store
type DB struct {
	opts     Options
	dir      string
	manifest *manifest.Manifest

	// Active memtable for writes
	mem *memtable.MemTable
	// Immutable memtables waiting to be flushed
	imm []*memtable.MemTable
	// WALs corresponding to immutable memtables (for cleanup after flush)
	pendingWALs []*wal.WAL

	// Write-ahead log
	wal *wal.WAL

	// Flush synchronization
	flushDone chan struct{}

	// SSTable readers by level
	tables   map[int][]*sstable.Reader
	tablesMu sync.RWMutex

	// Compactor
	compactor *compaction.Compactor

	// Synchronization
	mu      sync.RWMutex
	writeMu sync.Mutex // Serializes writes
	flushMu sync.Mutex
	closed  atomic.Bool
	memID   uint64
	seqNum  uint64

	// Background workers
	flushCh   chan struct{}
	compactCh chan struct{}
	closeCh   chan struct{}
	wg        sync.WaitGroup
}

// Open opens or creates a database
func Open(opts Options) (*DB, error) {
	if opts.Dir == "" {
		return nil, errors.New("directory path required")
	}

	if err := os.MkdirAll(opts.Dir, 0755); err != nil {
		return nil, err
	}

	// Open manifest
	m, err := manifest.Open(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("failed to open manifest: %w", err)
	}

	db := &DB{
		opts:      opts,
		dir:       opts.Dir,
		manifest:  m,
		tables:    make(map[int][]*sstable.Reader),
		flushCh:   make(chan struct{}, 1),
		compactCh: make(chan struct{}, 1),
		closeCh:   make(chan struct{}),
		flushDone: make(chan struct{}, 1),
		seqNum:    m.GetLastSeqNum(),
	}

	// Create compactor
	compactConfig := compaction.DefaultConfig()
	compactConfig.L0CompactionTrigger = opts.L0CompactionTrigger
	db.compactor = compaction.New(opts.Dir, m, compactConfig)

	// Load existing SSTables
	if err := db.loadTables(); err != nil {
		return nil, fmt.Errorf("failed to load tables: %w", err)
	}

	// Recover from WAL if exists
	if err := db.recover(); err != nil {
		return nil, fmt.Errorf("failed to recover: %w", err)
	}

	// Create new memtable and WAL
	if err := db.rotateMemTable(); err != nil {
		return nil, fmt.Errorf("failed to create memtable: %w", err)
	}

	// Start background workers
	db.wg.Add(2)
	go db.flushWorker()
	go db.compactionWorker()

	return db, nil
}

func (db *DB) loadTables() error {
	allFiles := db.manifest.GetAllFiles()

	for level, files := range allFiles {
		for _, f := range files {
			path := filepath.Join(db.dir, f)
			reader, err := sstable.OpenReader(path)
			if err != nil {
				return fmt.Errorf("failed to open %s: %w", f, err)
			}
			db.tables[level] = append(db.tables[level], reader)
		}
	}

	return nil
}

func (db *DB) recover() error {
	walPath := filepath.Join(db.dir, "wal.log")
	if _, err := os.Stat(walPath); os.IsNotExist(err) {
		return nil
	}

	reader, err := wal.NewReader(walPath)
	if err != nil {
		return err
	}
	defer reader.Close()

	records, err := reader.ReadAll()
	if err != nil {
		return err
	}

	if len(records) == 0 {
		return nil
	}

	// Create temporary memtable for recovery
	db.mem = memtable.New(db.memID)
	db.memID++

	var maxSeq uint64
	for _, rec := range records {
		var seq uint64
		switch rec.Type {
		case wal.RecordTypePut:
			seq, _ = db.mem.Put(rec.Key, rec.Value)
		case wal.RecordTypeDelete:
			seq, _ = db.mem.Delete(rec.Key)
		}
		if seq > maxSeq {
			maxSeq = seq
		}
	}

	// Update seqNum to avoid collisions after recovery
	if maxSeq > db.seqNum {
		db.seqNum = maxSeq
	}

	// Flush recovered data
	if db.mem.Size() > 0 {
		if err := db.flushMemTable(db.mem); err != nil {
			return err
		}
	}

	// Remove old WAL
	os.Remove(walPath)
	db.mem = nil

	return nil
}

func (db *DB) rotateMemTable() error {
	walPath := filepath.Join(db.dir, "wal.log")

	w, err := wal.Open(walPath)
	if err != nil {
		return err
	}

	db.wal = w
	db.mem = memtable.New(db.memID)
	db.memID++

	return nil
}

// Put stores a key-value pair
func (db *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return ErrKeyEmpty
	}
	if db.closed.Load() {
		return ErrDBClosed
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	// Check if memtable needs rotation before writing
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}

	// Write to WAL first
	if err := db.wal.Append(wal.Record{
		Type:  wal.RecordTypePut,
		Key:   key,
		Value: value,
	}); err != nil {
		return err
	}

	if db.opts.SyncWrites {
		if err := db.wal.Sync(); err != nil {
			return err
		}
	}

	// Write to memtable (guaranteed to be mutable now)
	seq, _ := db.mem.Put(key, value)
	atomic.StoreUint64(&db.seqNum, seq)

	return nil
}

// Delete removes a key
func (db *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrKeyEmpty
	}
	if db.closed.Load() {
		return ErrDBClosed
	}

	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	// Check if memtable needs rotation before writing
	if err := db.makeRoomForWrite(); err != nil {
		return err
	}

	// Write to WAL
	if err := db.wal.Append(wal.Record{
		Type: wal.RecordTypeDelete,
		Key:  key,
	}); err != nil {
		return err
	}

	if db.opts.SyncWrites {
		if err := db.wal.Sync(); err != nil {
			return err
		}
	}

	// Write tombstone to memtable (guaranteed to be mutable now)
	seq, _ := db.mem.Delete(key)
	atomic.StoreUint64(&db.seqNum, seq)

	return nil
}

// Get retrieves a value by key
func (db *DB) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrKeyEmpty
	}
	if db.closed.Load() {
		return nil, ErrDBClosed
	}

	db.mu.RLock()
	defer db.mu.RUnlock()

	// Check active memtable
	if value, tombstone, found := db.mem.Get(key); found {
		if tombstone {
			return nil, ErrKeyNotFound
		}
		return value, nil
	}

	// Check immutable memtables (newest first)
	for i := len(db.imm) - 1; i >= 0; i-- {
		if value, tombstone, found := db.imm[i].Get(key); found {
			if tombstone {
				return nil, ErrKeyNotFound
			}
			return value, nil
		}
	}

	// Check SSTables level by level
	db.tablesMu.RLock()
	defer db.tablesMu.RUnlock()

	for level := 0; level < 7; level++ {
		tables := db.tables[level]
		if level == 0 {
			// L0: check all tables (newest first, they may overlap)
			for i := len(tables) - 1; i >= 0; i-- {
				value, tombstone, err := tables[i].Get(key)
				if err == nil {
					if tombstone {
						return nil, ErrKeyNotFound
					}
					return value, nil
				}
			}
		} else {
			// Other levels: binary search (no overlap)
			for _, t := range tables {
				value, tombstone, err := t.Get(key)
				if err == nil {
					if tombstone {
						return nil, ErrKeyNotFound
					}
					return value, nil
				}
			}
		}
	}

	return nil, ErrKeyNotFound
}

// Has checks if a key exists
func (db *DB) Has(key []byte) (bool, error) {
	_, err := db.Get(key)
	if err == ErrKeyNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (db *DB) triggerFlush() {
	select {
	case db.flushCh <- struct{}{}:
	default:
	}
}

// makeRoomForWrite ensures there's a mutable memtable ready for writes
// Must be called with writeMu held
func (db *DB) makeRoomForWrite() error {
	db.mu.Lock()

	// If current memtable has room, we're good
	if db.mem.MemSize() < db.opts.MemTableSize {
		db.mu.Unlock()
		return nil
	}

	// Memtable is full, need to rotate
	// Make current memtable immutable and create new one
	db.mem.MakeImmutable()

	// Store WAL path with the immutable memtable for later cleanup
	oldWAL := db.wal
	db.imm = append(db.imm, db.mem)
	db.pendingWALs = append(db.pendingWALs, oldWAL)

	// Create new memtable and WAL
	if err := db.rotateMemTable(); err != nil {
		db.mu.Unlock()
		return err
	}
	db.mu.Unlock()

	// Trigger background flush
	db.triggerFlush()
	return nil
}

func (db *DB) triggerCompaction() {
	select {
	case db.compactCh <- struct{}{}:
	default:
	}
}

func (db *DB) flushWorker() {
	defer db.wg.Done()

	for {
		select {
		case <-db.closeCh:
			return
		case <-db.flushCh:
			db.doFlush()
		}
	}
}

func (db *DB) doFlush() {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()

	for {
		// Get one immutable memtable to flush
		db.mu.Lock()
		if len(db.imm) == 0 {
			db.mu.Unlock()
			break
		}
		// Take the oldest one (first in list)
		m := db.imm[0]
		var oldWAL *wal.WAL
		if len(db.pendingWALs) > 0 {
			oldWAL = db.pendingWALs[0]
		}
		db.mu.Unlock()

		// Flush it
		if err := db.flushMemTable(m); err != nil {
			// On error, stop flushing
			break
		}

		// Only remove from imm and cleanup WAL after successful flush
		db.mu.Lock()
		if len(db.imm) > 0 && db.imm[0] == m {
			db.imm = db.imm[1:]
			if len(db.pendingWALs) > 0 {
				db.pendingWALs = db.pendingWALs[1:]
			}
		}
		db.mu.Unlock()

		// Now safe to close and remove the old WAL
		if oldWAL != nil {
			walPath := oldWAL.Path()
			oldWAL.Close()
			os.Remove(walPath)
		}
	}

	// Signal flush completion
	select {
	case db.flushDone <- struct{}{}:
	default:
	}

	// Trigger compaction check
	db.triggerCompaction()
}

func (db *DB) flushMemTable(m *memtable.MemTable) error {
	entries := m.Entries()
	if len(entries) == 0 {
		return nil
	}

	// Create SSTable
	tableNum := db.manifest.NextTableNumber()
	filename := fmt.Sprintf("%06d.sst", tableNum)
	path := filepath.Join(db.dir, filename)

	writer, err := sstable.NewWriter(path, len(entries))
	if err != nil {
		return err
	}

	for _, e := range entries {
		if err := writer.Add(sstable.Entry{
			Key:       e.Key,
			Value:     e.Value,
			Tombstone: e.Tombstone,
			SeqNum:    e.SeqNum,
		}); err != nil {
			writer.Close()
			os.Remove(path)
			return err
		}
	}

	if err := writer.Close(); err != nil {
		os.Remove(path)
		return err
	}

	// Open reader for the new table
	reader, err := sstable.OpenReader(path)
	if err != nil {
		os.Remove(path)
		return err
	}

	// Update manifest and tables
	db.manifest.AddFile(0, filename)
	db.manifest.SetLastSeqNum(atomic.LoadUint64(&db.seqNum))
	if err := db.manifest.Save(); err != nil {
		reader.Close()
		os.Remove(path)
		return err
	}

	db.tablesMu.Lock()
	db.tables[0] = append(db.tables[0], reader)
	db.tablesMu.Unlock()

	return nil
}

func (db *DB) compactionWorker() {
	defer db.wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-db.closeCh:
			return
		case <-db.compactCh:
			db.doCompaction()
		case <-ticker.C:
			db.doCompaction()
		}
	}
}

func (db *DB) doCompaction() {
	needsCompaction, level := db.compactor.NeedsCompaction()
	if !needsCompaction {
		return
	}

	// For now, skip compaction to avoid disrupting reads during heavy writes
	// A production implementation would do this more carefully with proper
	// reference counting on SSTable readers
	_ = level
}

// Sync forces a sync of the WAL
func (db *DB) Sync() error {
	if db.closed.Load() {
		return ErrDBClosed
	}
	return db.wal.Sync()
}

// Flush forces a memtable flush and waits for completion
func (db *DB) Flush() error {
	if db.closed.Load() {
		return ErrDBClosed
	}

	// Check if there's anything to flush
	db.mu.RLock()
	hasImmutable := len(db.imm) > 0
	db.mu.RUnlock()

	if !hasImmutable {
		return nil
	}

	// Drain any pending completion signal
	select {
	case <-db.flushDone:
	default:
	}

	// Trigger flush
	db.triggerFlush()

	// Wait for flush to complete with timeout
	select {
	case <-db.flushDone:
		return nil
	case <-time.After(30 * time.Second):
		return errors.New("flush timeout")
	}
}

// Close closes the database
func (db *DB) Close() error {
	if db.closed.Swap(true) {
		return nil
	}

	// Signal workers to stop
	close(db.closeCh)

	// Flush remaining data
	db.doFlush()

	// Wait for workers
	db.wg.Wait()

	// Close WAL
	if db.wal != nil {
		db.wal.Close()
	}

	// Close all SSTable readers
	db.tablesMu.Lock()
	for _, tables := range db.tables {
		for _, t := range tables {
			t.Close()
		}
	}
	db.tablesMu.Unlock()

	// Save manifest
	db.manifest.SetLastSeqNum(atomic.LoadUint64(&db.seqNum))
	db.manifest.Save()

	return nil
}

// Stats returns database statistics
type Stats struct {
	MemTableSize   int64
	MemTableCount  int
	ImmutableCount int
	L0Files        int
	TotalFiles     int
	SeqNum         uint64
}

// Stats returns current database statistics
func (db *DB) Stats() Stats {
	db.mu.RLock()
	memSize := db.mem.MemSize()
	immCount := len(db.imm)
	db.mu.RUnlock()

	db.tablesMu.RLock()
	l0Files := len(db.tables[0])
	totalFiles := 0
	for _, tables := range db.tables {
		totalFiles += len(tables)
	}
	db.tablesMu.RUnlock()

	return Stats{
		MemTableSize:   memSize,
		MemTableCount:  1,
		ImmutableCount: immCount,
		L0Files:        l0Files,
		TotalFiles:     totalFiles,
		SeqNum:         atomic.LoadUint64(&db.seqNum),
	}
}

// Iterator provides iteration over the database
type Iterator struct {
	db         *DB
	memIter    *skiplist.Iterator
	immIters   []*skiplist.Iterator
	tableIters []*sstable.Iterator
	current    *iterEntry
	valid      bool
	err        error
}

type iterEntry struct {
	key       []byte
	value     []byte
	tombstone bool
	seqNum    uint64
}

// NewIterator creates a new iterator
// Note: The iterator holds references to memtable iterators which hold RLocks.
// Always call Close() when done to release resources.
func (db *DB) NewIterator() *Iterator {
	db.mu.RLock()
	memIter := db.mem.NewIterator()
	var immIters []*skiplist.Iterator
	for _, m := range db.imm {
		immIters = append(immIters, m.NewIterator())
	}
	db.mu.RUnlock()

	db.tablesMu.RLock()
	var tableIters []*sstable.Iterator
	for level := 0; level < 7; level++ {
		for _, t := range db.tables[level] {
			tableIters = append(tableIters, t.NewIterator())
		}
	}
	db.tablesMu.RUnlock()

	return &Iterator{
		db:         db,
		memIter:    memIter,
		immIters:   immIters,
		tableIters: tableIters,
	}
}

// SeekToFirst moves to the first key
func (it *Iterator) SeekToFirst() {
	it.memIter.SeekToFirst()
	for _, iter := range it.immIters {
		iter.SeekToFirst()
	}
	for _, iter := range it.tableIters {
		iter.SeekToFirst()
	}
	it.findSmallest()
}

// Seek moves to the first key >= target
func (it *Iterator) Seek(key []byte) {
	it.memIter.Seek(key)
	for _, iter := range it.immIters {
		iter.Seek(key)
	}
	for _, iter := range it.tableIters {
		iter.Seek(key)
	}
	it.findSmallest()
}

func (it *Iterator) findSmallest() {
	it.current = nil
	it.valid = false

	// Find smallest key among all iterators
	var smallest *iterEntry
	var smallestSource int = -1

	// Check memtable
	if it.memIter.Valid() {
		e := it.memIter.Entry()
		smallest = &iterEntry{
			key:       e.Key,
			value:     e.Value,
			tombstone: e.Tombstone,
			seqNum:    e.SeqNum,
		}
		smallestSource = 0
	}

	// Check immutable memtables
	for i, iter := range it.immIters {
		if !iter.Valid() {
			continue
		}
		e := iter.Entry()
		if smallest == nil || compareKeys(e.Key, smallest.key) < 0 {
			smallest = &iterEntry{
				key:       e.Key,
				value:     e.Value,
				tombstone: e.Tombstone,
				seqNum:    e.SeqNum,
			}
			smallestSource = 1 + i
		}
	}

	// Check SSTable iterators
	for i, iter := range it.tableIters {
		if !iter.Valid() {
			continue
		}
		key := iter.Key()
		if smallest == nil || compareKeys(key, smallest.key) < 0 {
			smallest = &iterEntry{
				key:       key,
				value:     iter.Value(),
				tombstone: iter.Tombstone(),
				seqNum:    iter.SeqNum(),
			}
			smallestSource = 1 + len(it.immIters) + i
		}
	}

	if smallest != nil {
		it.current = smallest
		it.valid = !smallest.tombstone
		_ = smallestSource // Used for tracking which iterator to advance
	}
}

func compareKeys(a, b []byte) int {
	return bytes.Compare(a, b)
}

// Valid returns true if iterator points to valid entry
func (it *Iterator) Valid() bool {
	return it.valid && it.current != nil && !it.current.tombstone
}

// Next advances to next key
func (it *Iterator) Next() {
	if it.current == nil {
		return
	}

	currentKey := it.current.key

	// Advance all iterators pointing to current key
	if it.memIter.Valid() && compareKeys(it.memIter.Entry().Key, currentKey) == 0 {
		it.memIter.Next()
	}
	for _, iter := range it.immIters {
		if iter.Valid() && compareKeys(iter.Entry().Key, currentKey) == 0 {
			iter.Next()
		}
	}
	for _, iter := range it.tableIters {
		if iter.Valid() && compareKeys(iter.Key(), currentKey) == 0 {
			iter.Next()
		}
	}

	it.findSmallest()
}

// Key returns current key
func (it *Iterator) Key() []byte {
	if it.current != nil {
		return it.current.key
	}
	return nil
}

// Value returns current value
func (it *Iterator) Value() []byte {
	if it.current != nil {
		return it.current.value
	}
	return nil
}

// Error returns any error
func (it *Iterator) Error() error {
	return it.err
}

// Close releases the iterator
func (it *Iterator) Close() {
	if it.memIter != nil {
		it.memIter.Close()
	}
	for _, iter := range it.immIters {
		iter.Close()
	}
}
