package keystore

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestDBBasic(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 1024 * 1024 // 1MB

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	// Test Put and Get
	if err := db.Put([]byte("key1"), []byte("value1")); err != nil {
		t.Fatalf("failed to put: %v", err)
	}

	val, err := db.Get([]byte("key1"))
	if err != nil {
		t.Fatalf("failed to get: %v", err)
	}
	if !bytes.Equal(val, []byte("value1")) {
		t.Fatalf("expected value1, got %s", val)
	}

	// Test non-existent key
	_, err = db.Get([]byte("nonexistent"))
	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestDBUpdate(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	db.Put([]byte("key"), []byte("value1"))
	db.Put([]byte("key"), []byte("value2"))

	val, err := db.Get([]byte("key"))
	if err != nil {
		t.Fatalf("failed to get: %v", err)
	}
	if !bytes.Equal(val, []byte("value2")) {
		t.Fatalf("expected value2, got %s", val)
	}
}

func TestDBDelete(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	db.Put([]byte("key"), []byte("value"))

	// Verify key exists
	_, err = db.Get([]byte("key"))
	if err != nil {
		t.Fatalf("key should exist: %v", err)
	}

	// Delete
	if err := db.Delete([]byte("key")); err != nil {
		t.Fatalf("failed to delete: %v", err)
	}

	// Verify key is gone
	_, err = db.Get([]byte("key"))
	if err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestDBHas(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	db.Put([]byte("key"), []byte("value"))

	has, err := db.Has([]byte("key"))
	if err != nil {
		t.Fatalf("failed to check: %v", err)
	}
	if !has {
		t.Fatal("key should exist")
	}

	has, err = db.Has([]byte("nonexistent"))
	if err != nil {
		t.Fatalf("failed to check: %v", err)
	}
	if has {
		t.Fatal("key should not exist")
	}
}

func TestDBFlush(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 1024 // Small memtable to trigger flush

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	// Write enough data to trigger flush
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		value := []byte(fmt.Sprintf("value_%04d_with_some_extra_data_to_make_it_bigger", i))
		db.Put(key, value)
	}

	// Force flush
	db.Flush()
	time.Sleep(200 * time.Millisecond)

	// Verify data is still accessible
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		expected := []byte(fmt.Sprintf("value_%04d_with_some_extra_data_to_make_it_bigger", i))
		val, err := db.Get(key)
		if err != nil {
			t.Errorf("failed to get key_%04d: %v", i, err)
			continue
		}
		if !bytes.Equal(val, expected) {
			t.Errorf("key_%04d: expected %s, got %s", i, expected, val)
		}
	}

	// Check that SSTable files were created
	files, _ := filepath.Glob(filepath.Join(dir, "*.sst"))
	if len(files) == 0 {
		t.Error("no SSTable files created")
	}
}

func TestDBRecovery(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)
	opts.SyncWrites = true

	// Write some data
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}

	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		value := []byte(fmt.Sprintf("value_%04d", i))
		db.Put(key, value)
	}
	db.Close()

	// Reopen and verify
	db, err = Open(opts)
	if err != nil {
		t.Fatalf("failed to reopen db: %v", err)
	}
	defer db.Close()

	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		expected := []byte(fmt.Sprintf("value_%04d", i))
		val, err := db.Get(key)
		if err != nil {
			t.Errorf("failed to get key_%04d after recovery: %v", i, err)
			continue
		}
		if !bytes.Equal(val, expected) {
			t.Errorf("key_%04d: expected %s, got %s", i, expected, val)
		}
	}
}

func TestDBConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 64 * 1024 // 64KB

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	var wg sync.WaitGroup
	numGoroutines := 10
	numOps := 1000

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := []byte(fmt.Sprintf("key_%d_%d", id, j))
				value := []byte(fmt.Sprintf("value_%d_%d", id, j))
				if err := db.Put(key, value); err != nil {
					t.Errorf("failed to put: %v", err)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	// Verify all data
	for i := 0; i < numGoroutines; i++ {
		for j := 0; j < numOps; j++ {
			key := []byte(fmt.Sprintf("key_%d_%d", i, j))
			expected := []byte(fmt.Sprintf("value_%d_%d", i, j))
			val, err := db.Get(key)
			if err != nil {
				t.Errorf("failed to get key_%d_%d: %v", i, j, err)
				continue
			}
			if !bytes.Equal(val, expected) {
				t.Errorf("key_%d_%d: expected %s, got %s", i, j, expected, val)
			}
		}
	}
}

func TestDBConcurrentReadsWrites(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	// Pre-populate some data
	for i := 0; i < 1000; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		value := []byte(fmt.Sprintf("value_%04d", i))
		db.Put(key, value)
	}

	var wg sync.WaitGroup

	// Writers
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 500; j++ {
				key := []byte(fmt.Sprintf("new_key_%d_%d", id, j))
				value := []byte(fmt.Sprintf("new_value_%d_%d", id, j))
				db.Put(key, value)
			}
		}(i)
	}

	// Readers
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				key := []byte(fmt.Sprintf("key_%04d", rand.Intn(1000)))
				db.Get(key)
			}
		}()
	}

	wg.Wait()
}

func TestDBIterator(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	keys := []string{"apple", "banana", "cherry", "date", "elderberry"}
	for _, k := range keys {
		db.Put([]byte(k), []byte("val_"+k))
	}

	iter := db.NewIterator()
	defer iter.Close()

	iter.SeekToFirst()
	var collected []string
	for iter.Valid() {
		collected = append(collected, string(iter.Key()))
		iter.Next()
	}

	if len(collected) != len(keys) {
		t.Fatalf("expected %d keys, got %d", len(keys), len(collected))
	}

	// Keys should be sorted
	expected := []string{"apple", "banana", "cherry", "date", "elderberry"}
	for i, k := range expected {
		if collected[i] != k {
			t.Errorf("at index %d: expected %s, got %s", i, k, collected[i])
		}
	}
}

func TestDBIteratorSeek(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("c"), []byte("3"))
	db.Put([]byte("e"), []byte("5"))

	iter := db.NewIterator()
	defer iter.Close()

	iter.Seek([]byte("b"))
	if !iter.Valid() {
		t.Fatal("iterator should be valid")
	}
	if !bytes.Equal(iter.Key(), []byte("c")) {
		t.Errorf("expected key c, got %s", iter.Key())
	}
}

func TestDBStats(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	stats := db.Stats()
	if stats.MemTableCount != 1 {
		t.Errorf("expected 1 memtable, got %d", stats.MemTableCount)
	}

	// Write some data
	for i := 0; i < 100; i++ {
		db.Put([]byte(fmt.Sprintf("key_%d", i)), []byte(fmt.Sprintf("value_%d", i)))
	}

	stats = db.Stats()
	if stats.MemTableSize == 0 {
		t.Error("memtable size should be > 0")
	}
	if stats.SeqNum == 0 {
		t.Error("sequence number should be > 0")
	}
}

func TestDBEmptyKey(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	err = db.Put([]byte{}, []byte("value"))
	if err != ErrKeyEmpty {
		t.Errorf("expected ErrKeyEmpty, got %v", err)
	}

	err = db.Delete([]byte{})
	if err != ErrKeyEmpty {
		t.Errorf("expected ErrKeyEmpty, got %v", err)
	}

	_, err = db.Get([]byte{})
	if err != ErrKeyEmpty {
		t.Errorf("expected ErrKeyEmpty, got %v", err)
	}
}

func TestDBClosedError(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	db.Close()

	err = db.Put([]byte("key"), []byte("value"))
	if err != ErrDBClosed {
		t.Errorf("expected ErrDBClosed, got %v", err)
	}

	_, err = db.Get([]byte("key"))
	if err != ErrDBClosed {
		t.Errorf("expected ErrDBClosed, got %v", err)
	}

	err = db.Delete([]byte("key"))
	if err != ErrDBClosed {
		t.Errorf("expected ErrDBClosed, got %v", err)
	}
}

func TestDBDeleteAfterFlush(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 1024

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	// Write data
	for i := 0; i < 50; i++ {
		db.Put([]byte(fmt.Sprintf("key_%04d", i)), []byte(fmt.Sprintf("value_%04d", i)))
	}

	// Force flush
	db.Flush()
	time.Sleep(200 * time.Millisecond)

	// Delete some keys
	for i := 0; i < 25; i++ {
		db.Delete([]byte(fmt.Sprintf("key_%04d", i)))
	}

	// Verify deleted keys are gone
	for i := 0; i < 25; i++ {
		_, err := db.Get([]byte(fmt.Sprintf("key_%04d", i)))
		if err != ErrKeyNotFound {
			t.Errorf("key_%04d should be deleted, got %v", i, err)
		}
	}

	// Verify remaining keys exist
	for i := 25; i < 50; i++ {
		_, err := db.Get([]byte(fmt.Sprintf("key_%04d", i)))
		if err != nil {
			t.Errorf("key_%04d should exist: %v", i, err)
		}
	}
}

func TestDBLargeValues(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer db.Close()

	// Write large values
	largeValue := make([]byte, 100*1024) // 100KB
	for i := range largeValue {
		largeValue[i] = byte(i % 256)
	}

	for i := 0; i < 10; i++ {
		key := []byte(fmt.Sprintf("large_key_%d", i))
		db.Put(key, largeValue)
	}

	// Verify
	for i := 0; i < 10; i++ {
		key := []byte(fmt.Sprintf("large_key_%d", i))
		val, err := db.Get(key)
		if err != nil {
			t.Errorf("failed to get large_key_%d: %v", i, err)
			continue
		}
		if !bytes.Equal(val, largeValue) {
			t.Errorf("large_key_%d: value mismatch", i)
		}
	}
}

func TestDBMissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "subdir", "nested")
	opts := DefaultOptions(dir)

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("failed to open db with nested directory: %v", err)
	}
	defer db.Close()

	// Verify directory was created
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		t.Error("directory should have been created")
	}
}

func BenchmarkDBPut(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 64 * 1024 * 1024 // 64MB to avoid flushes during benchmark

	db, _ := Open(opts)
	defer db.Close()

	keys := make([][]byte, b.N)
	values := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", i))
		values[i] = []byte(fmt.Sprintf("value_%010d", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Put(keys[i], values[i])
	}
}

func BenchmarkDBGet(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)

	db, _ := Open(opts)
	defer db.Close()

	// Pre-populate
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("key_%010d", i))
		value := []byte(fmt.Sprintf("value_%010d", i))
		db.Put(key, value)
	}

	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", rand.Intn(100000)))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Get(keys[i])
	}
}

func BenchmarkDBPutSync(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)
	opts.SyncWrites = true

	db, _ := Open(opts)
	defer db.Close()

	key := []byte("benchmark_key")
	value := []byte("benchmark_value")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Put(key, value)
	}
}

func BenchmarkDBConcurrentPut(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)
	opts.MemTableSize = 64 * 1024 * 1024

	db, _ := Open(opts)
	defer db.Close()

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := []byte(fmt.Sprintf("key_%010d", i))
			value := []byte(fmt.Sprintf("value_%010d", i))
			db.Put(key, value)
			i++
		}
	})
}

func BenchmarkDBConcurrentGet(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)

	db, _ := Open(opts)
	defer db.Close()

	// Pre-populate
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("key_%010d", i))
		value := []byte(fmt.Sprintf("value_%010d", i))
		db.Put(key, value)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := []byte(fmt.Sprintf("key_%010d", rand.Intn(100000)))
			db.Get(key)
		}
	})
}

func BenchmarkDBMixedWorkload(b *testing.B) {
	dir := b.TempDir()
	opts := DefaultOptions(dir)

	db, _ := Open(opts)
	defer db.Close()

	// Pre-populate
	for i := 0; i < 10000; i++ {
		key := []byte(fmt.Sprintf("key_%010d", i))
		value := []byte(fmt.Sprintf("value_%010d", i))
		db.Put(key, value)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if i%10 < 8 {
				// 80% reads
				key := []byte(fmt.Sprintf("key_%010d", rand.Intn(10000)))
				db.Get(key)
			} else {
				// 20% writes
				key := []byte(fmt.Sprintf("key_%010d", i))
				value := []byte(fmt.Sprintf("value_%010d", i))
				db.Put(key, value)
			}
			i++
		}
	})
}
