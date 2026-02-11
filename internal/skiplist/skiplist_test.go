package skiplist

import (
	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func TestSkipListBasic(t *testing.T) {
	sl := New()

	// Test Put and Get
	sl.Put([]byte("key1"), []byte("value1"))
	sl.Put([]byte("key2"), []byte("value2"))
	sl.Put([]byte("key3"), []byte("value3"))

	val, tombstone, found := sl.Get([]byte("key1"))
	if !found {
		t.Fatal("key1 not found")
	}
	if tombstone {
		t.Fatal("key1 should not be tombstone")
	}
	if !bytes.Equal(val, []byte("value1")) {
		t.Fatalf("expected value1, got %s", val)
	}

	// Test non-existent key
	_, _, found = sl.Get([]byte("nonexistent"))
	if found {
		t.Fatal("nonexistent key should not be found")
	}

	// Test Size
	if sl.Size() != 3 {
		t.Fatalf("expected size 3, got %d", sl.Size())
	}
}

func TestSkipListUpdate(t *testing.T) {
	sl := New()

	sl.Put([]byte("key"), []byte("value1"))
	sl.Put([]byte("key"), []byte("value2"))

	val, _, found := sl.Get([]byte("key"))
	if !found {
		t.Fatal("key not found")
	}
	if !bytes.Equal(val, []byte("value2")) {
		t.Fatalf("expected value2, got %s", val)
	}

	// Size should still be 1 (update, not insert)
	if sl.Size() != 1 {
		t.Fatalf("expected size 1, got %d", sl.Size())
	}
}

func TestSkipListDelete(t *testing.T) {
	sl := New()

	sl.Put([]byte("key"), []byte("value"))
	sl.Delete([]byte("key"))

	val, tombstone, found := sl.Get([]byte("key"))
	if !found {
		t.Fatal("key should be found (as tombstone)")
	}
	if !tombstone {
		t.Fatal("key should be tombstone")
	}
	if val != nil {
		t.Fatalf("tombstone value should be nil, got %s", val)
	}
}

func TestSkipListIterator(t *testing.T) {
	sl := New()

	keys := []string{"apple", "banana", "cherry", "date", "elderberry"}
	for _, k := range keys {
		sl.Put([]byte(k), []byte("val_"+k))
	}

	// Test SeekToFirst and iteration
	iter := sl.NewIterator()
	defer iter.Close()

	iter.SeekToFirst()
	var collected []string
	for iter.Valid() {
		collected = append(collected, string(iter.Entry().Key))
		iter.Next()
	}

	// Should be sorted
	expected := []string{"apple", "banana", "cherry", "date", "elderberry"}
	if len(collected) != len(expected) {
		t.Fatalf("expected %d entries, got %d", len(expected), len(collected))
	}
	for i, k := range expected {
		if collected[i] != k {
			t.Fatalf("at index %d: expected %s, got %s", i, k, collected[i])
		}
	}
}

func TestSkipListSeek(t *testing.T) {
	sl := New()

	sl.Put([]byte("a"), []byte("1"))
	sl.Put([]byte("c"), []byte("3"))
	sl.Put([]byte("e"), []byte("5"))

	iter := sl.NewIterator()
	defer iter.Close()

	// Seek to existing key
	iter.Seek([]byte("c"))
	if !iter.Valid() {
		t.Fatal("iterator should be valid")
	}
	if !bytes.Equal(iter.Entry().Key, []byte("c")) {
		t.Fatalf("expected key c, got %s", iter.Entry().Key)
	}

	// Seek to non-existing key (should find next)
	iter.Seek([]byte("b"))
	if !iter.Valid() {
		t.Fatal("iterator should be valid")
	}
	if !bytes.Equal(iter.Entry().Key, []byte("c")) {
		t.Fatalf("expected key c, got %s", iter.Entry().Key)
	}

	// Seek past all keys
	iter.Seek([]byte("z"))
	if iter.Valid() {
		t.Fatal("iterator should be invalid")
	}
}

func TestSkipListConcurrent(t *testing.T) {
	sl := New()
	var wg sync.WaitGroup
	numGoroutines := 10
	numOps := 1000

	// Concurrent writes
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := fmt.Sprintf("key_%d_%d", id, j)
				value := fmt.Sprintf("value_%d_%d", id, j)
				sl.Put([]byte(key), []byte(value))
			}
		}(i)
	}
	wg.Wait()

	// Concurrent reads
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numOps; j++ {
				key := fmt.Sprintf("key_%d_%d", id, j)
				val, _, found := sl.Get([]byte(key))
				if !found {
					t.Errorf("key %s not found", key)
					return
				}
				expected := fmt.Sprintf("value_%d_%d", id, j)
				if !bytes.Equal(val, []byte(expected)) {
					t.Errorf("expected %s, got %s", expected, val)
					return
				}
			}
		}(i)
	}
	wg.Wait()

	expectedSize := int64(numGoroutines * numOps)
	if sl.Size() != expectedSize {
		t.Fatalf("expected size %d, got %d", expectedSize, sl.Size())
	}
}

func TestSkipListEntries(t *testing.T) {
	sl := New()

	sl.Put([]byte("c"), []byte("3"))
	sl.Put([]byte("a"), []byte("1"))
	sl.Put([]byte("b"), []byte("2"))

	entries := sl.Entries()
	if len(entries) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(entries))
	}

	// Should be sorted
	expected := []string{"a", "b", "c"}
	for i, e := range entries {
		if string(e.Key) != expected[i] {
			t.Fatalf("at index %d: expected %s, got %s", i, expected[i], e.Key)
		}
	}
}

func TestSkipListSequenceNumbers(t *testing.T) {
	sl := New()

	seq1 := sl.Put([]byte("key1"), []byte("value1"))
	seq2 := sl.Put([]byte("key2"), []byte("value2"))
	seq3 := sl.Delete([]byte("key1"))

	if seq1 >= seq2 || seq2 >= seq3 {
		t.Fatalf("sequence numbers should be increasing: %d, %d, %d", seq1, seq2, seq3)
	}
}

func BenchmarkSkipListPut(b *testing.B) {
	sl := New()
	keys := make([][]byte, b.N)
	values := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", i))
		values[i] = []byte(fmt.Sprintf("value_%010d", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Put(keys[i], values[i])
	}
}

func BenchmarkSkipListGet(b *testing.B) {
	sl := New()
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("key_%010d", i))
		value := []byte(fmt.Sprintf("value_%010d", i))
		sl.Put(key, value)
	}

	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", rand.Intn(100000)))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Get(keys[i])
	}
}

func BenchmarkSkipListConcurrentPut(b *testing.B) {
	sl := New()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := []byte(fmt.Sprintf("key_%010d", i))
			value := []byte(fmt.Sprintf("value_%010d", i))
			sl.Put(key, value)
			i++
		}
	})
}

func BenchmarkSkipListConcurrentGet(b *testing.B) {
	sl := New()
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("key_%010d", i))
		value := []byte(fmt.Sprintf("value_%010d", i))
		sl.Put(key, value)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := []byte(fmt.Sprintf("key_%010d", rand.Intn(100000)))
			sl.Get(key)
		}
	})
}
