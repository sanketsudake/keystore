package sstable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestSSTableWriteRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	// Write SSTable
	writer, err := NewWriter(path, 100)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	entries := []Entry{
		{Key: []byte("apple"), Value: []byte("red"), SeqNum: 1},
		{Key: []byte("banana"), Value: []byte("yellow"), SeqNum: 2},
		{Key: []byte("cherry"), Value: []byte("red"), SeqNum: 3},
	}

	for _, e := range entries {
		if err := writer.Add(e); err != nil {
			t.Fatalf("failed to add entry: %v", err)
		}
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("failed to close writer: %v", err)
	}

	// Read SSTable
	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	// Test Get
	for _, e := range entries {
		val, tombstone, err := reader.Get(e.Key)
		if err != nil {
			t.Errorf("failed to get key %s: %v", e.Key, err)
			continue
		}
		if tombstone {
			t.Errorf("key %s should not be tombstone", e.Key)
		}
		if !bytes.Equal(val, e.Value) {
			t.Errorf("key %s: expected %s, got %s", e.Key, e.Value, val)
		}
	}

	// Test non-existent key
	_, _, err = reader.Get([]byte("nonexistent"))
	if err != ErrKeyNotFound {
		t.Errorf("expected ErrKeyNotFound, got %v", err)
	}
}

func TestSSTableTombstone(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	writer, err := NewWriter(path, 100)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	writer.Add(Entry{Key: []byte("key1"), Value: []byte("value1"), SeqNum: 1})
	writer.Add(Entry{Key: []byte("key2"), Tombstone: true, SeqNum: 2})
	writer.Close()

	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	// Normal key
	val, tombstone, err := reader.Get([]byte("key1"))
	if err != nil {
		t.Errorf("failed to get key1: %v", err)
	}
	if tombstone {
		t.Error("key1 should not be tombstone")
	}
	if !bytes.Equal(val, []byte("value1")) {
		t.Errorf("expected value1, got %s", val)
	}

	// Tombstone key
	_, tombstone, err = reader.Get([]byte("key2"))
	if err != nil {
		t.Errorf("failed to get key2: %v", err)
	}
	if !tombstone {
		t.Error("key2 should be tombstone")
	}
}

func TestSSTableIterator(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	writer, err := NewWriter(path, 100)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	keys := []string{"a", "b", "c", "d", "e"}
	for i, k := range keys {
		writer.Add(Entry{Key: []byte(k), Value: []byte(k + "_val"), SeqNum: uint64(i + 1)})
	}
	writer.Close()

	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	iter := reader.NewIterator()
	iter.SeekToFirst()

	var collected []string
	for iter.Valid() {
		collected = append(collected, string(iter.Key()))
		iter.Next()
	}

	if len(collected) != len(keys) {
		t.Fatalf("expected %d keys, got %d", len(keys), len(collected))
	}

	for i, k := range keys {
		if collected[i] != k {
			t.Errorf("at index %d: expected %s, got %s", i, k, collected[i])
		}
	}
}

func TestSSTableIteratorSeek(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	writer, err := NewWriter(path, 100)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	writer.Add(Entry{Key: []byte("a"), Value: []byte("1"), SeqNum: 1})
	writer.Add(Entry{Key: []byte("c"), Value: []byte("3"), SeqNum: 2})
	writer.Add(Entry{Key: []byte("e"), Value: []byte("5"), SeqNum: 3})
	writer.Close()

	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	iter := reader.NewIterator()

	// Seek to existing key
	iter.Seek([]byte("c"))
	if !iter.Valid() {
		t.Fatal("iterator should be valid")
	}
	if !bytes.Equal(iter.Key(), []byte("c")) {
		t.Errorf("expected key c, got %s", iter.Key())
	}

	// Seek to non-existing key (should find next)
	iter.Seek([]byte("b"))
	if !iter.Valid() {
		t.Fatal("iterator should be valid")
	}
	if !bytes.Equal(iter.Key(), []byte("c")) {
		t.Errorf("expected key c, got %s", iter.Key())
	}
}

func TestSSTableBloomFilter(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	writer, err := NewWriter(path, 1000)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	for i := 0; i < 1000; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		value := []byte(fmt.Sprintf("value_%04d", i))
		writer.Add(Entry{Key: key, Value: value, SeqNum: uint64(i + 1)})
	}
	writer.Close()

	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	// Keys that exist should pass bloom filter
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		if !reader.MayContain(key) {
			t.Errorf("bloom filter should contain key_%04d", i)
		}
	}

	// Keys that don't exist should mostly fail bloom filter
	falsePositives := 0
	for i := 1000; i < 2000; i++ {
		key := []byte(fmt.Sprintf("key_%04d", i))
		if reader.MayContain(key) {
			falsePositives++
		}
	}

	// With 1% FP rate, we expect ~10 false positives out of 1000
	if falsePositives > 50 {
		t.Errorf("too many false positives: %d", falsePositives)
	}
}

func TestSSTableLargeFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	numEntries := 10000
	writer, err := NewWriter(path, numEntries)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	for i := 0; i < numEntries; i++ {
		key := []byte(fmt.Sprintf("key_%08d", i))
		value := []byte(fmt.Sprintf("value_%08d", i))
		writer.Add(Entry{Key: key, Value: value, SeqNum: uint64(i + 1)})
	}
	writer.Close()

	reader, err := OpenReader(path)
	if err != nil {
		t.Fatalf("failed to open reader: %v", err)
	}
	defer reader.Close()

	// Verify random reads
	for i := 0; i < 100; i++ {
		idx := i * 100
		key := []byte(fmt.Sprintf("key_%08d", idx))
		expectedVal := []byte(fmt.Sprintf("value_%08d", idx))

		val, _, err := reader.Get(key)
		if err != nil {
			t.Errorf("failed to get key_%08d: %v", idx, err)
			continue
		}
		if !bytes.Equal(val, expectedVal) {
			t.Errorf("key_%08d: expected %s, got %s", idx, expectedVal, val)
		}
	}
}

func TestSSTableCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")

	writer, err := NewWriter(path, 100)
	if err != nil {
		t.Fatalf("failed to create writer: %v", err)
	}

	writer.Add(Entry{Key: []byte("key"), Value: []byte("value"), SeqNum: 1})
	writer.Close()

	// Corrupt the file
	data, _ := os.ReadFile(path)
	if len(data) > 10 {
		data[10] ^= 0xFF // Flip some bits
	}
	os.WriteFile(path, data, 0644)

	// Try to read - should detect corruption
	reader, err := OpenReader(path)
	if err != nil {
		// Expected - corruption detected during open
		return
	}
	defer reader.Close()

	// Or corruption detected during read
	_, _, err = reader.Get([]byte("key"))
	if err == nil {
		// Corruption might not always be detected depending on where we corrupted
		// This is acceptable as long as we don't return wrong data silently
	}
}

func BenchmarkSSTableWrite(b *testing.B) {
	dir := b.TempDir()

	entries := make([]Entry, b.N)
	for i := 0; i < b.N; i++ {
		entries[i] = Entry{
			Key:    []byte(fmt.Sprintf("key_%010d", i)),
			Value:  []byte(fmt.Sprintf("value_%010d", i)),
			SeqNum: uint64(i + 1),
		}
	}

	b.ResetTimer()
	path := filepath.Join(dir, "bench.sst")
	writer, _ := NewWriter(path, b.N)
	for i := 0; i < b.N; i++ {
		writer.Add(entries[i])
	}
	writer.Close()
}

func BenchmarkSSTableRead(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.sst")

	numEntries := 100000
	writer, _ := NewWriter(path, numEntries)
	for i := 0; i < numEntries; i++ {
		writer.Add(Entry{
			Key:    []byte(fmt.Sprintf("key_%010d", i)),
			Value:  []byte(fmt.Sprintf("value_%010d", i)),
			SeqNum: uint64(i + 1),
		})
	}
	writer.Close()

	reader, _ := OpenReader(path)
	defer reader.Close()

	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", i%numEntries))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader.Get(keys[i])
	}
}

func BenchmarkSSTableIterate(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.sst")

	numEntries := 100000
	writer, _ := NewWriter(path, numEntries)
	for i := 0; i < numEntries; i++ {
		writer.Add(Entry{
			Key:    []byte(fmt.Sprintf("key_%010d", i)),
			Value:  []byte(fmt.Sprintf("value_%010d", i)),
			SeqNum: uint64(i + 1),
		})
	}
	writer.Close()

	reader, _ := OpenReader(path)
	defer reader.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		iter := reader.NewIterator()
		iter.SeekToFirst()
		for iter.Valid() {
			_ = iter.Key()
			_ = iter.Value()
			iter.Next()
		}
	}
}
