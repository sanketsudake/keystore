package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestWALBasic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("failed to open WAL: %v", err)
	}

	records := []Record{
		{Type: RecordTypePut, Key: []byte("key1"), Value: []byte("value1")},
		{Type: RecordTypePut, Key: []byte("key2"), Value: []byte("value2")},
		{Type: RecordTypeDelete, Key: []byte("key1")},
	}

	for _, rec := range records {
		if err := w.Append(rec); err != nil {
			t.Fatalf("failed to append record: %v", err)
		}
	}

	if err := w.Close(); err != nil {
		t.Fatalf("failed to close WAL: %v", err)
	}

	// Read back
	reader, err := NewReader(path)
	if err != nil {
		t.Fatalf("failed to create reader: %v", err)
	}
	defer reader.Close()

	readRecords, err := reader.ReadAll()
	if err != nil {
		t.Fatalf("failed to read records: %v", err)
	}

	if len(readRecords) != len(records) {
		t.Fatalf("expected %d records, got %d", len(records), len(readRecords))
	}

	for i, rec := range records {
		if readRecords[i].Type != rec.Type {
			t.Errorf("record %d: expected type %d, got %d", i, rec.Type, readRecords[i].Type)
		}
		if !bytes.Equal(readRecords[i].Key, rec.Key) {
			t.Errorf("record %d: expected key %s, got %s", i, rec.Key, readRecords[i].Key)
		}
		if !bytes.Equal(readRecords[i].Value, rec.Value) {
			t.Errorf("record %d: expected value %s, got %s", i, rec.Value, readRecords[i].Value)
		}
	}
}

func TestWALSync(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("failed to open WAL: %v", err)
	}

	w.Append(Record{Type: RecordTypePut, Key: []byte("key"), Value: []byte("value")})
	if err := w.Sync(); err != nil {
		t.Fatalf("failed to sync: %v", err)
	}

	w.Close()

	// Verify data persisted
	reader, _ := NewReader(path)
	defer reader.Close()
	records, _ := reader.ReadAll()
	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}
}

func TestWALSize(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)

	initialSize := w.Size()
	if initialSize != 0 {
		t.Errorf("initial size should be 0, got %d", initialSize)
	}

	w.Append(Record{Type: RecordTypePut, Key: []byte("key"), Value: []byte("value")})
	w.Sync()

	if w.Size() <= initialSize {
		t.Error("size should increase after append")
	}

	w.Close()
}

func TestWALPath(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)
	defer w.Close()

	if w.Path() != path {
		t.Errorf("expected path %s, got %s", path, w.Path())
	}
}

func TestWALClosedError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)
	w.Close()

	err := w.Append(Record{Type: RecordTypePut, Key: []byte("key"), Value: []byte("value")})
	if err != ErrClosed {
		t.Errorf("expected ErrClosed, got %v", err)
	}

	err = w.Sync()
	if err != ErrClosed {
		t.Errorf("expected ErrClosed, got %v", err)
	}
}

func TestWALLargeRecords(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)

	// Write large records
	largeValue := make([]byte, 1024*1024) // 1MB
	for i := range largeValue {
		largeValue[i] = byte(i % 256)
	}

	w.Append(Record{Type: RecordTypePut, Key: []byte("large"), Value: largeValue})
	w.Close()

	// Read back
	reader, _ := NewReader(path)
	defer reader.Close()
	records, err := reader.ReadAll()
	if err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if len(records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(records))
	}

	if !bytes.Equal(records[0].Value, largeValue) {
		t.Error("large value mismatch")
	}
}

func TestWALCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)
	w.Append(Record{Type: RecordTypePut, Key: []byte("key"), Value: []byte("value")})
	w.Close()

	// Corrupt the file
	data, _ := os.ReadFile(path)
	if len(data) > 10 {
		data[10] ^= 0xFF
	}
	os.WriteFile(path, data, 0644)

	// Try to read
	reader, _ := NewReader(path)
	defer reader.Close()
	_, err := reader.ReadAll()
	if err != ErrCorrupted {
		t.Errorf("expected ErrCorrupted, got %v", err)
	}
}

func TestWALRemove(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)
	w.Close()

	if err := Remove(path); err != nil {
		t.Fatalf("failed to remove: %v", err)
	}

	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Error("file should be removed")
	}
}

func TestWALManyRecords(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, _ := Open(path)

	numRecords := 10000
	for i := 0; i < numRecords; i++ {
		w.Append(Record{
			Type:  RecordTypePut,
			Key:   []byte(fmt.Sprintf("key_%d", i)),
			Value: []byte(fmt.Sprintf("value_%d", i)),
		})
	}
	w.Close()

	reader, _ := NewReader(path)
	defer reader.Close()
	records, err := reader.ReadAll()
	if err != nil {
		t.Fatalf("failed to read: %v", err)
	}

	if len(records) != numRecords {
		t.Fatalf("expected %d records, got %d", numRecords, len(records))
	}
}

func BenchmarkWALAppend(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.wal")

	w, _ := Open(path)
	defer w.Close()

	rec := Record{
		Type:  RecordTypePut,
		Key:   []byte("benchmark_key"),
		Value: []byte("benchmark_value_with_some_data"),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Append(rec)
	}
}

func BenchmarkWALAppendSync(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.wal")

	w, _ := Open(path)
	defer w.Close()

	rec := Record{
		Type:  RecordTypePut,
		Key:   []byte("benchmark_key"),
		Value: []byte("benchmark_value_with_some_data"),
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Append(rec)
		w.Sync()
	}
}

func BenchmarkWALRead(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "bench.wal")

	w, _ := Open(path)
	for i := 0; i < 10000; i++ {
		w.Append(Record{
			Type:  RecordTypePut,
			Key:   []byte(fmt.Sprintf("key_%d", i)),
			Value: []byte(fmt.Sprintf("value_%d", i)),
		})
	}
	w.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		reader, _ := NewReader(path)
		reader.ReadAll()
		reader.Close()
	}
}
