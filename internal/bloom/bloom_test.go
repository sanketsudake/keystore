package bloom

import (
	"fmt"
	"testing"
)

func TestBloomFilterBasic(t *testing.T) {
	f := New(1000, 0.01)

	// Add some keys
	keys := []string{"apple", "banana", "cherry", "date", "elderberry"}
	for _, k := range keys {
		f.Add([]byte(k))
	}

	// Check that added keys are found
	for _, k := range keys {
		if !f.MayContain([]byte(k)) {
			t.Errorf("key %s should be found", k)
		}
	}

	// Check that non-added keys are mostly not found
	// (some false positives are expected)
	notAdded := []string{"fig", "grape", "honeydew", "kiwi", "lemon"}
	falsePositives := 0
	for _, k := range notAdded {
		if f.MayContain([]byte(k)) {
			falsePositives++
		}
	}
	// With 1% FP rate and 5 items, we shouldn't have many false positives
	if falsePositives > 2 {
		t.Errorf("too many false positives: %d", falsePositives)
	}
}

func TestBloomFilterFalsePositiveRate(t *testing.T) {
	n := 10000
	fpRate := 0.01
	f := New(n, fpRate)

	// Add n items
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("key_%d", i)))
	}

	// Check false positive rate with different keys
	tests := 100000
	falsePositives := 0
	for i := n; i < n+tests; i++ {
		if f.MayContain([]byte(fmt.Sprintf("key_%d", i))) {
			falsePositives++
		}
	}

	actualFPRate := float64(falsePositives) / float64(tests)
	// Allow some margin (2x the expected rate)
	if actualFPRate > fpRate*2 {
		t.Errorf("false positive rate too high: expected ~%.2f%%, got %.2f%%",
			fpRate*100, actualFPRate*100)
	}
}

func TestBloomFilterSerialization(t *testing.T) {
	f := New(1000, 0.01)

	keys := []string{"key1", "key2", "key3", "key4", "key5"}
	for _, k := range keys {
		f.Add([]byte(k))
	}

	// Serialize
	data := f.Bytes()

	// Deserialize
	f2 := NewFromBytes(data)
	if f2 == nil {
		t.Fatal("failed to deserialize bloom filter")
	}

	// Check that all keys are still found
	for _, k := range keys {
		if !f2.MayContain([]byte(k)) {
			t.Errorf("key %s should be found after deserialization", k)
		}
	}
}

func TestBloomFilterEmpty(t *testing.T) {
	f := New(100, 0.01)

	// Empty filter should not contain anything
	if f.MayContain([]byte("anything")) {
		t.Error("empty filter should not contain any key")
	}
}

func TestBloomFilterSize(t *testing.T) {
	f := New(1000, 0.01)
	size := f.Size()
	if size <= 0 {
		t.Errorf("filter size should be positive, got %d", size)
	}
}

func TestBloomFilterInvalidParams(t *testing.T) {
	// Should handle invalid parameters gracefully
	f := New(0, 0.01)
	if f == nil {
		t.Error("should create filter with 0 items")
	}

	f = New(100, 0)
	if f == nil {
		t.Error("should create filter with 0 fp rate")
	}

	f = New(100, 1.5)
	if f == nil {
		t.Error("should create filter with invalid fp rate")
	}
}

func BenchmarkBloomFilterAdd(b *testing.B) {
	f := New(b.N, 0.01)
	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", i))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.Add(keys[i])
	}
}

func BenchmarkBloomFilterMayContain(b *testing.B) {
	f := New(100000, 0.01)
	for i := 0; i < 100000; i++ {
		f.Add([]byte(fmt.Sprintf("key_%010d", i)))
	}

	keys := make([][]byte, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = []byte(fmt.Sprintf("key_%010d", i%200000))
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.MayContain(keys[i])
	}
}
