package bloom

import (
	"encoding/binary"
	"hash/fnv"
	"math"
)

// Filter is a bloom filter for efficient key lookups
type Filter struct {
	bits    []byte
	numBits uint64
	numHash int
}

// New creates a new bloom filter with expected number of items and false positive rate
func New(expectedItems int, fpRate float64) *Filter {
	if expectedItems <= 0 {
		expectedItems = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}

	// Calculate optimal number of bits and hash functions
	numBits := uint64(-float64(expectedItems) * math.Log(fpRate) / (math.Ln2 * math.Ln2))
	numHash := int(float64(numBits) / float64(expectedItems) * math.Ln2)

	if numHash < 1 {
		numHash = 1
	}
	if numHash > 30 {
		numHash = 30
	}

	// Round up to nearest byte
	numBytes := (numBits + 7) / 8
	numBits = numBytes * 8

	return &Filter{
		bits:    make([]byte, numBytes),
		numBits: numBits,
		numHash: numHash,
	}
}

// NewFromBytes creates a bloom filter from serialized data
func NewFromBytes(data []byte) *Filter {
	if len(data) < 12 {
		return nil
	}

	numBits := binary.LittleEndian.Uint64(data[0:8])
	numHash := int(binary.LittleEndian.Uint32(data[8:12]))
	bits := make([]byte, len(data)-12)
	copy(bits, data[12:])

	// Validate that numBits doesn't exceed actual bits array capacity
	maxBits := uint64(len(bits)) * 8
	if numBits > maxBits {
		numBits = maxBits
	}

	// Validate numHash is reasonable
	if numHash < 1 {
		numHash = 1
	}
	if numHash > 30 {
		numHash = 30
	}

	return &Filter{
		bits:    bits,
		numBits: numBits,
		numHash: numHash,
	}
}

// Add adds a key to the bloom filter
func (f *Filter) Add(key []byte) {
	h1, h2 := f.hash(key)
	for i := 0; i < f.numHash; i++ {
		idx := (h1 + uint64(i)*h2) % f.numBits
		f.bits[idx/8] |= 1 << (idx % 8)
	}
}

// MayContain returns true if the key might be in the set
func (f *Filter) MayContain(key []byte) bool {
	h1, h2 := f.hash(key)
	for i := 0; i < f.numHash; i++ {
		idx := (h1 + uint64(i)*h2) % f.numBits
		if f.bits[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

// Bytes serializes the bloom filter
func (f *Filter) Bytes() []byte {
	data := make([]byte, 12+len(f.bits))
	binary.LittleEndian.PutUint64(data[0:8], f.numBits)
	binary.LittleEndian.PutUint32(data[8:12], uint32(f.numHash))
	copy(data[12:], f.bits)
	return data
}

// hash computes two hash values for double hashing using murmur-style mixing
func (f *Filter) hash(key []byte) (uint64, uint64) {
	// Use FNV-1a for first hash
	h1 := fnv.New64a()
	h1.Write(key)
	hash1 := h1.Sum64()

	// Use FNV-1 (non-a variant) with salt for second hash
	h2 := fnv.New64()
	h2.Write([]byte{0x9e, 0x37, 0x79, 0xb9}) // salt
	h2.Write(key)
	hash2 := h2.Sum64()

	// Ensure h2 is odd for better distribution
	if hash2%2 == 0 {
		hash2++
	}

	return hash1, hash2
}

// Size returns the size of the bloom filter in bytes
func (f *Filter) Size() int {
	return len(f.bits)
}
