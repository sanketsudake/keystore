package compaction

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/sanketsudake/keystore/internal/manifest"
	"github.com/sanketsudake/keystore/internal/sstable"
)

// Config holds compaction configuration
type Config struct {
	L0CompactionTrigger int   // Number of L0 files to trigger compaction
	LevelSizeMultiplier int   // Size multiplier between levels
	BaseLevelSize       int64 // Target size for L1 in bytes
	MaxLevels           int
}

// DefaultConfig returns default compaction config
func DefaultConfig() Config {
	return Config{
		L0CompactionTrigger: 4,
		LevelSizeMultiplier: 10,
		BaseLevelSize:       64 * 1024 * 1024, // 64MB
		MaxLevels:           7,
	}
}

// Compactor handles SSTable compaction
type Compactor struct {
	dir      string
	manifest *manifest.Manifest
	config   Config
}

// New creates a new compactor
func New(dir string, m *manifest.Manifest, config Config) *Compactor {
	return &Compactor{
		dir:      dir,
		manifest: m,
		config:   config,
	}
}

// NeedsCompaction checks if compaction is needed
func (c *Compactor) NeedsCompaction() (bool, int) {
	// Check L0 file count
	l0Count := c.manifest.LevelFileCount(0)
	if l0Count >= c.config.L0CompactionTrigger {
		return true, 0
	}

	// Check other levels for size-based compaction
	for level := 1; level < c.config.MaxLevels-1; level++ {
		files := c.manifest.GetFiles(level)
		if len(files) == 0 {
			continue
		}

		var totalSize int64
		for _, f := range files {
			path := filepath.Join(c.dir, f)
			if info, err := os.Stat(path); err == nil {
				totalSize += info.Size()
			}
		}

		targetSize := c.targetLevelSize(level)
		if totalSize > targetSize {
			return true, level
		}
	}

	return false, -1
}

func (c *Compactor) targetLevelSize(level int) int64 {
	size := c.config.BaseLevelSize
	for i := 1; i < level; i++ {
		size *= int64(c.config.LevelSizeMultiplier)
	}
	return size
}

// CompactLevel compacts files from one level to the next
func (c *Compactor) CompactLevel(level int) error {
	if level >= c.config.MaxLevels-1 {
		return nil
	}

	sourceFiles := c.manifest.GetFiles(level)
	if len(sourceFiles) == 0 {
		return nil
	}

	targetLevel := level + 1

	// For L0, compact all files together
	// For other levels, pick files with overlapping key ranges
	var filesToCompact []string
	if level == 0 {
		filesToCompact = sourceFiles
	} else {
		// Pick first file for simplicity (could be smarter)
		filesToCompact = sourceFiles[:1]
	}

	// Find overlapping files in target level
	targetFiles := c.findOverlappingFiles(filesToCompact, targetLevel)

	// Merge all files
	allFiles := append(filesToCompact, targetFiles...)
	if err := c.mergeFiles(allFiles, targetLevel); err != nil {
		return err
	}

	return nil
}

func (c *Compactor) findOverlappingFiles(sourceFiles []string, targetLevel int) []string {
	// Get key range of source files
	var minKey, maxKey []byte

	for _, f := range sourceFiles {
		path := filepath.Join(c.dir, f)
		reader, err := sstable.OpenReader(path)
		if err != nil {
			continue
		}

		iter := reader.NewIterator()
		iter.SeekToFirst()
		if iter.Valid() {
			key := iter.Key()
			if minKey == nil || bytes.Compare(key, minKey) < 0 {
				minKey = append([]byte{}, key...)
			}
		}

		// Scan to find max key
		for iter.Valid() {
			key := iter.Key()
			if maxKey == nil || bytes.Compare(key, maxKey) > 0 {
				maxKey = append([]byte{}, key...)
			}
			iter.Next()
		}
		reader.Close()
	}

	if minKey == nil {
		return nil
	}

	// Find overlapping files in target level
	var overlapping []string
	targetFiles := c.manifest.GetFiles(targetLevel)

	for _, f := range targetFiles {
		path := filepath.Join(c.dir, f)
		reader, err := sstable.OpenReader(path)
		if err != nil {
			continue
		}

		// Get first and last key of this file
		iter := reader.NewIterator()
		iter.SeekToFirst()
		if !iter.Valid() {
			reader.Close()
			continue
		}

		fileMinKey := append([]byte{}, iter.Key()...)
		var fileMaxKey []byte
		for iter.Valid() {
			fileMaxKey = append(fileMaxKey[:0], iter.Key()...)
			iter.Next()
		}
		reader.Close()

		// Check overlap
		if bytes.Compare(fileMaxKey, minKey) >= 0 && bytes.Compare(fileMinKey, maxKey) <= 0 {
			overlapping = append(overlapping, f)
		}
	}

	return overlapping
}

// mergeEntry holds an entry with its source for merging
type mergeEntry struct {
	entry     sstable.Entry
	sourceIdx int
}

func (c *Compactor) mergeFiles(files []string, targetLevel int) error {
	if len(files) == 0 {
		return nil
	}

	// Open all readers
	readers := make([]*sstable.Reader, 0, len(files))
	iterators := make([]*sstable.Iterator, 0, len(files))

	for _, f := range files {
		path := filepath.Join(c.dir, f)
		reader, err := sstable.OpenReader(path)
		if err != nil {
			// Close already opened readers
			for _, r := range readers {
				r.Close()
			}
			return err
		}
		readers = append(readers, reader)
		iter := reader.NewIterator()
		iter.SeekToFirst()
		iterators = append(iterators, iter)
	}

	defer func() {
		for _, r := range readers {
			r.Close()
		}
	}()

	// Create output file
	tableNum := c.manifest.NextTableNumber()
	outputName := fmt.Sprintf("%06d.sst", tableNum)
	outputPath := filepath.Join(c.dir, outputName)

	// Estimate entry count
	var entryCount int
	for _, r := range readers {
		entryCount += int(r.Size() / 100) // rough estimate
	}
	if entryCount < 1000 {
		entryCount = 1000
	}

	writer, err := sstable.NewWriter(outputPath, entryCount)
	if err != nil {
		return err
	}

	// Merge using a simple k-way merge
	var lastKey []byte
	for {
		// Find minimum key among all iterators
		minIdx := -1
		var minEntry sstable.Entry

		for i, iter := range iterators {
			if !iter.Valid() {
				continue
			}
			entry := iter.Entry()
			if minIdx == -1 || bytes.Compare(entry.Key, minEntry.Key) < 0 {
				minIdx = i
				minEntry = entry
			} else if bytes.Equal(entry.Key, minEntry.Key) {
				// Same key - keep the one with higher sequence number
				if entry.SeqNum > minEntry.SeqNum {
					minIdx = i
					minEntry = entry
				}
			}
		}

		if minIdx == -1 {
			break
		}

		// Skip duplicate keys (keep only the latest)
		if lastKey == nil || !bytes.Equal(minEntry.Key, lastKey) {
			// Don't write tombstones at the last level
			if !(minEntry.Tombstone && targetLevel == c.config.MaxLevels-1) {
				if err := writer.Add(minEntry); err != nil {
					writer.Close()
					os.Remove(outputPath)
					return err
				}
			}
			lastKey = append(lastKey[:0], minEntry.Key...)
		}

		// Advance all iterators with the same key
		for i, iter := range iterators {
			if iter.Valid() && bytes.Equal(iter.Key(), lastKey) {
				iterators[i].Next()
			}
		}
	}

	if err := writer.Close(); err != nil {
		os.Remove(outputPath)
		return err
	}

	// Update manifest
	c.manifest.AddFile(targetLevel, outputName)

	// Remove old files from manifest and disk
	for _, f := range files {
		// Determine which level this file was in
		for level := 0; level <= targetLevel; level++ {
			c.manifest.RemoveFile(level, f)
		}
		os.Remove(filepath.Join(c.dir, f))
	}

	return c.manifest.Save()
}

// CompactAll runs compaction on all levels that need it
func (c *Compactor) CompactAll() error {
	for {
		needsCompaction, level := c.NeedsCompaction()
		if !needsCompaction {
			break
		}
		if err := c.CompactLevel(level); err != nil {
			return err
		}
	}
	return nil
}

// MergeIterator merges multiple sorted iterators
type MergeIterator struct {
	iters   []*sstable.Iterator
	current int
	heap    []int
}

// heapEntry for priority queue
type heapEntry struct {
	key    []byte
	idx    int
	seqNum uint64
}

type entryHeap []heapEntry

func (h entryHeap) Len() int { return len(h) }
func (h entryHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].key, h[j].key)
	if cmp != 0 {
		return cmp < 0
	}
	// For same key, prefer higher sequence number
	return h[i].seqNum > h[j].seqNum
}
func (h entryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// SortedMerge merges entries from multiple readers in sorted order
func SortedMerge(readers []*sstable.Reader) []sstable.Entry {
	var allEntries []sstable.Entry

	for _, r := range readers {
		iter := r.NewIterator()
		iter.SeekToFirst()
		for iter.Valid() {
			allEntries = append(allEntries, iter.Entry())
			iter.Next()
		}
	}

	// Sort by key, then by sequence number (descending)
	sort.Slice(allEntries, func(i, j int) bool {
		cmp := bytes.Compare(allEntries[i].Key, allEntries[j].Key)
		if cmp != 0 {
			return cmp < 0
		}
		return allEntries[i].SeqNum > allEntries[j].SeqNum
	})

	// Deduplicate - keep only first occurrence of each key
	if len(allEntries) == 0 {
		return allEntries
	}

	result := []sstable.Entry{allEntries[0]}
	for i := 1; i < len(allEntries); i++ {
		if !bytes.Equal(allEntries[i].Key, result[len(result)-1].Key) {
			result = append(result, allEntries[i])
		}
	}

	return result
}
