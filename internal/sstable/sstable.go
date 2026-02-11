package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"

	"github.com/sanketsudake/keystore/internal/bloom"
)

const (
	MagicNumber     = 0x53535442 // "SSTB"
	Version         = 1
	BlockSize       = 4096
	FooterSize      = 48
	RestartInterval = 16
)

var (
	ErrInvalidSSTable = errors.New("invalid sstable format")
	ErrKeyNotFound    = errors.New("key not found")
	ErrCorrupted      = errors.New("data corrupted")
)

// Entry represents a key-value pair in SSTable
type Entry struct {
	Key       []byte
	Value     []byte
	Tombstone bool
	SeqNum    uint64
}

// BlockHandle points to a block in the file
type BlockHandle struct {
	Offset uint64
	Size   uint64
}

// Footer contains metadata about the SSTable
type Footer struct {
	IndexHandle  BlockHandle
	FilterHandle BlockHandle
	Magic        uint32
	Version      uint32
}

// IndexEntry maps a key to a data block
type IndexEntry struct {
	Key    []byte
	Handle BlockHandle
}

// Writer writes an SSTable file
type Writer struct {
	file          *os.File
	dataBlock     *blockWriter
	indexEntries  []IndexEntry
	filter        *bloom.Filter
	offset        uint64
	firstKey      []byte
	lastKey       []byte
	entryCount    int
	pendingHandle BlockHandle
	scratch       [binary.MaxVarintLen64]byte
}

// blockWriter accumulates key-value pairs for a block
type blockWriter struct {
	buf      bytes.Buffer
	restarts []uint32
	counter  int
	lastKey  []byte
}

func newBlockWriter() *blockWriter {
	bw := &blockWriter{
		restarts: []uint32{0},
	}
	return bw
}

func (bw *blockWriter) add(key, value []byte, tombstone bool, seqNum uint64) {
	// Compute shared prefix length
	shared := 0
	if bw.counter < RestartInterval {
		minLen := len(bw.lastKey)
		if len(key) < minLen {
			minLen = len(key)
		}
		for shared < minLen && bw.lastKey[shared] == key[shared] {
			shared++
		}
	} else {
		// Restart point
		bw.restarts = append(bw.restarts, uint32(bw.buf.Len()))
		bw.counter = 0
	}

	nonShared := len(key) - shared

	// Write: shared_len | non_shared_len | value_len | key_delta | value | tombstone | seqnum
	var scratch [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(scratch[:], uint64(shared))
	bw.buf.Write(scratch[:n])
	n = binary.PutUvarint(scratch[:], uint64(nonShared))
	bw.buf.Write(scratch[:n])
	n = binary.PutUvarint(scratch[:], uint64(len(value)))
	bw.buf.Write(scratch[:n])
	bw.buf.Write(key[shared:])
	bw.buf.Write(value)

	// Tombstone flag
	if tombstone {
		bw.buf.WriteByte(1)
	} else {
		bw.buf.WriteByte(0)
	}

	// Sequence number
	n = binary.PutUvarint(scratch[:], seqNum)
	bw.buf.Write(scratch[:n])

	bw.lastKey = append(bw.lastKey[:0], key...)
	bw.counter++
}

func (bw *blockWriter) finish() []byte {
	// Append restart points
	for _, r := range bw.restarts {
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], r)
		bw.buf.Write(buf[:])
	}
	// Append number of restarts
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], uint32(len(bw.restarts)))
	bw.buf.Write(buf[:])

	return bw.buf.Bytes()
}

func (bw *blockWriter) reset() {
	bw.buf.Reset()
	bw.restarts = bw.restarts[:1]
	bw.restarts[0] = 0
	bw.counter = 0
	bw.lastKey = bw.lastKey[:0]
}

func (bw *blockWriter) estimatedSize() int {
	return bw.buf.Len() + len(bw.restarts)*4 + 4
}

// NewWriter creates a new SSTable writer
func NewWriter(path string, expectedEntries int) (*Writer, error) {
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}

	return &Writer{
		file:      file,
		dataBlock: newBlockWriter(),
		filter:    bloom.New(expectedEntries, 0.01),
	}, nil
}

// Add adds a key-value pair to the SSTable
func (w *Writer) Add(entry Entry) error {
	if w.firstKey == nil {
		w.firstKey = append([]byte{}, entry.Key...)
	}
	w.lastKey = append(w.lastKey[:0], entry.Key...)

	w.filter.Add(entry.Key)
	w.dataBlock.add(entry.Key, entry.Value, entry.Tombstone, entry.SeqNum)
	w.entryCount++

	if w.dataBlock.estimatedSize() >= BlockSize {
		if err := w.flushDataBlock(); err != nil {
			return err
		}
	}

	return nil
}

func (w *Writer) flushDataBlock() error {
	if w.dataBlock.buf.Len() == 0 {
		return nil
	}

	blockData := w.dataBlock.finish()

	// Write block with CRC
	crc := crc32.ChecksumIEEE(blockData)
	var crcBuf [4]byte
	binary.LittleEndian.PutUint32(crcBuf[:], crc)

	handle := BlockHandle{
		Offset: w.offset,
		Size:   uint64(len(blockData)),
	}

	if _, err := w.file.Write(blockData); err != nil {
		return err
	}
	if _, err := w.file.Write(crcBuf[:]); err != nil {
		return err
	}

	w.offset += uint64(len(blockData)) + 4

	// Record index entry with last key of block
	w.indexEntries = append(w.indexEntries, IndexEntry{
		Key:    append([]byte{}, w.dataBlock.lastKey...),
		Handle: handle,
	})

	w.dataBlock.reset()
	return nil
}

// Close finishes writing and closes the file
func (w *Writer) Close() error {
	// Flush remaining data
	if err := w.flushDataBlock(); err != nil {
		return err
	}

	// Write filter block
	filterData := w.filter.Bytes()
	filterHandle := BlockHandle{
		Offset: w.offset,
		Size:   uint64(len(filterData)),
	}
	if _, err := w.file.Write(filterData); err != nil {
		return err
	}
	w.offset += uint64(len(filterData))

	// Write index block
	indexHandle := BlockHandle{
		Offset: w.offset,
		Size:   0,
	}
	indexBuf := w.writeIndexBlock()
	indexHandle.Size = uint64(len(indexBuf))
	if _, err := w.file.Write(indexBuf); err != nil {
		return err
	}
	w.offset += uint64(len(indexBuf))

	// Write footer
	footer := Footer{
		IndexHandle:  indexHandle,
		FilterHandle: filterHandle,
		Magic:        MagicNumber,
		Version:      Version,
	}
	footerBuf := w.encodeFooter(footer)
	if _, err := w.file.Write(footerBuf); err != nil {
		return err
	}

	return w.file.Close()
}

func (w *Writer) writeIndexBlock() []byte {
	var buf bytes.Buffer
	for _, entry := range w.indexEntries {
		// key_len | key | offset | size
		n := binary.PutUvarint(w.scratch[:], uint64(len(entry.Key)))
		buf.Write(w.scratch[:n])
		buf.Write(entry.Key)
		n = binary.PutUvarint(w.scratch[:], entry.Handle.Offset)
		buf.Write(w.scratch[:n])
		n = binary.PutUvarint(w.scratch[:], entry.Handle.Size)
		buf.Write(w.scratch[:n])
	}
	return buf.Bytes()
}

func (w *Writer) encodeFooter(f Footer) []byte {
	buf := make([]byte, FooterSize)
	binary.LittleEndian.PutUint64(buf[0:8], f.IndexHandle.Offset)
	binary.LittleEndian.PutUint64(buf[8:16], f.IndexHandle.Size)
	binary.LittleEndian.PutUint64(buf[16:24], f.FilterHandle.Offset)
	binary.LittleEndian.PutUint64(buf[24:32], f.FilterHandle.Size)
	binary.LittleEndian.PutUint32(buf[32:36], f.Magic)
	binary.LittleEndian.PutUint32(buf[36:40], f.Version)
	// Remaining bytes are padding/reserved
	return buf
}

// Reader reads an SSTable file
type Reader struct {
	file     *os.File
	size     int64
	footer   Footer
	index    []IndexEntry
	filter   *bloom.Filter
	firstKey []byte
	lastKey  []byte
	mu       sync.RWMutex
}

// OpenReader opens an SSTable for reading
func OpenReader(path string) (*Reader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	r := &Reader{
		file: file,
		size: info.Size(),
	}

	if err := r.readFooter(); err != nil {
		file.Close()
		return nil, err
	}

	if err := r.readFilter(); err != nil {
		file.Close()
		return nil, err
	}

	if err := r.readIndex(); err != nil {
		file.Close()
		return nil, err
	}

	return r, nil
}

func (r *Reader) readFooter() error {
	if r.size < FooterSize {
		return ErrInvalidSSTable
	}

	buf := make([]byte, FooterSize)
	if _, err := r.file.ReadAt(buf, r.size-FooterSize); err != nil {
		return err
	}

	r.footer = Footer{
		IndexHandle: BlockHandle{
			Offset: binary.LittleEndian.Uint64(buf[0:8]),
			Size:   binary.LittleEndian.Uint64(buf[8:16]),
		},
		FilterHandle: BlockHandle{
			Offset: binary.LittleEndian.Uint64(buf[16:24]),
			Size:   binary.LittleEndian.Uint64(buf[24:32]),
		},
		Magic:   binary.LittleEndian.Uint32(buf[32:36]),
		Version: binary.LittleEndian.Uint32(buf[36:40]),
	}

	if r.footer.Magic != MagicNumber {
		return ErrInvalidSSTable
	}

	return nil
}

func (r *Reader) readFilter() error {
	buf := make([]byte, r.footer.FilterHandle.Size)
	if _, err := r.file.ReadAt(buf, int64(r.footer.FilterHandle.Offset)); err != nil {
		return err
	}
	r.filter = bloom.NewFromBytes(buf)
	if r.filter == nil {
		return ErrCorrupted
	}
	return nil
}

func (r *Reader) readIndex() error {
	buf := make([]byte, r.footer.IndexHandle.Size)
	if _, err := r.file.ReadAt(buf, int64(r.footer.IndexHandle.Offset)); err != nil {
		return err
	}

	reader := bytes.NewReader(buf)
	for reader.Len() > 0 {
		keyLen, err := binary.ReadUvarint(reader)
		if err != nil {
			break
		}
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(reader, key); err != nil {
			return err
		}
		offset, err := binary.ReadUvarint(reader)
		if err != nil {
			return err
		}
		size, err := binary.ReadUvarint(reader)
		if err != nil {
			return err
		}
		r.index = append(r.index, IndexEntry{
			Key:    key,
			Handle: BlockHandle{Offset: offset, Size: size},
		})
	}

	if len(r.index) > 0 {
		r.lastKey = r.index[len(r.index)-1].Key
	}

	return nil
}

// Get retrieves a value by key
func (r *Reader) Get(key []byte) ([]byte, bool, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	// Check bloom filter first
	if !r.filter.MayContain(key) {
		return nil, false, ErrKeyNotFound
	}

	// Binary search in index
	blockIdx := r.findBlock(key)
	if blockIdx < 0 {
		return nil, false, ErrKeyNotFound
	}

	// Read and search block
	return r.searchBlock(r.index[blockIdx].Handle, key)
}

func (r *Reader) findBlock(key []byte) int {
	// Find the first block whose last key >= search key
	lo, hi := 0, len(r.index)-1
	result := -1
	for lo <= hi {
		mid := (lo + hi) / 2
		cmp := bytes.Compare(r.index[mid].Key, key)
		if cmp >= 0 {
			result = mid
			hi = mid - 1
		} else {
			lo = mid + 1
		}
	}
	return result
}

func (r *Reader) searchBlock(handle BlockHandle, key []byte) ([]byte, bool, error) {
	// Read block data + CRC
	buf := make([]byte, handle.Size+4)
	if _, err := r.file.ReadAt(buf, int64(handle.Offset)); err != nil {
		return nil, false, err
	}

	blockData := buf[:handle.Size]
	storedCRC := binary.LittleEndian.Uint32(buf[handle.Size:])
	if crc32.ChecksumIEEE(blockData) != storedCRC {
		return nil, false, ErrCorrupted
	}

	// Parse block
	return r.parseBlockAndFind(blockData, key)
}

func (r *Reader) parseBlockAndFind(data []byte, searchKey []byte) ([]byte, bool, error) {
	if len(data) < 4 {
		return nil, false, ErrCorrupted
	}

	// Read number of restarts
	numRestarts := binary.LittleEndian.Uint32(data[len(data)-4:])
	restartsOffset := len(data) - 4 - int(numRestarts)*4

	if restartsOffset < 0 {
		return nil, false, ErrCorrupted
	}

	// Linear scan through entries (could optimize with restart points)
	reader := bytes.NewReader(data[:restartsOffset])
	var currentKey []byte

	for reader.Len() > 0 {
		shared, err := binary.ReadUvarint(reader)
		if err != nil {
			break
		}
		nonShared, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, false, err
		}
		valueLen, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, false, err
		}

		keyDelta := make([]byte, nonShared)
		if _, err := io.ReadFull(reader, keyDelta); err != nil {
			return nil, false, err
		}

		value := make([]byte, valueLen)
		if _, err := io.ReadFull(reader, value); err != nil {
			return nil, false, err
		}

		tombstoneByte, err := reader.ReadByte()
		if err != nil {
			return nil, false, err
		}
		tombstone := tombstoneByte == 1

		_, err = binary.ReadUvarint(reader) // seqNum
		if err != nil {
			return nil, false, err
		}

		// Reconstruct key
		currentKey = append(currentKey[:shared], keyDelta...)

		cmp := bytes.Compare(currentKey, searchKey)
		if cmp == 0 {
			if tombstone {
				return nil, true, nil // Found but deleted
			}
			return value, false, nil
		}
		if cmp > 0 {
			break // Past the key
		}
	}

	return nil, false, ErrKeyNotFound
}

// MayContain checks bloom filter
func (r *Reader) MayContain(key []byte) bool {
	return r.filter.MayContain(key)
}

// Close closes the reader
func (r *Reader) Close() error {
	return r.file.Close()
}

// Iterator iterates over SSTable entries
type Iterator struct {
	reader      *Reader
	blockIdx    int
	blockData   []byte
	blockReader *bytes.Reader
	currentKey  []byte
	currentVal  []byte
	tombstone   bool
	seqNum      uint64
	valid       bool
	err         error
}

// NewIterator creates an iterator over the SSTable
func (r *Reader) NewIterator() *Iterator {
	return &Iterator{
		reader:   r,
		blockIdx: -1,
	}
}

// SeekToFirst moves to the first entry
func (it *Iterator) SeekToFirst() {
	it.blockIdx = 0
	if len(it.reader.index) == 0 {
		it.valid = false
		return
	}
	it.loadBlock(0)
	it.parseNext()
}

// Seek moves to the first entry >= key
func (it *Iterator) Seek(key []byte) {
	blockIdx := it.reader.findBlock(key)
	if blockIdx < 0 {
		it.valid = false
		return
	}

	it.blockIdx = blockIdx
	it.loadBlock(blockIdx)

	// Scan to find key
	for it.parseNext() {
		if bytes.Compare(it.currentKey, key) >= 0 {
			return
		}
	}

	// Try next blocks
	for it.blockIdx < len(it.reader.index)-1 {
		it.blockIdx++
		it.loadBlock(it.blockIdx)
		for it.parseNext() {
			if bytes.Compare(it.currentKey, key) >= 0 {
				return
			}
		}
	}
	it.valid = false
}

func (it *Iterator) loadBlock(idx int) {
	if idx >= len(it.reader.index) {
		it.valid = false
		return
	}

	handle := it.reader.index[idx].Handle
	buf := make([]byte, handle.Size+4)
	if _, err := it.reader.file.ReadAt(buf, int64(handle.Offset)); err != nil {
		it.err = err
		it.valid = false
		return
	}

	blockData := buf[:handle.Size]
	storedCRC := binary.LittleEndian.Uint32(buf[handle.Size:])
	if crc32.ChecksumIEEE(blockData) != storedCRC {
		it.err = ErrCorrupted
		it.valid = false
		return
	}

	numRestarts := binary.LittleEndian.Uint32(blockData[len(blockData)-4:])
	restartsOffset := len(blockData) - 4 - int(numRestarts)*4
	it.blockData = blockData[:restartsOffset]
	it.blockReader = bytes.NewReader(it.blockData)
	it.currentKey = it.currentKey[:0]
}

func (it *Iterator) parseNext() bool {
	if it.blockReader == nil || it.blockReader.Len() == 0 {
		return false
	}

	shared, err := binary.ReadUvarint(it.blockReader)
	if err != nil {
		return false
	}
	nonShared, err := binary.ReadUvarint(it.blockReader)
	if err != nil {
		return false
	}
	valueLen, err := binary.ReadUvarint(it.blockReader)
	if err != nil {
		return false
	}

	keyDelta := make([]byte, nonShared)
	if _, err := io.ReadFull(it.blockReader, keyDelta); err != nil {
		return false
	}

	value := make([]byte, valueLen)
	if _, err := io.ReadFull(it.blockReader, value); err != nil {
		return false
	}

	tombstoneByte, err := it.blockReader.ReadByte()
	if err != nil {
		return false
	}

	seqNum, err := binary.ReadUvarint(it.blockReader)
	if err != nil {
		return false
	}

	it.currentKey = append(it.currentKey[:shared], keyDelta...)
	it.currentVal = value
	it.tombstone = tombstoneByte == 1
	it.seqNum = seqNum
	it.valid = true
	return true
}

// Valid returns true if iterator is valid
func (it *Iterator) Valid() bool {
	return it.valid
}

// Next advances to next entry
func (it *Iterator) Next() {
	if !it.valid {
		return
	}

	if !it.parseNext() {
		// Move to next block
		it.blockIdx++
		if it.blockIdx >= len(it.reader.index) {
			it.valid = false
			return
		}
		it.loadBlock(it.blockIdx)
		it.parseNext()
	}
}

// Key returns current key
func (it *Iterator) Key() []byte {
	return it.currentKey
}

// Value returns current value
func (it *Iterator) Value() []byte {
	return it.currentVal
}

// Tombstone returns true if current entry is a deletion
func (it *Iterator) Tombstone() bool {
	return it.tombstone
}

// SeqNum returns sequence number
func (it *Iterator) SeqNum() uint64 {
	return it.seqNum
}

// Entry returns current entry
func (it *Iterator) Entry() Entry {
	return Entry{
		Key:       it.currentKey,
		Value:     it.currentVal,
		Tombstone: it.tombstone,
		SeqNum:    it.seqNum,
	}
}

// Error returns any error
func (it *Iterator) Error() error {
	return it.err
}

// Path returns the file path
func (r *Reader) Path() string {
	return r.file.Name()
}

// Size returns file size
func (r *Reader) Size() int64 {
	return r.size
}

// String returns a string representation
func (r *Reader) String() string {
	return fmt.Sprintf("SSTable{path=%s, size=%d, blocks=%d}", r.file.Name(), r.size, len(r.index))
}
