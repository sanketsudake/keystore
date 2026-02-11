package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	RecordTypePut    = 1
	RecordTypeDelete = 2
	HeaderSize       = 13 // type(1) + keyLen(4) + valueLen(4) + crc(4)
)

var (
	ErrCorrupted = errors.New("wal: corrupted record")
	ErrClosed    = errors.New("wal: log closed")
)

// Record represents a WAL record
type Record struct {
	Type  byte
	Key   []byte
	Value []byte
}

// WAL is a write-ahead log for durability
type WAL struct {
	file   *os.File
	writer *bufio.Writer
	path   string
	mu     sync.Mutex
	closed bool
	size   int64
}

// Open opens or creates a WAL file
func Open(path string) (*WAL, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	return &WAL{
		file:   file,
		writer: bufio.NewWriterSize(file, 64*1024),
		path:   path,
		size:   info.Size(),
	}, nil
}

// Append writes a record to the WAL
func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	data := w.encodeRecord(rec)
	n, err := w.writer.Write(data)
	if err != nil {
		return err
	}
	w.size += int64(n)
	return nil
}

// Sync flushes and syncs the WAL to disk
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	if err := w.writer.Flush(); err != nil {
		return err
	}
	return w.file.Sync()
}

// Close closes the WAL
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}

	w.closed = true
	if err := w.writer.Flush(); err != nil {
		w.file.Close()
		return err
	}
	return w.file.Close()
}

// Size returns the current size of the WAL
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Path returns the WAL file path
func (w *WAL) Path() string {
	return w.path
}

func (w *WAL) encodeRecord(rec Record) []byte {
	keyLen := len(rec.Key)
	valueLen := len(rec.Value)
	totalLen := HeaderSize + keyLen + valueLen

	buf := make([]byte, totalLen)
	buf[0] = rec.Type
	binary.LittleEndian.PutUint32(buf[1:5], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[5:9], uint32(valueLen))
	copy(buf[HeaderSize:], rec.Key)
	copy(buf[HeaderSize+keyLen:], rec.Value)

	// CRC of type + lengths + key + value
	crc := crc32.ChecksumIEEE(buf[:HeaderSize-4])
	crc = crc32.Update(crc, crc32.IEEETable, rec.Key)
	crc = crc32.Update(crc, crc32.IEEETable, rec.Value)
	binary.LittleEndian.PutUint32(buf[9:13], crc)

	return buf
}

// Reader reads WAL records
type Reader struct {
	file   *os.File
	reader *bufio.Reader
}

// NewReader creates a WAL reader
func NewReader(path string) (*Reader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	return &Reader{
		file:   file,
		reader: bufio.NewReader(file),
	}, nil
}

// ReadAll reads all records from the WAL
func (r *Reader) ReadAll() ([]Record, error) {
	var records []Record

	for {
		rec, err := r.readRecord()
		if err == io.EOF {
			break
		}
		if err != nil {
			return records, err
		}
		records = append(records, rec)
	}

	return records, nil
}

func (r *Reader) readRecord() (Record, error) {
	header := make([]byte, HeaderSize)
	if _, err := io.ReadFull(r.reader, header); err != nil {
		return Record{}, err
	}

	recType := header[0]
	keyLen := binary.LittleEndian.Uint32(header[1:5])
	valueLen := binary.LittleEndian.Uint32(header[5:9])
	storedCRC := binary.LittleEndian.Uint32(header[9:13])

	key := make([]byte, keyLen)
	if _, err := io.ReadFull(r.reader, key); err != nil {
		return Record{}, err
	}

	value := make([]byte, valueLen)
	if _, err := io.ReadFull(r.reader, value); err != nil {
		return Record{}, err
	}

	// Verify CRC
	crc := crc32.ChecksumIEEE(header[:HeaderSize-4])
	crc = crc32.Update(crc, crc32.IEEETable, key)
	crc = crc32.Update(crc, crc32.IEEETable, value)
	if crc != storedCRC {
		return Record{}, ErrCorrupted
	}

	return Record{
		Type:  recType,
		Key:   key,
		Value: value,
	}, nil
}

// Close closes the reader
func (r *Reader) Close() error {
	return r.file.Close()
}

// Remove deletes the WAL file
func Remove(path string) error {
	return os.Remove(path)
}
