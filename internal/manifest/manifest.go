package manifest

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

// Level represents an SSTable level in the LSM tree
type Level struct {
	Number int      `json:"number"`
	Files  []string `json:"files"`
}

// Manifest tracks SSTable files and their levels
type Manifest struct {
	Levels      []Level `json:"levels"`
	NextFileNum uint64  `json:"next_file_num"`
	NextTableID uint64  `json:"next_table_id"`
	LastSeqNum  uint64  `json:"last_seq_num"`
	path        string
	mu          sync.RWMutex
}

// Open opens or creates a manifest file
func Open(dir string) (*Manifest, error) {
	path := filepath.Join(dir, "MANIFEST")

	m := &Manifest{
		Levels: make([]Level, 7), // L0-L6
		path:   path,
	}

	for i := range m.Levels {
		m.Levels[i] = Level{Number: i, Files: []string{}}
	}

	// Try to load existing manifest
	if _, err := os.Stat(path); err == nil {
		if err := m.load(); err != nil {
			return nil, err
		}
	}

	return m, nil
}

func (m *Manifest) load() error {
	file, err := os.Open(m.path)
	if err != nil {
		return err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)
	return decoder.Decode(m)
}

// Save persists the manifest to disk
func (m *Manifest) Save() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	tmpPath := m.path + ".tmp"
	file, err := os.Create(tmpPath)
	if err != nil {
		return err
	}

	writer := bufio.NewWriter(file)
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(m); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return err
	}

	if err := writer.Flush(); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return err
	}

	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return err
	}

	if err := file.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}

	return os.Rename(tmpPath, m.path)
}

// AddFile adds an SSTable file to a level
func (m *Manifest) AddFile(level int, filename string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if level >= len(m.Levels) {
		return
	}
	m.Levels[level].Files = append(m.Levels[level].Files, filename)
}

// RemoveFile removes an SSTable file from a level
func (m *Manifest) RemoveFile(level int, filename string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if level >= len(m.Levels) {
		return
	}

	files := m.Levels[level].Files
	for i, f := range files {
		if f == filename {
			m.Levels[level].Files = append(files[:i], files[i+1:]...)
			return
		}
	}
}

// GetFiles returns files at a level
func (m *Manifest) GetFiles(level int) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if level >= len(m.Levels) {
		return nil
	}
	result := make([]string, len(m.Levels[level].Files))
	copy(result, m.Levels[level].Files)
	return result
}

// GetAllFiles returns all SSTable files
func (m *Manifest) GetAllFiles() map[int][]string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[int][]string)
	for i, level := range m.Levels {
		if len(level.Files) > 0 {
			files := make([]string, len(level.Files))
			copy(files, level.Files)
			result[i] = files
		}
	}
	return result
}

// NextFileNumber returns and increments the file number
func (m *Manifest) NextFileNumber() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	num := m.NextFileNum
	m.NextFileNum++
	return num
}

// NextTableNumber returns and increments the table ID
func (m *Manifest) NextTableNumber() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	num := m.NextTableID
	m.NextTableID++
	return num
}

// SetLastSeqNum updates the last sequence number
func (m *Manifest) SetLastSeqNum(seq uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if seq > m.LastSeqNum {
		m.LastSeqNum = seq
	}
}

// GetLastSeqNum returns the last sequence number
func (m *Manifest) GetLastSeqNum() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.LastSeqNum
}

// LevelFileCount returns the number of files at a level
func (m *Manifest) LevelFileCount(level int) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if level >= len(m.Levels) {
		return 0
	}
	return len(m.Levels[level].Files)
}
