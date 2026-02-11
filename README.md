# KeyStore

A high-performance key-value store written in Go, inspired by RocksDB and LevelDB. It implements an LSM-tree (Log-Structured Merge-tree) architecture with SSTable-based storage.

## Features

- **LSM-tree Architecture**: Write-optimized storage with efficient compaction
- **Concurrent Access**: Thread-safe reads and writes with fine-grained locking
- **Write-Ahead Log (WAL)**: Durability guarantees with crash recovery
- **Bloom Filters**: Fast negative lookups to reduce disk I/O
- **SSTable Format**: Efficient on-disk storage with block-based compression
- **Skip List MemTable**: Fast in-memory operations with O(log n) complexity
- **Automatic Compaction**: Background compaction to maintain read performance
- **Iterator Support**: Range scans with seek capabilities

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      Client API                          │
│                  (Put, Get, Delete)                      │
├─────────────────────────────────────────────────────────┤
│                                                          │
│  ┌─────────────┐    ┌─────────────────────────────────┐ │
│  │     WAL     │    │          MemTable               │ │
│  │  (Durability)│    │        (Skip List)              │ │
│  └─────────────┘    └─────────────────────────────────┘ │
│                              │                           │
│                              ▼ (Flush when full)         │
│  ┌─────────────────────────────────────────────────────┐│
│  │              Immutable MemTables                     ││
│  └─────────────────────────────────────────────────────┘│
│                              │                           │
│                              ▼ (Flush to disk)           │
│  ┌─────────────────────────────────────────────────────┐│
│  │                    Level 0 (L0)                      ││
│  │              (Overlapping SSTables)                  ││
│  └─────────────────────────────────────────────────────┘│
│                              │                           │
│                              ▼ (Compaction)              │
│  ┌─────────────────────────────────────────────────────┐│
│  │                  Level 1-6 (L1-L6)                   ││
│  │             (Non-overlapping SSTables)               ││
│  └─────────────────────────────────────────────────────┘│
│                                                          │
└─────────────────────────────────────────────────────────┘
```

## Installation

```bash
go get github.com/sanketsudake/keystore
```

## Usage

### Basic Operations

```go
package main

import (
    "fmt"
    "log"

    "github.com/sanketsudake/keystore"
)

func main() {
    // Open database with default options
    opts := keystore.DefaultOptions("/path/to/db")
    db, err := keystore.Open(opts)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Put a key-value pair
    err = db.Put([]byte("hello"), []byte("world"))
    if err != nil {
        log.Fatal(err)
    }

    // Get a value
    value, err := db.Get([]byte("hello"))
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Value: %s\n", value)

    // Delete a key
    err = db.Delete([]byte("hello"))
    if err != nil {
        log.Fatal(err)
    }

    // Check if key exists
    exists, err := db.Has([]byte("hello"))
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Exists: %v\n", exists)
}
```

### Configuration Options

```go
opts := keystore.Options{
    Dir:                 "/path/to/db",
    MemTableSize:        4 * 1024 * 1024,  // 4MB memtable
    WriteBufferCount:    2,                 // Number of memtables
    L0CompactionTrigger: 4,                 // L0 files before compaction
    SyncWrites:          false,             // Sync WAL on every write
}
```

### Iteration

```go
iter := db.NewIterator()
defer iter.Close()

// Iterate all keys
iter.SeekToFirst()
for iter.Valid() {
    fmt.Printf("Key: %s, Value: %s\n", iter.Key(), iter.Value())
    iter.Next()
}

// Seek to specific key
iter.Seek([]byte("prefix"))
for iter.Valid() {
    fmt.Printf("Key: %s\n", iter.Key())
    iter.Next()
}
```

### Statistics

```go
stats := db.Stats()
fmt.Printf("MemTable Size: %d bytes\n", stats.MemTableSize)
fmt.Printf("L0 Files: %d\n", stats.L0Files)
fmt.Printf("Total Files: %d\n", stats.TotalFiles)
fmt.Printf("Sequence Number: %d\n", stats.SeqNum)
```

## Project Structure

```
keystore/
├── db.go                    # Main database implementation
├── db_test.go               # Database tests and benchmarks
├── internal/
│   ├── bloom/               # Bloom filter implementation
│   │   ├── bloom.go
│   │   └── bloom_test.go
│   ├── compaction/          # Compaction logic
│   │   └── compaction.go
│   ├── manifest/            # Manifest file management
│   │   └── manifest.go
│   ├── memtable/            # MemTable wrapper
│   │   └── memtable.go
│   ├── skiplist/            # Skip list implementation
│   │   ├── skiplist.go
│   │   └── skiplist_test.go
│   ├── sstable/             # SSTable format
│   │   ├── sstable.go
│   │   └── sstable_test.go
│   └── wal/                 # Write-ahead log
│       ├── wal.go
│       └── wal_test.go
└── README.md
```

## SSTable Format

```
┌────────────────────────────────────┐
│          Data Blocks               │
│  ┌──────────────────────────────┐  │
│  │ Entry: shared|non_shared|    │  │
│  │        value_len|key_delta|  │  │
│  │        value|tombstone|seq   │  │
│  ├──────────────────────────────┤  │
│  │ Restart Points               │  │
│  │ Num Restarts                 │  │
│  └──────────────────────────────┘  │
│  CRC32                             │
├────────────────────────────────────┤
│          Filter Block              │
│  (Bloom Filter)                    │
├────────────────────────────────────┤
│          Index Block               │
│  key -> (offset, size)             │
├────────────────────────────────────┤
│            Footer                  │
│  Index Handle | Filter Handle      │
│  Magic | Version                   │
└────────────────────────────────────┘
```

## Running Tests

```bash
# Run all tests
go test ./...

# Run with verbose output
go test -v ./...

# Run specific package tests
go test -v ./internal/skiplist
go test -v ./internal/sstable

# Run benchmarks
go test -bench=. ./...

# Run benchmarks with memory allocation stats
go test -bench=. -benchmem ./...
```

## Benchmarks

Run benchmarks to measure performance:

```bash
go test -bench=. -benchmem
```

Example output:
```
BenchmarkDBPut-8              500000    2341 ns/op    256 B/op    4 allocs/op
BenchmarkDBGet-8             1000000    1123 ns/op     64 B/op    2 allocs/op
BenchmarkDBConcurrentPut-8    200000    5678 ns/op    312 B/op    5 allocs/op
BenchmarkDBConcurrentGet-8    500000    2456 ns/op     96 B/op    3 allocs/op
```

## Design Decisions

1. **Skip List for MemTable**: Provides O(log n) operations with simpler implementation than balanced trees
2. **Bloom Filters**: 1% false positive rate by default, significantly reduces disk reads
3. **Block-based SSTable**: 4KB blocks with prefix compression for keys
4. **Level-based Compaction**: Similar to LevelDB, with size-tiered levels
5. **Single Writer**: Writes are serialized for simplicity; reads are concurrent

## Limitations

- No transactions or snapshots (yet)
- No compression (can be added)
- Single-threaded compaction
- No column families

## License

MIT License
