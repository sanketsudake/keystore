# KeyStore - Agent Guidelines

This document provides context for AI agents working on this codebase.

## Project Overview

KeyStore is a high-performance key-value store written in Go, inspired by RocksDB and LevelDB. It implements an LSM-tree (Log-Structured Merge-tree) architecture with SSTable-based persistent storage.

## Quick Commands

```bash
# Build
go build ./...

# Format code
go fmt ./...

# Run linter
go vet ./...

# Run all tests
go test ./...

# Run tests with verbose output
go test -v ./...

# Run benchmarks
go test -bench=. -benchmem ./...

# Run specific package tests
go test -v ./internal/skiplist
go test -v ./internal/sstable
go test -v ./internal/wal
go test -v ./internal/bloom
```

## Architecture

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for detailed architecture documentation.

### High-Level Design

```
┌─────────────────────────────────────────────────────────────┐
│                        Client API                            │
│                   Put() / Get() / Delete()                   │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  ┌──────────────┐     ┌────────────────────────────────────┐│
│  │     WAL      │     │            MemTable                ││
│  │  (Durability)│     │          (Skip List)               ││
│  └──────────────┘     └────────────────────────────────────┘│
│                                │                             │
│                                ▼ (Flush when full)           │
│  ┌──────────────────────────────────────────────────────────┐│
│  │               Immutable MemTables                         ││
│  │            (Pending flush to disk)                        ││
│  └──────────────────────────────────────────────────────────┘│
│                                │                             │
│                                ▼ (Background flush)          │
│  ┌──────────────────────────────────────────────────────────┐│
│  │                     Level 0 (L0)                          ││
│  │               (Overlapping SSTables)                      ││
│  │         ┌─────────┐ ┌─────────┐ ┌─────────┐              ││
│  │         │ SSTable │ │ SSTable │ │ SSTable │              ││
│  │         └─────────┘ └─────────┘ └─────────┘              ││
│  └──────────────────────────────────────────────────────────┘│
│                                │                             │
│                                ▼ (Compaction)                │
│  ┌──────────────────────────────────────────────────────────┐│
│  │                   Levels 1-6 (L1-L6)                      ││
│  │              (Non-overlapping SSTables)                   ││
│  └──────────────────────────────────────────────────────────┘│
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

## Project Structure

```
keystore/
├── db.go                    # Main database API
├── db_test.go               # Database tests and benchmarks
├── go.mod                   # Go module definition
├── README.md                # User-facing documentation
├── AGENT.md                 # This file (AI agent guidelines)
├── CLAUDE.md                # Symlink for Claude compatibility
├── docs/
│   └── ARCHITECTURE.md      # Detailed architecture docs
└── internal/
    ├── bloom/               # Bloom filter for fast negative lookups
    │   ├── bloom.go
    │   └── bloom_test.go
    ├── compaction/          # SSTable compaction logic
    │   └── compaction.go
    ├── manifest/            # Manifest file management
    │   └── manifest.go
    ├── memtable/            # MemTable wrapper around skip list
    │   └── memtable.go
    ├── skiplist/            # Concurrent skip list implementation
    │   ├── skiplist.go
    │   └── skiplist_test.go
    ├── sstable/             # SSTable format (read/write)
    │   ├── sstable.go
    │   └── sstable_test.go
    └── wal/                 # Write-ahead log for durability
        ├── wal.go
        └── wal_test.go
```

## Key Components

### 1. Database (`db.go`)
- Main entry point with `Open()`, `Put()`, `Get()`, `Delete()`, `Close()`
- Manages memtables, WAL, SSTables, and background workers
- Thread-safe with fine-grained locking (`writeMu`, `mu`, `tablesMu`)

### 2. MemTable (`internal/memtable/`)
- In-memory sorted key-value store
- Backed by concurrent skip list
- Becomes immutable when full, then flushed to SSTable

### 3. Skip List (`internal/skiplist/`)
- O(log n) insert, lookup, delete
- Concurrent-safe with RWMutex
- Supports iteration and range scans

### 4. SSTable (`internal/sstable/`)
- Immutable on-disk sorted key-value file
- Block-based format with prefix compression
- Includes bloom filter for fast negative lookups
- CRC32 checksums for data integrity

### 5. WAL (`internal/wal/`)
- Write-ahead log for crash recovery
- Appends all writes before memtable
- CRC32 protected records

### 6. Bloom Filter (`internal/bloom/`)
- Probabilistic data structure
- ~1% false positive rate
- Reduces unnecessary disk reads

### 7. Manifest (`internal/manifest/`)
- Tracks SSTable files and their levels
- JSON format for easy debugging
- Atomic updates via rename

### 8. Compaction (`internal/compaction/`)
- Merges SSTables to reclaim space
- Level-based compaction strategy
- Currently disabled for stability (TODO)

## Code Conventions

- **Error handling**: Return errors, don't panic
- **Concurrency**: Use sync.RWMutex for read-heavy workloads
- **Testing**: Table-driven tests, use `t.TempDir()` for temp files
- **Naming**: Follow Go conventions (camelCase for private, PascalCase for public)

## Common Tasks

### Adding a new feature
1. Write tests first in `*_test.go`
2. Implement in the appropriate package
3. Run `go fmt ./...` and `go vet ./...`
4. Run `go test ./...` to verify

### Debugging
1. Check WAL for recent writes
2. Check manifest for SSTable state
3. Use iterator to scan data
4. Enable verbose logging if needed

### Performance tuning
- Adjust `MemTableSize` for write throughput
- Adjust `L0CompactionTrigger` for read latency
- Use `SyncWrites: false` for better write performance (less durable)

## Known Limitations

1. **Compaction disabled**: Background compaction is currently disabled to avoid race conditions. Files accumulate in L0.
2. **No transactions**: Single key operations only
3. **No compression**: Data blocks are not compressed
4. **No column families**: Single namespace for all keys

## Testing Guidelines

- All packages should have `*_test.go` files
- Use `t.TempDir()` for temporary directories
- Include both unit tests and benchmarks
- Test concurrent access patterns
- Test error conditions and edge cases

## Benchmarks

Current performance on Apple M2:

| Operation | Throughput | Allocations |
|-----------|------------|-------------|
| Put | ~310 ns/op | 3 allocs |
| Get | ~4.7 µs/op | 130 allocs |
| Concurrent Put | ~615 ns/op | 7 allocs |
| Concurrent Get | ~1.6 µs/op | 130 allocs |
| Skip List Put | ~183 ns/op | 2 allocs |
| Bloom Filter Lookup | ~33 ns/op | 0 allocs |
