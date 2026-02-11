# KeyStore Architecture

This document provides detailed architecture documentation for the KeyStore LSM-tree based key-value store.

## Table of Contents

1. [Overview](#overview)
2. [System Architecture](#system-architecture)
3. [Component Details](#component-details)
4. [Data Flow](#data-flow)
5. [File Formats](#file-formats)
6. [Concurrency Model](#concurrency-model)
7. [Recovery](#recovery)

---

## Overview

KeyStore is a persistent key-value store that uses the Log-Structured Merge-tree (LSM-tree) architecture. This design optimizes for write-heavy workloads by:

1. Buffering writes in memory (MemTable)
2. Sequentially flushing to immutable sorted files (SSTables)
3. Periodically merging files to maintain read performance (Compaction)

### Design Goals

- **High write throughput**: Sequential writes to WAL and memtable
- **Durability**: WAL ensures no data loss on crash
- **Concurrent access**: Multiple readers, serialized writers
- **Efficient reads**: Bloom filters reduce disk I/O

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                                 CLIENT                                       │
│                        Put(k,v) / Get(k) / Delete(k)                         │
└─────────────────────────────────────────────────────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                                   DB                                         │
│  ┌─────────────────────────────────────────────────────────────────────────┐│
│  │                            Write Path                                    ││
│  │  ┌─────────┐    ┌─────────────┐    ┌──────────────────────────────────┐ ││
│  │  │   WAL   │───▶│  MemTable   │───▶│     Immutable MemTables          │ ││
│  │  │ (disk)  │    │ (skip list) │    │      (pending flush)             │ ││
│  │  └─────────┘    └─────────────┘    └──────────────────────────────────┘ ││
│  └─────────────────────────────────────────────────────────────────────────┘│
│                                      │                                       │
│                                      ▼ Background Flush                      │
│  ┌─────────────────────────────────────────────────────────────────────────┐│
│  │                             Read Path                                    ││
│  │                                                                          ││
│  │   MemTable ──▶ Immutable MemTables ──▶ L0 SSTables ──▶ L1-L6 SSTables   ││
│  │                                                                          ││
│  │  ┌─────────────────────────────────────────────────────────────────────┐││
│  │  │                        SSTable Storage                              │││
│  │  │                                                                     │││
│  │  │  Level 0:  [SST] [SST] [SST] [SST]    (overlapping, newest first)   │││
│  │  │            ─────────────────────────                                │││
│  │  │                      │                                              │││
│  │  │                      ▼ Compaction                                   │││
│  │  │  Level 1:  [  SST  ] [  SST  ] [  SST  ]    (non-overlapping)       │││
│  │  │            ─────────────────────────────                            │││
│  │  │                      │                                              │││
│  │  │                      ▼ Compaction                                   │││
│  │  │  Level 2:  [    SST    ] [    SST    ] [    SST    ]                │││
│  │  │            ─────────────────────────────────────────                │││
│  │  │                      │                                              │││
│  │  │                      ▼                                              │││
│  │  │  Level 3-6: (progressively larger)                                  │││
│  │  │                                                                     │││
│  │  └─────────────────────────────────────────────────────────────────────┘││
│  └─────────────────────────────────────────────────────────────────────────┘│
│                                                                              │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐           │
│  │   Flush Worker   │  │ Compaction Worker│  │     Manifest     │           │
│  │   (background)   │  │   (background)   │  │  (metadata)      │           │
│  └──────────────────┘  └──────────────────┘  └──────────────────┘           │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Component Details

### 1. Database (`db.go`)

The main entry point that coordinates all components.

```go
type DB struct {
    opts     Options           // Configuration
    dir      string            // Data directory
    manifest *manifest.Manifest // SSTable metadata
    
    mem *memtable.MemTable     // Active memtable
    imm []*memtable.MemTable   // Immutable memtables
    
    wal *wal.WAL               // Write-ahead log
    
    tables   map[int][]*sstable.Reader  // SSTable readers by level
    tablesMu sync.RWMutex               // Protects tables
    
    compactor *compaction.Compactor     // Compaction logic
    
    mu       sync.RWMutex      // Protects mem, imm
    writeMu  sync.Mutex        // Serializes writes
    flushMu  sync.Mutex        // Serializes flushes
}
```

**Key Methods:**
- `Open(opts)` - Opens or creates database
- `Put(key, value)` - Stores key-value pair
- `Get(key)` - Retrieves value by key
- `Delete(key)` - Marks key as deleted (tombstone)
- `Close()` - Flushes data and closes

### 2. MemTable (`internal/memtable/`)

In-memory sorted key-value store backed by a skip list.

```go
type MemTable struct {
    sl        *skiplist.SkipList
    id        uint64
    immutable atomic.Bool
}
```

**Lifecycle:**
1. Created as mutable, receives writes
2. When full (`MemSize >= MemTableSize`), marked immutable
3. Moved to `imm` list, new memtable created
4. Background worker flushes to SSTable
5. Removed from `imm` after successful flush

### 3. Skip List (`internal/skiplist/`)

Probabilistic data structure providing O(log n) operations.

```
Level 3:  HEAD ─────────────────────────────────────▶ NIL
Level 2:  HEAD ──────────▶ [C] ─────────────────────▶ NIL
Level 1:  HEAD ──▶ [A] ──▶ [C] ──────────▶ [E] ─────▶ NIL
Level 0:  HEAD ──▶ [A] ──▶ [B] ──▶ [C] ──▶ [D] ──▶ [E] ──▶ NIL
```

**Features:**
- Concurrent-safe with RWMutex
- Random level assignment (p=0.25)
- Supports tombstones for deletes
- Sequence numbers for ordering

### 4. SSTable (`internal/sstable/`)

Immutable sorted file format for persistent storage.

```
┌────────────────────────────────────────────────────────────┐
│                      Data Block 0                           │
│  ┌────────────────────────────────────────────────────────┐│
│  │ Entry: shared|non_shared|value_len|key_delta|value|... ││
│  │ Entry: shared|non_shared|value_len|key_delta|value|... ││
│  │ ...                                                     ││
│  │ Restart Points: [0, 64, 128, ...]                       ││
│  │ Num Restarts: 4                                         ││
│  └────────────────────────────────────────────────────────┘│
│  CRC32: 0x12345678                                          │
├────────────────────────────────────────────────────────────┤
│                      Data Block 1                           │
│  ...                                                        │
├────────────────────────────────────────────────────────────┤
│                      Filter Block                           │
│  ┌────────────────────────────────────────────────────────┐│
│  │ Bloom Filter: numBits|numHash|bits[]                    ││
│  └────────────────────────────────────────────────────────┘│
├────────────────────────────────────────────────────────────┤
│                      Index Block                            │
│  ┌────────────────────────────────────────────────────────┐│
│  │ key_len|key|offset|size (for each data block)          ││
│  └────────────────────────────────────────────────────────┘│
├────────────────────────────────────────────────────────────┤
│                        Footer                               │
│  ┌────────────────────────────────────────────────────────┐│
│  │ Index Handle:  offset (8B) | size (8B)                  ││
│  │ Filter Handle: offset (8B) | size (8B)                  ││
│  │ Magic: 0x53535442 ("SSTB")                              ││
│  │ Version: 1                                              ││
│  │ Padding (8B)                                            ││
│  └────────────────────────────────────────────────────────┘│
│  Total Footer Size: 48 bytes                                │
└────────────────────────────────────────────────────────────┘
```

**Entry Format:**
```
┌─────────┬────────────┬───────────┬───────────┬───────┬───────────┬────────┐
│ shared  │ non_shared │ value_len │ key_delta │ value │ tombstone │ seqnum │
│ (varint)│ (varint)   │ (varint)  │ (bytes)   │(bytes)│ (1 byte)  │(varint)│
└─────────┴────────────┴───────────┴───────────┴───────┴───────────┴────────┘
```

### 5. WAL (`internal/wal/`)

Write-ahead log for durability.

```
┌──────────────────────────────────────────────────────────┐
│                      WAL Record                           │
│  ┌──────┬─────────┬───────────┬─────────┬─────┬───────┐  │
│  │ Type │ Key Len │ Value Len │   CRC   │ Key │ Value │  │
│  │ (1B) │  (4B)   │   (4B)    │  (4B)   │     │       │  │
│  └──────┴─────────┴───────────┴─────────┴─────┴───────┘  │
│                                                           │
│  Type: 1 = Put, 2 = Delete                                │
│  CRC: CRC32 of type + lengths + key + value               │
└──────────────────────────────────────────────────────────┘
```

### 6. Bloom Filter (`internal/bloom/`)

Probabilistic filter for fast negative lookups.

```go
type Filter struct {
    bits    []byte   // Bit array
    numBits uint64   // Total bits
    numHash int      // Number of hash functions
}
```

**Parameters:**
- Expected items: n
- False positive rate: p (default 1%)
- Bits: m = -n * ln(p) / (ln(2)^2)
- Hash functions: k = m/n * ln(2)

### 7. Manifest (`internal/manifest/`)

Tracks SSTable files and database state.

```json
{
  "levels": [
    {"number": 0, "files": ["000001.sst", "000002.sst"]},
    {"number": 1, "files": ["000003.sst"]},
    ...
  ],
  "next_file_num": 4,
  "next_table_id": 4,
  "last_seq_num": 12345
}
```

---

## Data Flow

### Write Path

```
Put(key, value)
       │
       ▼
┌──────────────────┐
│ Acquire writeMu  │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ makeRoomForWrite │──── If memtable full ────▶ Rotate memtable
└──────────────────┘                            (create new, mark old immutable)
       │
       ▼
┌──────────────────┐
│ Append to WAL    │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Insert to MemTable│
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Release writeMu  │
└──────────────────┘
```

### Read Path

```
Get(key)
       │
       ▼
┌──────────────────┐
│ Acquire mu.RLock │
└──────────────────┘
       │
       ▼
┌──────────────────┐     Found?
│ Search MemTable  │────────────▶ Return value
└──────────────────┘
       │ Not found
       ▼
┌──────────────────┐     Found?
│ Search Immutable │────────────▶ Return value
│   MemTables      │
└──────────────────┘
       │ Not found
       ▼
┌──────────────────┐
│ Acquire tablesMu │
│    .RLock        │
└──────────────────┘
       │
       ▼
┌──────────────────┐     Found?
│ Search L0 SSTs   │────────────▶ Return value
│ (newest first)   │
└──────────────────┘
       │ Not found
       ▼
┌──────────────────┐     Found?
│ Search L1-L6 SSTs│────────────▶ Return value
└──────────────────┘
       │ Not found
       ▼
┌──────────────────┐
│ Return NotFound  │
└──────────────────┘
```

### Flush Path

```
Background Flush Worker
       │
       ▼
┌──────────────────┐
│ Check imm list   │──── Empty? ────▶ Sleep
└──────────────────┘
       │ Has entries
       ▼
┌──────────────────┐
│ Take oldest      │
│ immutable memtable│
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Create SSTable   │
│ Writer           │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Write all entries│
│ (sorted order)   │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Close SSTable    │
│ (write filter,   │
│  index, footer)  │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Update manifest  │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Add to L0 tables │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Remove from imm  │
└──────────────────┘
```

---

## Concurrency Model

### Lock Hierarchy

```
writeMu (Mutex)
    └── Serializes all writes
    
mu (RWMutex)
    └── Protects mem, imm
    └── Writers: Lock() for rotation
    └── Readers: RLock() for Get
    
tablesMu (RWMutex)
    └── Protects tables map
    └── Writers: Lock() for adding/removing SSTs
    └── Readers: RLock() for Get
    
flushMu (Mutex)
    └── Serializes flush operations
```

### Thread Safety

| Operation | Locks Held |
|-----------|------------|
| Put | writeMu, mu (briefly) |
| Get | mu.RLock, tablesMu.RLock |
| Flush | flushMu, mu (briefly) |
| Compaction | tablesMu |

---

## Recovery

### Startup Sequence

```
Open(opts)
       │
       ▼
┌──────────────────┐
│ Create directory │
│ if not exists    │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Load manifest    │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Open all SSTable │
│ readers          │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Recover from WAL │──── Replay all records ────▶ Flush to SSTable
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Create new WAL   │
│ and MemTable     │
└──────────────────┘
       │
       ▼
┌──────────────────┐
│ Start background │
│ workers          │
└──────────────────┘
```

### Crash Recovery

1. **WAL intact**: Replay all records, flush to SSTable
2. **WAL corrupted**: Recover up to last valid record
3. **SSTable corrupted**: Detected by CRC mismatch, skip file

---

## Configuration

```go
type Options struct {
    Dir                 string  // Data directory
    MemTableSize        int64   // Max memtable size (default: 4MB)
    WriteBufferCount    int     // Number of memtables (default: 2)
    L0CompactionTrigger int     // L0 files before compaction (default: 4)
    SyncWrites          bool    // Sync WAL on every write (default: false)
}
```

### Tuning Guidelines

| Workload | MemTableSize | SyncWrites | L0CompactionTrigger |
|----------|--------------|------------|---------------------|
| Write-heavy | Large (64MB) | false | 8 |
| Read-heavy | Small (4MB) | false | 2 |
| Durable | Medium (16MB) | true | 4 |

---

## Future Improvements

1. **Enable compaction**: Implement safe compaction with reference counting
2. **Compression**: Add block compression (snappy, zstd)
3. **Transactions**: Multi-key atomic operations
4. **Snapshots**: Point-in-time consistent reads
5. **Column families**: Multiple namespaces
6. **Bloom filter per block**: Reduce memory usage
7. **Direct I/O**: Bypass OS page cache for predictable performance
