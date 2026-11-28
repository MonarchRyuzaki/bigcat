# BigCat: Architecture, Plan & Specifications

BigCat is a log-structured, append-only key-value storage engine inspired by Bitcask, designed in Go with loose coupling and plug-and-play components.

---

## 1. High-Level Architecture

```
                  ┌──────────────────────────────────────────────┐
                  │                 DB (Engine)                  │
                  │   - Open() / Close()                         │
                  │   - Put(key, val)                            │
                  │   - Get(key) -> val                          │
                  │   - Delete(key)                              │
                  └───────────────┬──────────────┬───────────────┘
                                  │              │
                   ┌──────────────▼───┐   ┌──────▼──────────────┐
                   │     Indexer      │   │     Storage / IO    │
                   │    (In-Memory)   │   │     (Append-Only)   │
                   └──────────────────┘   └──────────────┬──────┘
                                                         │
                                                  ┌──────▼──────┐
                                                  │    Codec    │
                                                  │  (Binary)   │
                                                  └─────────────┘
```

### Core Principles
1. **Append-Only Log:** Every update and delete writes a new record to the end of the file.
2. **In-Memory Hash Index (`KeyDir`):** All active keys are kept in RAM, mapping directly to byte offsets on disk.
3. **Full Record Verification:** By storing the record offset, `Get()` reads the complete record to verify CRC checksums on read before serving values.
4. **Pluggable Architecture:**
   - **Codec:** Separates serialization format from I/O logic.
   - **Indexer:** Allows swapping from a hash table to a SkipList/B-Tree (for range queries) without modifying the engine.
   - **Storage:** Abstracts file I/O for potential mmap, buffered, or mock backends.

---

## 2. On-Disk Record Format (Binary Codec)

Records are serialized sequentially using **Little Endian** byte order.

```
+----------------+------------------+----------------+----------------+----------------+-------------------+---------------------+
|   CRC (4B)     | Record Type (1B) | Timestamp (8B) | Key Size (4B)  | Value Size (4B)|    Key (bytes)    |    Value (bytes)    |
+----------------+------------------+----------------+----------------+----------------+-------------------+---------------------+
|<----------------------------------- Fixed Header (21 Bytes) ------------------------>|<--------- Variable Length Payload ------->|
```

### Field Specifications
| Field | Type | Size | Description |
|---|---|---|---|
| `CRC32` | `uint32` | 4 Bytes | CRC32 (IEEE) checksum calculated over `[RecordType + Timestamp + KeySize + ValueSize + Key + Value]` |
| `RecordType` | `uint8` | 1 Byte | `0x01` = Normal Record, `0x02` = Tombstone (Deleted) |
| `Timestamp` | `uint64` | 8 Bytes | Nanoseconds or seconds since Unix epoch |
| `KeySize` | `uint32` | 4 Bytes | Length of the key in bytes |
| `ValueSize` | `uint32` | 4 Bytes | Length of the value in bytes (0 for tombstones) |
| `Key` | `[]byte` | `KeySize` Bytes | The actual key data |
| `Value` | `[]byte` | `ValueSize` Bytes | The actual value data (empty if tombstone) |

### Tombstone & Deletions
- A deletion is written to disk as a record with `RecordType = 0x02` (Tombstone) and `ValueSize = 0`.
- When reading or rebuilding the index: encountering a tombstone removes the key from the in-memory index.

---

## 3. Dual Read Pathways & Performance Optimization

BigCat implements two distinct read pathways tailored for specific access patterns:

```
Pathway A (Sequential Scan / Startup Rebuild):
Data File ──> bufio.Reader ──> Decode(io.Reader) [Read Header (21B) ──> Read Payload]

Pathway B (Point Lookup / Get):
KeyDir Lookup ──> Exactly 1 ReadAt Syscall (RecordSize bytes) ──> DecodeBytes([]byte) [In-Memory Zero-Copy]
```

### Pathway A: Sequential File Scanning (`Decode(io.Reader)`)
* **When Used:** Rebuilding `KeyDir` on database startup (`Open()`), or during file compaction (`Merge()`).
* **The Constraint:** We are scanning an append-only file from start to finish without prior knowledge of individual record sizes.
* **Mechanism:**
  1. Read the fixed 21-byte header to unpack `KeySize` and `ValueSize`.
  2. Read the remaining variable payload (`KeySize + ValueSize`).
  3. Re-verify the CRC32 checksum before adding to `KeyDir`.
* **Optimization:** Wrap the file in `bufio.NewReaderSize(file, 256*1024)`. The OS fetches 256KB chunks into memory, meaning the two read steps happen in CPU memory rather than issuing separate kernel syscalls.

### Pathway B: Random Point Lookups (`DecodeBytes([]byte)`)
* **When Used:** Querying active keys via `Get(key)`.
* **The Advantage:** The in-memory `KeyDir` already holds both `RecordOffset` and `RecordSize` (and in multi-file phase, `FileID`).
* **Mechanism:**
  1. BigCat issues **exactly one `ReadAt` syscall** to load the entire record into a byte buffer.
  2. `DecodeBytes` directly inspects the slice, validates CRC32 over the contiguous memory in a single `crc32.ChecksumIEEE()` call, and returns zero-copy sub-slices for `Key` and `Value`.
* **Performance Benchmark:**
  * `Decode` (via `io.Reader`): `~110.8 ns/op`, `4 allocs/op`.
  * `DecodeBytes` (contiguous memory): `~43.9 ns/op`, `1 alloc/op` (**2.5x faster**, 0 extra payload copies).

---

## 4. In-Memory Index (`KeyDir`) Layout

The in-memory entry stores location and metadata for quick O(1) lookups:

```go
type Item struct {
    FileID       uint32 // 0 for single-file phase
    RecordOffset int64  // File offset where the record header begins (enables full CRC verification)
    RecordSize   uint32 // Total length of entire record (header + key + val)
    Timestamp    uint64 // Timestamp of the write
}
```

---

## 5. Multi-Phase Roadmap

### Phase 1: Single-File Storage Engine (COMPLETED ✅)
- [x] Define `Record`, `RecordType`, and `Codec` interface in `internal/record`.
- [x] Implement Little-Endian Binary Codec with CRC32 check and clear comments.
- [x] Define `Indexer` interface and in-memory map implementation in `internal/index`.
- [x] Implement single-file data storage in `internal/storage`.
- [x] Wire up main engine `DB`: `Open`, `Put`, `Get`, `Delete`, `Close`.
- [x] Unit & integration tests written via `bigcat-test-writer`.

### Phase 2: Multi-File Rotation & Directory Management (COMPLETED ✅)
- [x] Configurable file size threshold (e.g. 64MB) via `WithMaxFileSize` and `-max-file-size` CLI flag.
- [x] Active file (write-only append) vs Immutable older files map (`map[uint32]*DataFile`).
- [x] Directory scanner and startup recovery (rebuilding `KeyDir` from all files in ascending sequence).
- [x] Tombstone replay and lifecycle across multiple rotated files.

### Phase 2.5: High-Concurrency Write Optimizations (COMPLETED ✅)
- [x] Pre-encode & compute CRC32 checksums outside the write mutex (lock elision).
- [x] Group commit / write batching: aggregate concurrent client writes into batched disk flushes (`GroupCommitter`).
- [x] Re-benchmark high-concurrency `SET` throughput over TCP with `redis-benchmark -c 50`.

### Phase 3: Compaction / Merging, Hint Files & Resilience (COMPLETED ✅)
- [x] Background/manual `Merge()` to reclaim space from deleted/updated keys (see [COMPACTION.md](COMPACTION.md)).
- [x] Generation of `.hint` files (`28B` header with CRC32: `CRC | Timestamp | KeySize | ValueSize | RecordOffset | Key`) during compaction.
- [x] Fast startup: Load `.hint` files first instead of scanning multi-gigabyte data files (`loadIndexFromDisk()`).
- [x] Automatic background compaction triggers (`AutoCompactInterval`, `CompactMinFiles`, `CompactDeadSpaceRatio`) and RESP `COMPACT` command.
- [x] MIT-style randomized `SIGKILL` & deterministic failpoint crash-recovery test suite (`crash_test.go`).

### Phase 4: Pluggable Multi-Engine Architecture & Ecosystem (COMPLETED ✅)
- [x] **Standalone RESP Protocol Server & CLI:** `internal/resp` v2 parser/serializer, TCP command dispatcher (`PING`, `SET`, `MSET`, `GET`, `DEL`, `KEYS`, `COMPACT`, `COMMAND`, `CONFIG`, `QUIT`), standalone `./bin/bigcat`.
- [x] **Allocation Optimization Pass (`pprof`):** Reusable buffers and `Record`/`HintRecord` value semantics delivering `0 allocs/op` on `DecodeBytes`/`resp.Writer`/reused `resp.Reader` and `-80.5%` heap bytes on durable TCP `SET` ([MEMORY_OPTIMIZATIONS.md](MEMORY_OPTIMIZATIONS.md)).
- [x] **Canonical Library & Dual-Engine Integration:** Exported canonical `github.com/MonarchRyuzaki/bigcat` `v1.0.0` release (Linux/macOS/Windows binaries) and integrated cleanly alongside [RyuDB](https://github.com/MonarchRyuzaki/ryu-db) behind the pluggable `engine.Engine` interface in **[PolyKV](https://github.com/MonarchRyuzaki/polykv)**.

### Phase 5: Distributed BigCat (Future Extension)
- [ ] Containerization (Docker / Compose).
- [ ] Consensus protocol (Raft) & leader election.
- [ ] Replicated state machine with heartbeats.
