# 🐾 BigCat

A fast, lightweight, and embeddable log-structured key-value storage engine in Go, inspired by Bitcask.

[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go)](https://golang.org)
[![Tests](https://img.shields.io/badge/Tests-Passing-brightgreen?style=flat)]()
[![Race Detector](https://img.shields.io/badge/Race%20Detector-Clean-brightgreen?style=flat)]()
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

---

## Overview

BigCat is designed around the principles of **Bitcask** (Justin Sheehy & David Smith, Basho Technologies):
* **Append-Only Storage & Group Commit:** All mutations (writes, updates, and deletes) append sequentially and coalesce concurrent writers via an adaptive `GroupCommitter` (`SyncOnWrite: true` by default for crash durability).
* **In-Memory Hash Index (`KeyDir`):** Active keys reside in RAM, mapping directly to `(FileID, RecordOffset, RecordSize)` on disk.
* **1-Seek Reads:** Any random read requires **at most 1 `pread(2)` disk seek** to fetch the value, with zero codec heap allocations (`DecodeBytes`).
* **Crash-Safe Compaction & `.hint` Recovery:** 4-phase atomic `Merge()` (manual `COMPACT` or threshold-driven background triggers) reclaims overwritten/tombstoned space and generates companion `.hint` files for **~5.3x faster cold startups**.
* **Full Data Integrity & Crash Resilience:** Every record carries a CRC32 (IEEE) checksum verified on reads and startup scans, validated by MIT-style randomized `SIGKILL` and deterministic failpoint tests.
* **Loose Coupling / Pluggable:** Codecs, HintCodecs, Indexers, and Storage engines sit behind clean interfaces, alongside a Redis-compatible RESP v2 server.

---

## Architecture

```
                  ┌──────────────────────────────────────────────┐
                  │                 DB (Engine)                  │
                  │   - Open() / Close() / Merge()               │
                  │   - Put(key, val) / Delete(key)              │
                  │   - WriteBatch(batch) / Get(key) -> val      │
                  └───────┬──────────────┬───────────────┬───────┘
                          │              │               │
           ┌──────────────▼───┐   ┌──────▼────────┐   ┌──▼───────────────┐
           │     Indexer      │   │ GroupCommitter│   │   FileManager    │
           │   (In-Memory)    │   │ (Batch Flush) │   │ (Active + Sealed)│
           └──────────────────┘   └──────┬────────┘   └──────────┬───────┘
                                         │                       │
                                         └───────────┬───────────┘
                                                     │
                                            ┌────────▼────────┐
                                            │ Codec/HintCodec │
                                            │    (Binary)     │
                                            └─────────────────┘
```

### Multi-File Directory Layout
BigCat rotates active log segments once they reach `MaxFileSize` (default 64MB), and compaction generates companion `.hint` files alongside compacted segments:
```text
data_dir/
├── 00000.data      # Compacted immutable data file (read-only, concurrent pread)
├── 00000.hint      # Companion hint index (key + offset metadata; skips values on Open)
├── 00001.data      # Immutable data file (read-only, concurrent pread)
├── 00001.hint      # Companion hint index for 00001.data
└── 00002.data      # Active data file (read-write appends)
```

### On-Disk Record Format (21-Byte Header)
All integers are encoded in **Little Endian**:
```
+----------------+------------------+----------------+----------------+----------------+-------------------+---------------------+
|   CRC (4B)     | Record Type (1B) | Timestamp (8B) | Key Size (4B)  | Value Size (4B)|    Key (bytes)    |    Value (bytes)    |
+----------------+------------------+----------------+----------------+----------------+-------------------+---------------------+
|<----------------------------------- Fixed Header (21 Bytes) ------------------------>|<--------- Variable Length Payload ------->|
```

### Dual Read & Startup Pathways
1. **Hint-First Startup Recovery (`DecodeHint` / `Decode`):** During `Open`, BigCat prefers companion `<file_id>.hint` files (skipping value payloads entirely for ~5.3x faster, ~13.7x lower-allocation rebuilds) and falls back to 256KB-buffered sequential `.data` scans (`Decode(io.Reader)`) whenever a segment lacks a hint file.
2. **Point Lookup (`DecodeBytes([]byte)`):** Used during `Get(key)` where `KeyDir` provides `(FileID, RecordOffset, RecordSize)`. Dispatches to the exact file and executes **strictly 1 `pread(2)` syscall** with zero codec heap allocations (`0 B/op`, `0 allocs/op`).

---

## Performance Highlights

Tested on an **AMD Ryzen 5 5600H (Linux x86_64)**:

| Operation | Throughput / Speedup | Latency | Allocation / Notes |
|---|---|---|---|
| **Cold Startup (`.hint` vs Raw Scan)** | **~5.3x faster**, **~13.7x less RAM** | `1.08 ms` vs `5.71 ms` | `1.52 MB/op` vs `20.86 MB/op` (4k × 4KB keys) |
| **Atomic Batch (`WriteBatch` 100 keys, `-sync=false`)** | **~1,029,300 keys/sec** | `972 ns/key` | Single sequential write + in-batch key deduplication |
| **Durable Writes (`-sync=true`)** | **~13,245 ops/sec** | Sub-millisecond | **~53x speedup (+5,200%)** via adaptive Group Commit |
| **Durable `MSET` (`-sync=true`, 10 keys)** | **~8,382 req/sec** | **~83.8k keys/sec** | Coalesced `fsync` across concurrent batch writers |
| **Point Reads (`Get`)** | **~1,382,000 ops/sec** | `723.6 ns/op` | `80 B/op`, `2 allocs/op`; 1-seek `pread(2)` |
| **Zero-Alloc Hot Path (`DecodeBytes` / `resp`)** | **2.2x–7.5x faster** | `33.78 ns` / `16.57 ns` / `93.69 ns` | **`0 B/op`, `0 allocs/op`** (`DecodeBytes`, `WriteBulkString`, reused `ReadCommand`) |
| **Durable TCP `SET` (`-sync=true`)** | Coalesced `fsync` | `3.64 ms/op` | **`327 B/op`, `6 allocs/op`** (**-80.5% B/op** vs `1,676 B`) |
| **Appends (`Put` - Page Cache, `-sync=false`)** | **~574,000 ops/sec** | `1,742.0 ns/op` | Multi-core lock elision (zero mutex queueing) |
| **Live TCP `MSET` (`-sync=false`, 10 keys)** | **~64,350 req/sec** | **~643.5k keys/sec** | 50 concurrent TCP client connections |
| **Live TCP SET (`redis-benchmark`, `-sync=false`)** | **~76,277 req/sec** | `0.65 ms` | 50 concurrent TCP client connections |
| **Live TCP GET (`redis-benchmark`)** | **~76,161 req/sec** | `0.65 ms` | 50 concurrent TCP client connections |
| **Live TCP Pipelined GET (`-P 16`)** | **~550,505 req/sec** | `0.03 ms` | **>0.55 Million req/sec** over loopback TCP |
| **In-Memory Index (`KeyDir`)** | **~81,900,000 ops/sec** | `12.2 ns/op` | **0 allocs/op (0 B)** |

### Architecture & Engineering Documentation
* **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)** — Throughput, latency, group commit, hint recovery, and allocation benchmarks
* **[docs/COMPACTION.md](docs/COMPACTION.md)** — 4-phase crash-safe compaction, `.hint` binary format, background triggers, and $O(1)$ dead-space counters
* **[docs/DURABILITY_AND_CRASH_RECOVERY.md](docs/DURABILITY_AND_CRASH_RECOVERY.md)** — `SyncOnWrite: true` defaults, torn-tail boundary behavior, and MIT-style `SIGKILL` crash testing
* **[docs/MEMORY_OPTIMIZATIONS.md](docs/MEMORY_OPTIMIZATIONS.md)** — Allocation profiling (`pprof`), buffer reuse, value semantics, and before/after `-benchmem` tradeoffs
* **[docs/ARCHITECTURE_AND_ROADMAP.md](docs/ARCHITECTURE_AND_ROADMAP.md)** — System architecture, core interfaces, and phased engineering roadmap

---

## 🚀 Getting Started Guide

BigCat can run as an independent **network daemon** (compatible with any Redis client or `redis-cli`), as an **embedded Go library** (`github.com/MonarchRyuzaki/bigcat`), or as a swappable backend inside **[PolyKV](https://github.com/MonarchRyuzaki/polykv)** alongside [RyuDB](https://github.com/MonarchRyuzaki/ryu-db).

### 1. Prerequisites
* **Go 1.27+** (for building from source; see `go.mod`)
* Optional: `redis-tools` (to use `redis-cli` and `redis-benchmark`):
  * **Ubuntu/Debian:** `sudo apt install redis-tools`
  * **macOS:** `brew install redis`

---

### 2. Building & Running BigCat Server

Compile the standalone binary into `./bin`:
```bash
go build -o bin/bigcat ./cmd/bigcat
```

Start BigCat with default settings:
```bash
./bin/bigcat
```

You'll be greeted with BigCat's startup banner:
```text
    /\_____/\
   /  o   o  \     🐾 BigCat Key-Value Storage Engine
  ( ==  ^  == )    ------------------------------------
   )         (     📡 Port:        6380
  (           )    📂 Data Dir:    ./data
 ( (  |   |  ) )   📏 Max File:    64 MB
(__(__)___(__)__)  ⚡ Client:      redis-cli -p 6380
                   ------------------------------------
```

---

### 3. Server Configuration & CLI Flags

BigCat provides configurable flags to fine-tune durability, rotation frequency, and storage directories:

| Flag | Type | Default | Description |
|---|---|---|---|
| `-port` | `int` | `6380` | TCP port BigCat listens on. |
| `-dir` | `string` | `./data` | Filesystem directory path where all `.data` and `.hint` files are stored. |
| `-max-file-size` | `int64` | `67108864` (64MB) | Max size of an active file in bytes before rotating to a new immutable file. Set to smaller values (e.g. `1048576` for 1MB or `262144` for 256KB) to test rotation! |
| `-sync` | `bool` | `true` | When `true`, calls `fsync(2)` on disk after every write (maximum durability; also default in Go library `DefaultOptions`). Set to `false` for maximum write throughput via OS page cache. |
| `-compact-interval` | `duration` | `5m` | Interval for background compaction checks (`0` disables periodic ticker checks). |
| `-compact-min-files` | `int` | `4` | Minimum sealed `.data` files required before automatic compaction triggers (`0` for no minimum). |
| `-compact-dead-ratio` | `float64` | `0.4` | Minimum approximate dead-space ratio (`0.0–1.0]`) required before automatic compaction triggers (`0` disables ratio check). |

#### Example: High-Throughput Setup with 16MB File Rotation
```bash
./bin/bigcat -port 6380 -dir ./my_data -max-file-size 16777216 -sync=false
```

---

### 4. Interacting with `redis-cli`

In another terminal, connect to BigCat using standard `redis-cli`:

```bash
redis-cli -p 6380
```

#### Supported Commands:
```text
127.0.0.1:6380> PING
PONG

127.0.0.1:6380> PING "Hello BigCat!"
"Hello BigCat!"

127.0.0.1:6380> SET user:100 "Alice"
OK

127.0.0.1:6380> GET user:100
"Alice"

127.0.0.1:6380> SET user:101 "Bob"
OK

127.0.0.1:6380> MSET user:102 "Charlie" user:103 "Diana"
OK

127.0.0.1:6380> KEYS *
1) "user:100"
2) "user:101"
3) "user:102"
4) "user:103"

127.0.0.1:6380> KEYS user:10*
1) "user:100"
2) "user:101"
3) "user:102"
4) "user:103"

127.0.0.1:6380> DEL user:100
(integer) 1

127.0.0.1:6380> GET user:100
(nil)

127.0.0.1:6380> COMPACT
OK

127.0.0.1:6380> QUIT
OK
```

---

### 5. Benchmarking on Your Own Machine

You can benchmark BigCat on your own hardware using `redis-benchmark`:

```bash
# 1. Benchmark concurrent point reads (GET) across 50 clients:
redis-benchmark -p 6380 -t get -n 50000 -q

# 2. Benchmark pipelined point reads (16 commands per batch):
redis-benchmark -p 6380 -t get -n 100000 -P 16 -q

# 3. Benchmark concurrent appends (SET) and atomic batches (MSET):
redis-benchmark -p 6380 -t set,mset -n 50000 -q
```

---

### 6. Inspecting the Multi-File Directory

As you insert data, inspect your data directory (`./data` or your custom `-dir`):
```bash
ls -lh ./data
```
You will see BigCat's Bitcask log segments (and companion `.hint` files generated after compaction):
```text
00000.data  # Compacted sealed segment (strictly read-only)
00000.hint  # Companion hint file for fast cold startups (key metadata only)
00001.data  # Compacted sealed segment (strictly read-only)
00001.hint  # Companion hint file for 00001.data
00002.data  # Current active segment (receives all new writes)
```
* **Crash-Safe & Fast Reboots:** On startup, BigCat loads `KeyDir` directly from `.hint` files when present (falling back to `.data` files otherwise), recovering all committed keys without data loss.
* **Tombstones & Compaction:** Deleted keys append a compact tombstone record, evicting the key from memory. Running `COMPACT` (`db.Merge()`) or automatic background compaction garbage-collects stale values and tombstones into compacted `.data` + `.hint` files.

---

### 7. Embedding BigCat in Go (Library Quick Start)

BigCat can also be directly embedded in Go applications:

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/MonarchRyuzaki/bigcat"
)

func main() {
	// Configure options (SyncOnWrite defaults to true via DefaultOptions)
	opts := []bigcat.Option{
		bigcat.WithMaxFileSize(64 * 1024 * 1024),        // Rotate at 64MB
		bigcat.WithAutoCompactInterval(5 * time.Minute), // Background compaction check
		bigcat.WithCompactMinFiles(4),                   // Compact when >= 4 sealed files exist
		bigcat.WithCompactDeadSpaceRatio(0.4),           // Or when sealed dead space >= 40%
		// bigcat.WithSyncOnWrite(false),                // Optional: page cache speed over fsync
	}

	// 1. Open database instance (uses .hint files when available)
	db, err := bigcat.Open("./data", opts...)
	if err != nil {
		log.Fatalf("failed to open BigCat: %v", err)
	}
	defer db.Close()

	// 2. Write key-value pair (appends to active file)
	if err := db.Put([]byte("hero"), []byte("batman")); err != nil {
		log.Fatal(err)
	}

	// 3. Read key-value pair (strictly 1 disk seek via in-memory KeyDir!)
	val, err := db.Get([]byte("hero"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Get: %s\n", string(val)) // Output: Get: batman

	// 4. Overwrite key-value pair
	if err := db.Put([]byte("hero"), []byte("catwoman")); err != nil {
		log.Fatal(err)
	}

	// 5. Atomic multi-key batch (Put + Delete committed together)
	batch := bigcat.NewWriteBatch()
	_ = batch.Put([]byte("sidekick"), []byte("robin"))
	_ = batch.Delete([]byte("hero"))
	if err := db.WriteBatch(batch); err != nil {
		log.Fatal(err)
	}

	// 6. Trigger manual compaction & .hint generation anytime
	if err := db.Merge(); err != nil {
		log.Fatal(err)
	}
}
```

---

## 🔌 Alternative Usage: Run BigCat via PolyKV (Multi-Engine RESP Server)

If you want to run BigCat behind a shared pluggable storage router—or benchmark it side-by-side against a 4KB paged MVCC B-Tree ([RyuDB](https://github.com/MonarchRyuzaki/ryu-db)) over identical Redis RESP v2 workloads—use **[PolyKV](https://github.com/MonarchRyuzaki/polykv)**:

```bash
# 1. Clone and build PolyKV
git clone https://github.com/MonarchRyuzaki/polykv.git
cd polykv
go build -o bin/polykv ./cmd/polykv

# 2. Launch PolyKV with BigCat as the active storage backend
./bin/polykv -engine=bitcask -port=6380 -dir=./data-bitcask

# 3. Connect with any Redis client or benchmark tool
redis-cli -p 6380
127.0.0.1:6380> ENGINE
"bitcask"
127.0.0.1:6380> SET hero "batman"
OK
127.0.0.1:6380> COMPACT
OK
```

> See [PolyKV's Shootout Benchmarks](https://github.com/MonarchRyuzaki/polykv/blob/main/docs/BENCHMARKS.md) for head-to-head latency, throughput, and crash-recovery comparisons between Bitcask (`bigcat`) and RyuDB (`ryu-db`).

---

## Roadmap

- [x] **Phase 1: Single-File Storage Engine**
  - [x] Binary record codec (CRC32, Little Endian, Tombstones)
  - [x] Thread-safe in-memory `KeyDir` indexer (`sync.RWMutex`)
  - [x] Append-only file manager with stateless `pread` reads
  - [x] Crash recovery and sequential startup scan
  - [x] Comprehensive test suite & benchmarks
- [x] **RESP Protocol Server & CLI**
  - [x] RESP v2 parser and serializer (`internal/resp`)
  - [x] TCP command dispatcher (`PING`, `SET`, `MSET`, `GET`, `DEL`, `KEYS`, `COMPACT`, `COMMAND`, `QUIT`)
  - [x] Full compatibility with `redis-cli` and `redis-benchmark`
- [x] **Phase 2: Multi-File Rotation & Directory Management**
  - [x] File rotation upon reaching size threshold (e.g. 64MB)
  - [x] Multiple immutable older files (`map[uint32]*DataFile`) + 1 active file
  - [x] Multi-file ordered startup recovery with tombstone replay
- [x] **Phase 2.5: High-Concurrency Write Optimizations**
  - [x] Lock elision: encoding and CRC32 outside database write mutex
  - [x] Group commit: coalesced sequential disk writes and hardware `fsync`
- [x] **Batch Write API & Redis MSET**
  - [x] Atomic `WriteBatch` API with in-memory deduplicating buffer
  - [x] Multi-key Redis `MSET` command over RESP
- [x] **Phase 3: Compaction / Merging, Hint Files & Resilience**
  - [x] Background & manual `Merge()` garbage collection of overwritten/deleted records + `COMPACT` command
  - [x] Companion `.hint` files for fast cold startups
  - [x] MIT-style randomized `SIGKILL` and deterministic failpoint crash-recovery tests (`crash_test.go`)
- [x] **Phase 4: Pluggable Storage Engine Architecture *(Implemented in [PolyKV](https://github.com/MonarchRyuzaki/polykv))***
  - [x] Abstract `Engine` interface decoupling the RESP server from underlying storage backends (`engine.Engine`, `KeyLister`, `Compactor`, `Transactional`)
  - [x] Engine selection flag: `-engine=bitcask` (`bigcat`) vs `-engine=ryudb` (`ryu-db`)
  - [x] RyuDB Engine integration: 4KB disk pages, Buffer Pool Manager, WAL, and ARIES recovery
  - [x] Redis ACID Transactions: Wired `MULTI` / `EXEC` / `DISCARD` and `BEGIN` / `COMMIT` / `ROLLBACK` to RyuDB's MVCC engine
- [ ] **Phase 5: Distributed BigCat (Consensus & High Availability)**
  - [ ] Docker containerization
  - [ ] Raft consensus & replicated state machine across multi-node clusters
  - [ ] Automated leader election, log replication, and zero-loss failover

---

## License

Licensed under the [MIT License](LICENSE) — you are free to use, copy, modify, and distribute this project as long as the copyright and permission notice are included.
