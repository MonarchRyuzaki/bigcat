# BigCat: Memory & Allocation Optimizations

This document records the allocation profiling findings, applied optimizations (reusable buffers and struct value semantics), design tradeoffs, and exact before/after `-benchmem` measurements for Issue [#24](https://github.com/MonarchRyuzaki/bigcat/issues/24).

---

## 1. Profiling Methodology

Memory hotspots were profiled using `go test -memprofile` with `-memprofilerate=1` and inspected with `go tool pprof -alloc_objects` / `-alloc_space`:
* **Write path (`BenchmarkDB_ParallelPut`, `BenchmarkDB_WriteBatch100`):** Identified per-op `&Record{}` escapes, `writeTask`/`done` allocations, per-flush `make([]*writeTask, 0, 128)` and `make([]byte, 0, totalBytes)` buffers in `GroupCommitter`.
* **Read path (`BenchmarkDB_Get`):** Identified exactly 3 allocations (`144 B/op`): `string(key)` lookup, `DataFile.ReadAt` buffer, and `&Record{}` escape in `BinaryCodec.DecodeBytes`.
* **RESP & TCP server (`BenchmarkServer_SetOverTCP`, `internal/resp`):** Identified `strconv.Itoa` / `fmt.Fprintf` in `resp.Writer`, `ReadBytes` + `make([]byte, bulkLen+2)` + `args` slice in `resp.Reader`, `strings.ToUpper(string(cmd[0]))` in `server.go`, and `NewWriteBatch()` per `MSET`.
* **Compaction & cold startup (`BenchmarkDB_ColdStartup_WithHints`):** Identified `&Record{}` / `crc32.NewIEEE()` / `headerBuf` in `BinaryCodec.Decode`, `&HintRecord{}` in `DecodeHint`, and `db.codec.Encode` per surviving record in `stageMergedFiles`.

---

## 2. Optimizations Applied

### A. Reusable Buffers (Zero-Copy / Scratch Reuse)
1. **`GroupCommitter` ([`committer.go`](../committer.go)):**
   * Reuses `gc.batch` across `workerLoop` flushes (`clear(batch)` + `batch[:0]` so completed tasks can still be GC'd promptly).
   * Reuses `gc.writeBuf` across multi-entry `flushBatch` calls (releasing any outlier buffer larger than `2 * maxBatchBytes`).
   * **Single-entry fast path:** When `len(batch) == 1 && len(batch[0].entries) == 1`, passes `entry.encoded` directly to `storage.Write` with zero copy and zero allocation.
2. **RESP Writer ([`internal/resp/writer.go`](../internal/resp/writer.go)):**
   * Replaced `fmt.Fprintf` and `"$" + strconv.Itoa(...)` concatenations with a `[64]byte` stack/struct scratch buffer formatted via `strconv.AppendInt`, reducing `WriteBulkString` to **0 allocs/op**.
3. **RESP Reader ([`internal/resp/reader.go`](../internal/resp/reader.go)):**
   * Switched header scanning to `bufio.Reader.ReadSlice('\n')` (with `ReadBytes` fallback on `bufio.ErrBufferFull`) and direct `[]byte` integer parsing (`parseNonNegInt`).
   * Reuses `r.args`, `r.argSpans`, and `r.payloadBuf` across commands on persistent connections (capping retained `payloadBuf` at `64 KB`).
   * **Contract note:** Slices returned by `ReadCommand()` share `Reader`'s reusable buffer and remain valid until the next `ReadCommand()` call on that connection.
4. **TCP Server ([`internal/server/server.go`](../internal/server/server.go)):**
   * Replaced `strings.ToUpper(string(cmd[0]))` with `upperASCII` into a stack `[16]byte` buffer (`switch string(...)` incurs zero heap allocations).
   * Reuses one connection-scoped `bigcat.WriteBatch` via `batch.Clear()` for `MSET`.
5. **Compaction Staging ([`merge.go`](../merge.go), [`internal/record/codec.go`](../internal/record/codec.go), [`internal/record/hint.go`](../internal/record/hint.go)):**
   * Added `Codec.EncodeInto` and `HintCodec.EncodeHintInto` so `stageMergedFiles` and `mergeWriter` reuse `stageBuf` and `hintEncBuf` across all surviving records instead of allocating per record.
   * Updated `BinaryCodec.Decode` to read headers into a stack `[HeaderSize]byte` array and verify CRC32 with `crc32.Update` (eliminating per-record `headerBuf` and `crc32.NewIEEE()` heap allocations).

### B. Struct Value Semantics (`Record` & `HintRecord`)
* **Decision:** Changed [`Codec`](../internal/record/codec.go) (`Encode`, `Decode`, `DecodeBytes`) and [`HintCodec`](../internal/record/hint.go) (`EncodeHint`, `DecodeHint`) plus `NewRecord`/`NewTombstone` to pass and return `Record` and `HintRecord` **by value** instead of `*Record` / `*HintRecord`.
* **Why:** Passing or returning struct pointers across Go interface boundaries forces escape analysis to allocate the struct on the heap even when short-lived. Passing the 56-byte `Record` descriptor by value keeps it on the stack without copying the underlying `Key`/`Value` byte slices.

---

## 3. Before vs. After Benchmark Comparison

All benchmarks measured on **AMD Ryzen 5 5600H (Linux amd64)** with `-benchmem -benchtime=500ms` (`SyncOnWrite: true` default):

| Benchmark | Before (Latency / B / Allocs) | After (Latency / B / Allocs) | Memory & Timing Delta |
|---|---|---|---|
| `BenchmarkBinaryCodec_Encode-12` | `50.18 ns`, `80 B/op`, `1 allocs` | `52.61 ns`, `80 B/op`, `1 allocs` | `+2.4 ns` (value copy + `EncodeInto(nil)` wrapper) |
| `BenchmarkBinaryCodec_EncodeHint-12` | `45.34 ns`, `64 B/op`, `1 allocs` | `48.87 ns`, `64 B/op`, `1 allocs` | `+3.5 ns` (value copy + `EncodeHintInto(nil)` wrapper) |
| `BenchmarkBinaryCodec_DecodeBytes-12` | `43.76 ns`, `64 B/op`, `1 allocs` | **`33.78 ns`, `0 B/op`, `0 allocs`** | **-100% allocs, -22.8% time** |
| `BenchmarkBinaryCodec_Decode-12` | `109.2 ns`, `200 B/op`, `4 allocs` | **`96.12 ns`, `136 B/op`, `3 allocs`** | **-32% B/op, -1 alloc, -12% time** |
| `BenchmarkBinaryCodec_DecodeHint-12` | `90.63 ns`, `104 B/op`, `3 allocs` | **`79.66 ns`, `56 B/op`, `2 allocs`** | **-46% B/op, -1 alloc, -12.1% time** |
| `BenchmarkWriter_WriteBulkString-12` | `36.61 ns`, `5 B/op`, `1 allocs` | **`16.57 ns`, `0 B/op`, `0 allocs`** | **-100% allocs, 2.2x faster** |
| `BenchmarkReader_ReadCommand_Array-12` *(new Reader/iter)* | `702.4 ns`, `4,368 B/op`, `11 allocs` | `872.3 ns`, `4,560 B/op`, `12 allocs` | `+170 ns` (`+192 B/op` initializing reusable slices) |
| `BenchmarkReader_ReadCommand_Array_Reused-12` | *(replaces per-cmd allocs)* | **`93.69 ns`, `0 B/op`, `0 allocs`** | **0 allocs, ~7.5x faster on reused connection** |
| `BenchmarkServer_SetOverTCP-12` | `3.98 ms`, `1,676 B/op`, `17 allocs` | **`3.64 ms`, `327 B/op`, `6 allocs`** | **-80.5% B/op, -64.7% allocs, -8.5% time** |
| `BenchmarkDB_Put-12` | `4.18 ms`, `1,586 B/op`, `8 allocs` | **`2.91 ms`, `307 B/op`, `5 allocs`** | **-80.6% B/op, -3 allocs** *(fsync-bound)* |
| `BenchmarkDB_ParallelPut-12` | `956.4 µs`, `743 B/op`, `8 allocs` | **`889.9 µs`, `344 B/op`, `7 allocs`** | **-53.7% B/op, -1 alloc, -7% time** |
| `BenchmarkDB_Get-12` | `761.2 ns`, `144 B/op`, `3 allocs` | **`723.6 ns`, `80 B/op`, `2 allocs`** | **-44.4% B/op, -1 alloc, -4.9% time** |
| `BenchmarkDB_WriteBatch10-12` | `3.99 ms`, `4,750 B/op`, `65 allocs` | **`3.64 ms`, `2,325 B/op`, `53 allocs`** | **-51.1% B/op, -12 allocs, -8.8% time** |
| `BenchmarkDB_WriteBatch100-12` | `4.13 ms`, `35,049 B/op`, `605 allocs` | **`3.39 ms`, `21,279 B/op`, `503 allocs`** | **-39.3% B/op, -102 allocs, -17.9% time** |
| `BenchmarkDB_ColdStartup_RawScan-12` | `5.56 ms`, `21.12 MB/op`, `16,198 allocs` | `5.71 ms`, `20.86 MB/op`, `12,198 allocs` | **-4,000 allocs** (`+2.7%` within disk variance) |
| `BenchmarkDB_ColdStartup_WithHints-12` | `1.11 ms`, `1.71 MB/op`, `16,170 allocs` | **`1.08 ms`, `1.52 MB/op`, `12,171 allocs`** | **-11.2% B/op, -4,000 allocs, -2.8% time** |

### Latency Tradeoff Summary
* **Real-world paths improved in both latency and memory** (`Server_SetOverTCP`, `DB_Get`, `WriteBatch`, `DecodeBytes`, `Writer_WriteBulkString`, reused `resp.Reader`).
* **Two microbenchmark trade-offs:**
  1. `BenchmarkReader_ReadCommand_Array` constructs and discards a fresh `NewReader(...)` on every iteration, paying the cost of initializing `Reader`'s reusable slices (`+170 ns`); persistent TCP connections reuse one `Reader` and drop to **`93.69 ns/op` (`0 allocs`)**.
  2. `Encode` / `EncodeHint` add `+2.4 ns` / `+3.5 ns` when called with `nil` destination due to value-struct copying and `EncodeInto` delegation, in exchange for eliminating `~37 MB` of heap churn when `stageMergedFiles` reuses `stageBuf`.

---

## 4. Remaining Optimization Opportunities (Future Work)

1. **Zero-alloc key lookup in `DB.Get` / `DB.Delete` (`db.go`):** Removing `string(key)` conversion across `db.index.Get` (currently 1 of the 2 remaining allocs in `DB.Get`).
2. **`writeTask` pooling (`committer.go` / `db.go`):** Pooling `*writeTask` with a pre-allocated `done` channel and inline single-entry slot to eliminate per-`Put` task/slice/channel allocations.
3. **Reusable payload buffer during sequential scan (`Open` / `Merge`):** Reusing a scratch slice for reading payloads inside `BinaryCodec.Decode` when values don't outlive the scan step.
