# Engineering Decisions — RaftSim

## 1. Zero external dependencies (`go.mod`)
Choosing Go standard library only eliminates supply-chain churn and forces deep understanding of CRC32 WAL framing, TCP RPC framing, Wing–Gong–Lowe linearizability search, and discrete-event simulation.

## 2. Effect-driven `Step`/`Advance` persistence barrier
Rather than injecting `Disk` and `Network` interfaces directly into `raft.Node` (which invites subtle bugs where replies escape before `fsync`), `Step` returns *only* `[Persist]` whenever durable state changes. The runtime must persist and call `Advance()` to release dependent effects.

## 3. Custom Wing–Gong–Lowe checker vs Porcupine
Both implement P-compositional search over concurrent histories. Implementing Wing–Gong–Lowe directly (~350 LOC in `linear/check.go`) keeps zero external dependencies, supports pending invocations cleanly, emits explicit witnesses, and is cross-checked against exhaustive enumeration in `linear/check_test.go`.

## 4. Atomic snapshot-rewrite WAL compaction vs segmented logs
A full production engine (e.g., etcd/Raft WAL) uses fixed-size preallocated segments for amortized write latency and sequential reclamation. RaftSim uses atomic `<path>.compact` write → `Sync()` → close → `Rename()` → dir `Sync()` on snapshot advance: ~50 LOC, crash-safe on POSIX and Windows, immediately bounds physical WAL size after logical compaction.

## 5. Input-hash checking on command ID deduplication
Deduplicating strictly by `command.ID` silently returns stale outputs if a buggy client reuses an ID with a different operation. Storing SHA-256 input hashes in `Snapshot.ResultHashes` (`omitempty`) preserves wire backward compatibility while rejecting payload mismatches with `ErrCommandConflict`.
