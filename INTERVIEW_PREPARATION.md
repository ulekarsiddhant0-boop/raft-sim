# Interview Preparation & Personal Mastery Guide — RaftSim

## 30-Second Pitch
> "I built a zero-dependency Raft key-value store in Go where the exact same pure effect-driven state machine runs under a FoundationDB-style deterministic fault simulator and across real TCP + CRC32 WAL processes. Every simulated run checks step-by-step safety invariants and linearizability via my own Wing–Gong–Lowe checker, shrinks failing schedules via delta debugging, and validates the verifier itself with 18 injected Raft bugs."

## Core Algorithms & Source Files You Must Own Cold
1. **Raft Figure 8 commit rule** (`raft/replication.go:advanceCommit`): Why a leader may *never* commit an entry from a previous term purely by counting replicas (it commits a current-term no-op upon election).
2. **Term-aware conflict hint backtracking** (`raft/replication.go:conflictHint`): Skipping an entire conflicting term in one RPC round-trip instead of decrementing `nextIndex` by 1.
3. **Persistence barrier** (`raft/node.go:Step` & `Advance`): Why acknowledging a vote or append before `fsync` breaks Election Safety / Durability under crash-restart.
4. **Wing–Gong–Lowe linearizability** (`linear/check.go`): Why checking arbitrary concurrent KV histories is NP-complete, how per-key partitioning exploits P-compositionality, and why memoizing `(selected-bitset, cell)` makes real histories fast.
5. **Delta-debugging shrinking** (`sim/schedule.go`): How removing fault actions while preserving the failure class turns a 200-step trace into a minimal reproducer.

## Likely Tough Interview Questions
- **Q:** What happens if a leader accepts `Put(x, "a")` with `ID=7`, crashes before replying, client retries `Put(x, "b")` with `ID=7`?  
  **A:** Caught by `resultHashes[7]` SHA-256 check → leader rejects with `ErrCommandConflict` instead of silently returning the old reply.
- **Q:** How does physical WAL compaction stay crash-safe?  
  **A:** Write complete snapshot+tail frame to `.compact`, `Sync()`, close, atomic `Rename()`, reopen, sync directory. Crash before rename preserves old WAL; crash after rename recovers compacted WAL.
- **Q:** What breaks linearizability if a leader serves `Get` directly from local state without going through the log?  
  **A:** A partitioned stale leader can return old values after a new leader committed writes. RaftSim routes all ops through the log (alternative: ReadIndex / leader lease).
- **Q:** What are the remaining production gaps?  
  **A:** Dynamic membership (joint consensus), chunked `InstallSnapshot` transfer, bounded session/dedup eviction, group-committed WAL `fsync`, and mTLS authentication.

## Hands-On Exercises to Do Yourself
1. Run `./raftsim mutations -out-dir data/mutations` and open `commit-old-term.min.json` — trace the Figure 8 failure step by step on paper.
2. Add a `ReadIndex` fast-read path on a scratch branch and prove under `sim` whether it stays linearizable during partitions.
3. Measure `real/wal.go` throughput with batched `fsync` (group commit) vs per-`Step` `fsync`.
