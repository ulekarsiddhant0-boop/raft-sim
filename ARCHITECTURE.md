# Architecture — RaftSim

RaftSim enforces a strict **pure core / imperative shell** boundary so the exact same consensus state machine executes both inside a single-threaded deterministic simulator and across independent TCP processes with durable write-ahead logs.

```mermaid
flowchart LR
    subgraph Shell["Runtime Shell (Interchangeable)"]
        SIM["sim/ (Virtual clock, fault links, simulated disk)"]
        REAL["real/ (TCP transport, wall-clock timers, FileWAL)"]
    end

    CORE["raft.Node (Pure effect-driven state machine)"]
    LIN["linear/check.go (Wing-Gong-Lowe Checker)"]

    Shell -->|"Step(Event)"| CORE
    CORE -->|"[Persist]"| Shell
    Shell -->|"fsync complete -> Advance()"| CORE
    CORE -->|"[Send, Reply, Reject, ResetTimers]"| Shell
    SIM -->|"Client history"| LIN
```

## Key Invariants & Boundaries

1. **Persistence barrier (`Step` / `Advance`):** Calling `Step` when term, vote, log, or snapshot mutates returns *only* `[Effect{Kind: Persist}]`. Outbound RPCs and client replies remain queued inside `n.pending` until the runtime finishes durability (`fsync` or simulated disk write) and invokes `Advance()`. Calling `Step` before `Advance()` panics immediately.
2. **Idempotent command deduplication with input hashing:** `raft/node.go` stores both `results[command.ID]` and `resultHashes[command.ID]` (SHA-256 of JSON-encoded `linear.Input`) inside snapshots. Exact retries replay the original output; reusing a command ID with a different payload is rejected with `Conflict: true` (`real.ErrCommandConflict`).
3. **Physical WAL compaction (`real/wal.go`):** When `Save` advances `Snapshot.Index`, `compactFile` writes a single self-contained CRC32-framed snapshot + tail record to `<path>.compact`, calls `Sync()`, closes the old descriptor, atomically renames over the live WAL, reopens, and syncs the parent directory.
4. **Wing–Gong–Lowe linearizability checker (`linear/check.go`):** Partitions operations by key (P-compositionality), handles pending invocations as optionally linearized or unlinearized, memoizes failed `(selected-bitset, cell)` states, and emits a linearization witness for valid histories.
5. **Mutation testing & delta-debugging shrinking:** `cmd/raftsim/mutations.go` injects 18 named Raft protocol bugs (vote races, Figure 8 old-term commit, follower commit ceiling, ack-before-persist, snapshot dedup drop, etc.) and verifies both kill rate and deterministic replay digest equality. `sim.Shrink` removes schedule actions while preserving the same failure class.
