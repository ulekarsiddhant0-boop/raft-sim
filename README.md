# RaftSim

RaftSim is a replicated key-value log and a deterministic verification suite. The same Raft state machine runs under a virtual clock and in independent TCP processes with durable write-ahead logs.

## Run it

Requires Go 1.24 or later. The simulator, checker, and Raft runtime use the Go standard library. The optional calibration requires an etcd executable.

```sh
go build -o raftsim ./cmd/raftsim
go test ./...
go vet ./...
./raftsim sim -seed 42 -out data/seed-42.json
./raftsim replay -in data/seed-42.json
./raftsim stress -seeds 1000 -duration 5000
./raftsim mutations -out-dir data/mutations
./raftsim replay -in data/mutations/double-vote.min.json
```

On Windows, use `go build -o raftsim.exe ./cmd/raftsim` and invoke `./raftsim.exe`. Run `raftsim <command> -h` for flags.

To run a live cluster, start these commands in separate terminals from the same directory. Each member keeps a separate WAL.

```sh
./raftsim node -id 1 -peers 1=127.0.0.1:9101,2=127.0.0.1:9102,3=127.0.0.1:9103
./raftsim node -id 2 -peers 1=127.0.0.1:9101,2=127.0.0.1:9102,3=127.0.0.1:9103
./raftsim node -id 3 -peers 1=127.0.0.1:9101,2=127.0.0.1:9102,3=127.0.0.1:9103
```

```sh
./raftsim client -op status
./raftsim client -op put -key greeting -value hello
./raftsim client -op get -key greeting
./raftsim client -op cas -key greeting -expected-found -expected hello -value updated
./raftsim client -op delete -key greeting
```

Reads, writes, deletes, and compare-and-swap all go through the replicated log. CAS with `-expected-found` compares against an existing value. Without that flag, CAS succeeds only when the key is absent. The result distinguishes an empty value from a missing key. The client reuses its command ID while retrying. When retrying a previous command in a new invocation, pass the original ID and the same operation to `-id`.

## Design

| Package | Responsibility |
|---|---|
| `raft` | Pure state machine for voting, replication, commit and application, compaction, and snapshot installation. Its inputs and effects have no wall-clock or I/O dependency. |
| `sim` | Single-threaded event queue, virtual time, seeded link and timer delays, simulated storage, safety invariants, replay, and fault-schedule minimization. |
| `linear` | Wing–Gong–Lowe graph search for KV histories, with per-key partitioning, memoized failed states, and a witness for accepted histories. |
| `real` | TCP transport, wall-clock timers, CRC-framed WAL with fsync and torn-tail recovery, and a three-node benchmark. |
| `etcdbench` | Optional three-member etcd calibration on the same machine. |

The runtime delivers an event to `raft.Node.Step` and interprets its effects. When a term, vote, log, or snapshot changes, the core emits a persistence effect. The runtime calls `Advance` only after a successful save. That releases messages and client replies that depend on the newly durable state. An ordinary crash loses volatile commit indices and starts from the durable snapshot, log, and vote. A new leader commits a current-term no-op to recover any remaining committed prefix.

The simulator orders equal-time events by insertion order. It derives timer and link delays from the seed and local counters. The replay digest includes configuration, executed events, state changes, and the terminal result. The simulator can drop, duplicate, or delay specific RPCs, partition directed or bidirectional links, and crash or restart any node. Storage faults model a truncated record, a write lost before fsync returns, and a device falsely acknowledging an fsync. The last fault deliberately violates Raft's durability assumption and can produce an invariant failure.

Step checks cover unique leadership, elections, vote freshness, matching log prefixes, committed entry preservation, current-term quorum commit, application order, snapshots, and persistence ordering. Each run also checks its client history against the sequential KV specification. Pending invocations may be completed or discarded by the checker when determining whether a history is linearizable. The checks and finite campaigns provide evidence about executions that were tested.

## Replay and mutation testing

Pass `-schedule actions.json` to `sim` to run a custom action array. Each action specifies `at_ms` and `kind`. For example, this one-node schedule puts a value at 500 ms and checks whether the operation completed by 1,000 ms.

```json
[
  {"at_ms": 500, "kind": "propose", "retry": true,
   "command": {"id": 1, "input": {"kind": "put", "key": "greeting", "value": "hello"}}},
  {"at_ms": 1000, "kind": "require-complete", "command": {"id": 1}}
]
```

```sh
./raftsim sim -nodes 1 -duration 1500 -schedule actions.json -out data/custom.json
./raftsim replay -in data/custom.json -trace -full
```

`-trace` includes virtual events without changing the replay digest. `-full` includes the client history. Add `-check-liveness` to `sim` or `stress` to check progress after all members are up, links are connected, and pending faults have cleared for a window based on the configured timeouts and delays. The [action definitions](sim/types.go) list the available faults and explicit progress checks.

`mutations` runs the same seeded corpus against the healthy implementation first, then enables each bug independently. The corpus combines generated workloads with directed schedules for vote races, stale replies, conflicting tails, delayed heartbeats, duplicate packets, crash recovery, and snapshots. The report includes the kill rate, the first failing seed per mutant, and the median number of seeds to first detection among killed mutants.

Every failure found by the mutation campaign is replayed and checked for digest equality. With `-out-dir`, the command also writes the original and reduced schedules. `stress` stops on the first healthy failure and writes both schedules automatically. For any saved failure, run `raftsim shrink -in original.json -out reduced.json` to remove actions while preserving the same failure class. Replay files contain the seed, complete action schedule, and digest.

## Benchmarks

```sh
./raftsim bench -requests 1000 -concurrency 8 -value-bytes 128
./raftsim bench -requests 1000 -concurrency 8 -value-bytes 128 -etcd /path/to/etcd
```

The real benchmark measures successful puts per second and elapsed time from stopping the leader until a surviving member completes a write. The etcd calibration uses the same request count, concurrency, payload size, heartbeat period, loopback networking, and data directory parent. The implementations have different client protocols and election randomization. Use `-data-dir` to place both workloads on the same volume.

The simulation benchmark reports virtual cluster-hours divided by wall-clock seconds across fixed seed ranges. A cluster-hour measures one hour of virtual time for the entire cluster.

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — pure core / runtime shell design, persistence barrier, WAL compaction, WGL checker
- [TESTING.md](TESTING.md) — step invariants, CI workflow, and 18-mutant campaign
- [BENCHMARKS.md](BENCHMARKS.md) — reproducible benchmark methodology & CI results
- [ENGINEERING_DECISIONS.md](ENGINEERING_DECISIONS.md) — trade-offs (zero deps, WGL vs Porcupine, WAL compaction, input-hash dedup)
- [INTERVIEW_PREPARATION.md](INTERVIEW_PREPARATION.md) — personal mastery guide & likely systems interview questions

Live mode uses fixed membership and plaintext TCP intended for local testing. Snapshots atomically compact the physical WAL file (`real/wal.go`) and retain SHA-256 input hashes (`Snapshot.ResultHashes`) so reusing a command ID with a different payload is rejected with `ErrCommandConflict`. TCP messages and WAL records each have a 64 MiB encoded size limit. Long-running deployments would need dynamic membership (joint consensus), chunked snapshots, bounded client sessions, and authenticated transport.

## References

- Diego Ongaro and John Ousterhout, [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf).
- Gavin Lowe, [Testing for Linearizability](https://www.cs.ox.ac.uk/people/gavin.lowe/LinearizabiltyTesting/paper.pdf).
- etcd documentation, [HTTP gateway](https://etcd.io/docs/v3.6/dev-guide/api_grpc_gateway/) and [performance measurements](https://etcd.io/docs/v3.6/op-guide/performance/).
