# Benchmarks — RaftSim

## Verified Linux GitHub Actions Run (`ubuntu-latest`, Go 1.24)

- **Workflow run:** [`52563910319`](https://github.com/ulekarsiddhant0-boop/raft-sim/actions/runs/52563910319) on branch `feat/ci-durability-evidence`
- **Race test suite:** `go test -race -count=1 ./...` — all 6 packages passed (`cmd/raftsim`, `etcdbench`, `linear`, `raft`, `real`, `sim`).

### Deterministic Stress Campaign (`./raftsim stress -seeds 200 -duration 5000`)

| Metric | Measured Value |
|---|---:|
| Seeds | 200 |
| Virtual events executed | 297,321 |
| Completed client operations | 8,000 |
| Safety / linearizability failures | **0** |
| Wall-clock duration | 1.75 s |
| Throughput | 0.159 cluster-hours / wall-second |

### 18-Mutant Verification Campaign (`./raftsim mutations -out-dir data/mutations`)

| Metric | Measured Value |
|---|---:|
| Mutants killed | **18 / 18** (`killed_fraction = 1.0`) |
| Median seeds to first detection | **2** |
| Artifact | `mutation-report` (uploaded by CI) |

### 3-Node Loopback TCP + CRC32 WAL Benchmark (`./raftsim bench -requests 500 -concurrency 8 -value-bytes 128`)

| Metric | Measured Value |
|---|---:|
| Requests | 500 |
| Concurrency | 8 |
| Value size | 128 bytes |
| Wall duration | 0.145 s |
| Throughput | **3,459.67 ops/s** |
| Leader failover recovery | **287.14 ms** |

*Note: Measured on a shared GitHub Actions `ubuntu-latest` runner over loopback TCP with durable `FileWAL` `fsync` per `Step`. Run with `-etcd /path/to/etcd` locally for same-host etcd calibration.*

## Reproducible Commands

```sh
go build -o raftsim ./cmd/raftsim
./raftsim stress -seeds 200 -duration 5000
./raftsim mutations -out-dir data/mutations
./raftsim bench -requests 500 -concurrency 8 -value-bytes 128
```
