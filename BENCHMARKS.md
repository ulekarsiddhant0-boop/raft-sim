# Benchmarks — RaftSim

> **Integrity policy:** Only measured outputs from executed runs are recorded here. Previously, RaftSim had no committed benchmark or mutation campaign outputs. Verified Linux GitHub Actions numbers from `.github/workflows/ci.yml` (`ubuntu-latest`, Go 1.24) will be recorded below once the CI run completes.

## Reproducible Commands

```sh
go build -o raftsim ./cmd/raftsim
./raftsim stress -seeds 200 -duration 5000
./raftsim mutations -out-dir data/mutations
./raftsim bench -requests 500 -concurrency 8 -value-bytes 128
# Optional etcd comparison (requires local etcd binary):
./raftsim bench -requests 1000 -concurrency 8 -value-bytes 128 -etcd /path/to/etcd
```

## Latest Measured CI Run

- **Status:** Pending execution on feature branch `feat/ci-durability-evidence` (GitHub Actions `ubuntu-latest`).
- **Metrics to record:**
  - `go test -race -count=1 ./...` pass count
  - `stress -seeds 200 -duration 5000` failures (target: 0)
  - `mutations` kill rate out of 18 + median seeds to first detection
  - 3-node loopback TCP+WAL throughput (puts/s) and leader failover recovery time (ms)
