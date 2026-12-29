# Testing & Verification Guide — RaftSim

## Automated Checks (CI & Local)

```sh
gofmt -l .
go vet ./...
go test -race -count=1 ./...
go build -o raftsim ./cmd/raftsim
./raftsim stress -seeds 200 -duration 5000
./raftsim mutations -out-dir data/mutations
```

On Windows hosts where Application Control blocks freshly compiled unsigned Go `.test.exe` binaries in `%TEMP%`, run the same suite via `.github/workflows/ci.yml` on `ubuntu-latest` (or inside a Linux container).

## Safety Invariants Checked Per Step (`sim/invariants.go`)

- Unique leader per term (`election-safety`)
- Quorum size on election (`election-quorum`)
- One vote per term and vote persistence across restarts (`one-vote-per-term`)
- Leader completeness and log matching across prefixes
- Committed-entry immutability and current-term commit rule
- Durability barrier (`persist-before-effects`)
- Linearizability of client history (`linear/check.go`)

## Mutation Campaign (18 Mutants)

Defined in `raft/types.go`: `double-vote`, `duplicate-votes`, `minority-election`, `ignore-log-freshness`, `stale-vote-response`, `no-heartbeat-reset`, `skip-prev-term`, `leave-conflicting-tail`, `truncate-on-heartbeat`, `ack-before-persist`, `forget-vote-on-restart`, `commit-without-quorum`, `commit-old-term`, `follower-commit-unmatched`, `duplicate-append-acks`, `apply-uncommitted`, `snapshot-keep-conflict`, `snapshot-drop-dedup`.
