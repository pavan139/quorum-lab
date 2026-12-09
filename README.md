# Quorum Lab

A minority leader accepts a write, then the network heals. That write must not appear in the committed history just because the minority leader accepted it. The [seed-7 history](histories/demo.json) follows this case through a replacement election, crash/restart, suffix repair, and final convergence.

`raft.Node.Propose` reports that a node accepted a command; it does not report commitment. You read the committed prefix separately through `Status` or `Applied`. A replicated control plane that coordinates model versions, routing rules, or worker assignments has to keep acceptance and commitment apart.

## Replay a partition

You need a Go 1.23+ SDK; the recorded run used Go 1.25.1. There are no external modules.

```bash
go run ./cmd/quorumlab demo --output artifacts/partition.json
go run ./cmd/quorumlab evaluate --output artifacts/scenarios.json
GOFLAGS=-p=2 GOMAXPROCS=2 go test -race ./...
go vet ./...
go build -o artifacts/quorumlab ./cmd/quorumlab
```

The binary and `go run` use the same `demo|evaluate [--output PATH]` interface. A failed scenario exits with 1; bad arguments, or a failure to encode or write the report, exit with 2. To use a specific SDK, pass its path to make: `make test GO=/path/to/real/go`.

## Protocol and persistence

```mermaid
sequenceDiagram
  participant T as Seeded transport
  participant N as Serialized Raft node
  participant S as Stable store
  participant C as Safety checker
  T->>N: Tick or message
  N->>S: Persist term vote or log before success
  S-->>N: Stored state
  N-->>T: Vote or append reply
  N->>S: Persist majority commit
  S-->>C: Full durable state
  C->>C: Check term vote prefix and history invariants
```

Elections use randomized deadlines, and voters compare logs by last term, then last index. A new leader writes a no-op in its own term, replicates in bounded batches, and commits only a current-term entry that a majority has acknowledged. A follower commits only up to the last entry that the current append request verified; a longer local log does not mean the leader verified the extra entries. Per-peer sequence numbers keep a stale failure response from undoing newer replication progress.

Each node expects a single owner that serializes all calls into it. The store persists the static three- or five-member identity, and a restart cannot replace it. `MemoryStore` is the simulator's model of storage that survives a crash. `FileStore` writes the whole state to a temporary file, syncs it, renames it, and syncs the directory. Checksums detect corruption but do not authenticate a malicious rewrite. One process owns each file, and there is no cross-process file lock.

## Code layout and results

```text
raft/node.go                   elections, append repair and commit rules
raft/store.go                  memory and checked file persistence
raft/*_test.go                 protocol and storage regressions
simulator/                     delivery schedules and safety checking
cmd/quorumlab/                 JSON command-line interface
schedules/exploration.json     exact versioned exploration manifest
histories/                     demo and measured exploration summary
raft_notes/                    persistence barriers and protocol findings
scripts/check_protocol.py      optional unified repository checks
```

The recorded exploration covers seeds 1-12 for each cluster size: 24 scenarios of 360 ticks, with partitions, 0-15% phase-specific loss, reordering, and restart. All 24 completed their expected commands, and no minority-only command committed. The [partition histories](raft_notes/partition-histories.md) record the manifest hash, 52,780 safety observations, and transport counts. A safety observation is not a unique explored state, and the saved trace holds only a prefix of the event log.

This implementation does not include membership changes, snapshots, read-index/linearizable reads, a network RPC transport, client deduplication, or external application transactions. File tests exercise sync/rename/recovery but do not emulate power loss. Log, message, command, and tick budgets fail with an explicit error rather than silently dropping state. The [persistence and commit rules](raft_notes/persistence-and-commit.md) define those limits; [protocol regressions](raft_notes/protocol-regressions.md) describe the failures the tests guard against.
