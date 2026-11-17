# AGENTS.md

Educational Raft consensus implementation in Go (parts 1–2 done: leader election, log replication; part 3 KV store and part 4 CAS/lock are planned — see roadmap in `README.md`).

## Commands

- `make build` — build binary to `./bin/raft-node` (also runs `go mod tidy` via the `deps` target)
- `make run ARGS="--id=node1 --port=8001 --peers=http://localhost:8002,http://localhost:8003"` — run one node. Flags MUST go through `ARGS="..."`; passing them directly to `make run` breaks Make.
- `make lint` — `go vet ./...` (the only check; there are no tests — verifying means `go vet ./...` + `go build ./...`)
- `--peers` must list only the *other* nodes' URLs, never self; strict `http(s)://host:port` format.

## Architecture

Single binary `cmd/raft-node` → `internal/app.Run` wires everything. Layers under `internal/`:

- `core` — the Raft algorithm itself. **Directory is `internal/core` but the package is `package node`** (README calls it `internal/node` — stale).
- `entity` — node state (`term`, `votedFor`, role) guarded by `State.Mu`; `dto` — JSON wire types; `client` — outbound RPC over HTTP (400 ms timeout); `controller` — Gin HTTP handlers; `server` — Gin router/middleware; `config`, `logging` (zerolog), `app`.

Concurrency model: `RaftNode.Run` is a single event-loop goroutine (timer/ticker/RPC-result channels) with per-RPC worker goroutines. All state mutation happens under `State.Mu` — keep it that way when editing.

All state is in-memory only; nothing is persisted across restarts (known limitation, deliberate).

Timing truth is the code, not the README: election timeout 5–10 s, heartbeat interval 500 ms (`internal/core/node.go`). README's 500–1000 ms / 100 ms figures are outdated.

## Conventions

- README, docs, and commit messages are in Russian — follow that.
- Commits: `feature/<part>: <description>`; branches `feat/<part>`; work lands via PR merges.
- Module path: `github.com/Vovadinamik8913/raft`; Go 1.26.4.
- New features (KV, lock) are expected as new `internal/` packages, following the existing layer split.
