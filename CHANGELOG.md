# Changelog

Versions follow this rule: a bug or security fix increments `0.0.X`, and new functionality
or new platform support increments `0.X.0`.

## [0.4.2] - 2027-01-02

### Security
- An empty `webhook_secret=`, from an unset variable in a script for example, deployed a webhook
  that anyone could sign for, and reported it as protected. It is now refused.
- The Wasm engine is updated from wasmtime 52.0.0 to 52.0.1, which closes RUSTSEC-2026-0691,
  RUSTSEC-2026-0692 and RUSTSEC-2026-0693.

### Fixed
- A node could forget committed entries. When a follower handled an append that replaced
  older entries and a snapshot ending at the same index in one batch, the older entries past
  that index stayed in its log on disk. After a restart they came back, and the node could
  vote for a candidate that lacked what had been committed.
- After a peer's machine was down for a while, a node could take up to a minute to connect to it
  again, which kept the peer out of the cluster. Connecting now gives up after 5 seconds and
  starts over.

## [0.4.1] - 2026-12-24

### Fixed
- 0.4.0 did not build: its `Cargo.lock` named versions of two other packages that do not exist.

## [0.4.0] - 2026-12-24

Upgrade all nodes of a cluster together: a node on an older version refuses a snapshot
larger than 64 MiB. Disk formats are unchanged.

Security

- A Wasm function could grow a table without limit. Tables are host memory outside of the
  linear memory limit, and growing one costs almost no fuel. Tables now hold at most
  131,072 elements.
- Zel source could be written so that native compilation took minutes (160 KB took more than
  a minute in a release build), on every replica and on the thread that drives consensus.
  Such programs now run on the interpreter, with the same results.
- The length of a frame is no longer used to allocate memory before the data arrives.

Fixed

- A long read-only query held the state lock while it ran. The consensus thread waits for the
  same lock, so queries could stall the node and cost it its leadership.
- A snapshot over 64 MiB was dropped without a message, so a node that needed it never caught
  up. The limit is now 1 GiB, and a message that is still too large is reported.
- Connections from peers that lost power were never closed. After 64 of them, a node accepted
  no peer any more. A new connection from a peer now replaces its previous one.
- Two processes could open the same data directory and damage each other's log. The
  directory is now locked, with a file named `lock`.
- When the consensus thread ended, for example after a disk error, `serve` kept answering
  every request with an error. It now exits with the reason.
- `GET /v1/digest` could pair the digest with the index of a different state. It also
  encoded and hashed the whole state on a network thread, as deployment did with
  compilation.
- `serve` panicked on some malformed key files, accepted an empty token file, and accepted a
  `--peer` that was given twice or that named the node itself.
- `vm --memory-mib` with a huge value overflowed. It is now an error.
- "use of undeclared variable" was always reported for line 0.
- A listener that ran out of file descriptors retried in a busy loop.

Documentation

- KVM micro-VMs need an x86-64 host; the limitations section also listed AArch64. Only
  `vX.0.0` tags publish releases, not every tag.

## [0.3.1] - 2026-12-22

Security

- wasmtime 51 -> 52 and Cranelift 0.138 -> 0.139, and `postcard` now builds without its
  default `heapless-cas` feature (Zeolite only uses `to_allocvec`/`from_bytes`). `heapless`
  0.7.17 and `atomic-polyfill` leave the dependency tree, so `cargo audit` goes from 9
  unsoundness warnings (RUSTSEC-2026-0574 to 0582) plus 1 ignored advisory
  (RUSTSEC-2023-0089) to none. `.cargo/audit.toml` is removed because nothing is ignored.
  The postcard encoding, the WAL and the Raft wire format are unchanged.
- Lockfile refresh: tokio 1.55.0, regalloc2 0.15.4, smallvec 1.16.7 and other patch
  releases. 199 crates, down from 209.

## [0.3.0] - 2026-11-26

Added

- Workload inventory API on the HTTP gateway and state machine: `State::list`, `State::summary`,
  `State::counts`, `GET /v1/functions[?tenant=...]`, and `GET /v1/functions/{tenant}/{name}`
  returning per-tier metadata (memory size/SHA-256 for Zel, `has_webhook_secret` without leaking
  secrets for Wasm, architecture for micro-VMs).
- Read-only local Zel query execution (`State::query` and
  `POST /v1/functions/{tenant}/{name}/query/{function}`), evaluating functions against a cloned
  snapshot of local linear memory without mutating replicated state or incurring a Raft round-trip.
- Prometheus/OpenMetrics exposition endpoint `GET /metrics` exporting Raft term/role/log/snapshot
  gauges, deployed workload counts by tier, and node execution counters (`wasm_invocations`,
  `wasm_fuel_used`, `vm_boots`, `zel_queries`).
- Machine-readable `--json` output for `zeolite wasm` and `zeolite vm` subcommands.

Changed

- Enabled `main` push and pull request triggers in CI and Repository Guard workflows.
- Updated workspace dependencies via Dependabot PRs #6 and #7.

## [0.2.0] - 2026-11-20

Added

- Raft leadership transfer. `Raft::transfer_leadership(target)` makes the leader stop
  accepting proposals (they are redirected to the target), bring the target's log up to
  date, and then send it a new `TimeoutNow` message (wire tag 9). The target starts an
  election at once, skipping pre-vote, and wins it in the next term. A transfer that has
  not completed within one base election timeout is abandoned and the leader resumes
  normal service. `Raft::transfer_target()` reports a transfer in flight.
- `Node::transfer_leadership` and `POST /v1/leadership/transfer` with `{"to": ID}` (admin
  token required). The endpoint waits, up to `timeout_ms` (default 5000, at most 60000),
  until the node sees the target lead, and returns its id and term. A follower answers
  421 naming the leader.
- `zeolite_raft::storage::inspect`, a read-only view of a storage directory: WAL size,
  valid and torn bytes, record counts, hard state, snapshot metadata or the reason it is
  corrupt, and the exact log Raft would start from. It never creates, truncates or
  rewrites files.
- `zeolite inspect DIR [--json]`, which reports the above for a node's data directory,
  counts committed commands by kind, and replays the committed log onto the snapshot to
  print the state digest at the stored commit index. Stopped replicas at one commit index
  report the same digest as `/v1/digest`. The exit status is non-zero when a node could
  not start from the directory.
- `zeolite zel --json` prints the result or trap, gas used, backend and a SHA-256 of the
  final memory. `zeolite zel --compare` runs the call on both the interpreter and the JIT,
  each on its own memory, and exits non-zero unless they agree on all three.

Tests

- Directed protocol tests for transfer, `TimeoutNow` handling and its stale form.
- Simulation: chaos runs with random transfers on top of loss, duplication, partitions,
  crashes and compaction, with all four Raft safety properties checked throughout, plus
  scenarios for a hand-off costing exactly one term, a lagging target, and a transfer to
  an unreachable node expiring.
- Cluster tests that move leadership between real nodes, over the node API and over HTTP.
- A property test that gas metering is exact on both backends: a call given exactly the
  gas it used reproduces its outcome and memory, and one unit less runs out of gas.
- Storage inspection tests, including that inspecting a torn log leaves it byte for byte
  unchanged, and end-to-end tests of the `zel` and `inspect` subcommands.

Security

- wasmtime 48.0.8 to 48.0.10 and Cranelift 0.135.8 to 0.135.10, which fixes
  RUSTSEC-2026-0566 through RUSTSEC-2026-0573. `cargo audit` reports no vulnerabilities.
  It does report nine new unsoundness warnings (RUSTSEC-2026-0574 through
  RUSTSEC-2026-0582) for `heapless` 0.7, which arrives through `postcard`. They are left
  visible rather than suppressed.

Compatibility

- `Message` gains the `TimeoutNow` variant, so a 0.1 node cannot decode it. Upgrade every
  node before using leadership transfer. Storage formats are unchanged.

## 0.1.1

Security

- `smallvec` 1.16.4 to 1.16.5.
- `.cargo/audit.toml` records the one remaining `cargo audit` warning, RUSTSEC-2023-0089: `atomic-polyfill` is unmaintained, not vulnerable, and arrives only through wasmtime and Cranelift (`postcard` to `heapless` 0.7). `cargo audit` now reports no vulnerabilities and no warnings.

## 0.1.0

First release.

- Raft consensus with pre-vote, check-quorum and snapshot-based log compaction, a
  checksummed write-ahead log, and an encrypted transport.
- Zel, a deterministic gas-metered language with an interpreter and a Cranelift JIT.
- A virtual machine monitor on KVM and Hypervisor.framework, with a Linux 64-bit boot
  loader, a 16550 UART, and virtio-mmio block, console and entropy devices.
- A multi-tenant WebAssembly function engine with per-request instruction metering.
- A cluster node with an HTTP gateway, signed webhooks and replicated execution.
