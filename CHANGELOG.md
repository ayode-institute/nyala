# Changelog

All notable changes. Pre-1.0, the contract may change in a minor release; a change
to a rule in SEMANTICS.md is always recorded here.

## Unreleased

### Added

- **M0 — the contract and the store surface.** `SEMANTICS.md` with the store
  rules S1–S6, the document types (`Partition`, `Job`, `Lease`, `DeadLetter`), the
  `Store` interface, and an in-memory store with genuine compare-and-swap
  (`ErrStale` on a spent version, one winner under concurrency).

### Added — M1, the queue

- `Queue` with `Enqueue`, `Claim`, `Ack`, `Retry`, `Peek`, `Status`,
  `DeadLetters` and `Partitions`, over any `Store`.
- Per-partition ordering: only the head is claimable (`Q1`).
- Leased claims whose expiry is the only liveness rule (`Q2`), with attempts
  counted at claim so a job that kills its worker reaches the dead letter rather
  than circulating (`Q3`).
- Fenced acks: a superseded worker's ack is refused with `ErrLeaseLost` (`Q4`).
- Exponential backoff on a retryable nack, keeping the job's position (`Q5`), and
  a dead-letter document carrying reason, attempts and last error (`Q6`).
- Bounded drain: settled jobs remove their documents, so a partition does not grow
  with throughput (`Q7`), and an enqueue is durable before it returns (`Q8`).
- `OpenSassaby` — a mounted-store backend whose compare-and-swap is the
  filesystem's, refused with `ErrNotMounted` when the root is not a FUSE mount.

### Added — M2, the worker

- `Worker` with a drain loop, concurrency, and an idle tick that is a normal
  state rather than an error (`W1`).
- Redelivery in place after a claim is left unsettled and its lease lapses (`W2`).
- Graceful shutdown: a cancelled run releases its claims immediately instead of
  leaving them under a lease until the deadline (`W3`), and `Queue.Release` is the
  operation it uses.
- Declared handlers: a `Registry` of `kind -> program + args + TTL`, loaded from
  JSON for the CLI; a payload can never name an executable, and an undeclared kind
  is dead-lettered with that reason (`W4`).
- `ExecRunner`: the payload on stdin, the job identity in the environment, the
  process's exit status deciding retry (`2` is the fatal convention).

### Added — a live smoke test

- `tests/smoke.sh`: enqueue, a declared handler settling a job, an undeclared kind
  reaching the dead letter, and a CLI requeue, all against a real mounted store in
  a store root of its own. The three defects the in-memory store could not reveal
  (the `@` document prefix, exclusive create, directory-on-first-write) are what
  it exists to catch.

### Added — M3, the CLI

- `nyala enqueue | peek | status | work | dlq retry`, `--store-root` or
  `$NYALA_STORE_ROOT`, `status --json` for a supervisor, and `dlq retry` as the
  operator's recovery path.
- `Queue.EnqueueAfter` for a delayed partition, and `Queue.Requeue` to move a
  dead-lettered job back to the tail with a fresh attempt budget.
- `install.sh` and `make install` build `bin/nyala`.
