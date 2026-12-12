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

### Notes

- Worker rules W1–W4 are written down and not yet implemented; each names the test
  that will pin it.
