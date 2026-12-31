# Nyala

Durable, ordered, leased job execution on a store that offers compare-and-swap.

Nyala is for the case where the only durable place to keep work is a mounted
filesystem with atomic replace — a registry document store — and the work must
still survive a crash of every participant.

![A male nyala in Maputo National Park, Mozambique](https://upload.wikimedia.org/wikipedia/commons/thumb/1/17/Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg/960px-Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg)

*A male nyala (Tragelaphus angasii) in Maputo National Park, Mozambique; the nyala is a shy, spiral-horned antelope of dense thickets and riverine bush in south-eastern Africa. Photograph: Charles J. Sharp, CC BY-SA 4.0, via [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg).*

```go
store := nyala.NewMemory() // in-process tests only; not durable
// On Linux over a mounted Sassaby store with its control socket:
// store, err := nyala.OpenSassaby("/mounted/root",
//     nyala.WithControlSocket("/run/user/1000/sassaby.sock"))
q := nyala.New(store, nyala.WithTTL(time.Minute), nyala.WithMaxAttempts(5))

job, err := q.Enqueue(ctx, "issue:owner/project#4979", nyala.Job{
    Kind:           "announce-transition",
    Payload:        payload,
    IdempotencyKey: "run-1:visit-2:pull-request->pull-request-reviewed",
})

claimed, err := q.Claim(ctx, "issue:owner/project#4979", "worker-1")  // ErrNoJob when nothing is due
// ... run the handler ...
err = q.Ack(ctx, "issue:owner/project#4979", claimed, "worker-1")     // ErrLeaseLost if superseded
```

## What it guarantees

- **At-least-once.** A job may run twice; handlers must be idempotent on
  `IdempotencyKey`. Exactly-once is a non-goal.
- **Order within a partition, parallelism across partitions.** Only the head of a
  partition is claimable.
- **Claims are leases.** `leaseUntil` is the only liveness rule: expiry, not a
  nack, is what makes an interrupted job claimable again.
- **Acks are fenced.** An ack is accepted only from the worker the partition
  still records as the claim's owner; once another worker has re-claimed the
  job, the superseded ack is refused.
- **Transitions are atomic.** Enqueue (including a delayed enqueue), claim, ack,
  retry/dead-letter, release, requeue and dead-letter discard use one Sassaby
  `transact` batch with version preconditions, so a crash or conflict cannot
  leave an orphan item, stale item, phantom lease, burned attempt or duplicate
  dead letter.
- **Drained means empty.** `headSeq == nextSeq` and no unexpired claim — not
  "the worker finished a pass".

The full contract, rule by rule, is **[SEMANTICS.md](SEMANTICS.md)**; each rule
names the test that pins it.

## Status

All five milestones are complete (`M0`–`M4`). **M0 — the store.** A
compare-and-swap store over JSONL documents and one version-checked atomic
transaction batch. **M1 — the queue.** `Enqueue`, `EnqueueAfter`, `Claim`, `Ack`,
`Retry`, `Release`, `Requeue`, `Discard`, `Peek` and `Status` over the store,
with per-partition ordering, leased claims, fenced acks, exponential backoff
and an append-only dead-letter table. All fourteen queue rules (`Q1`–`Q14`) are
named in [SEMANTICS.md](SEMANTICS.md); `Q7` is the bounded-drain rule (a drained
partition's documents do not grow with throughput), not "nothing remains".
`Q13` makes dead-letter writes append-only tombstones, and `Q14` discards a
dead letter without requeueing it. A mounted-store backend (`OpenSassaby`) ships
behind a mount guard.

**M2 — the worker.** `Worker`, `Registry`, `LoadRegistry`, `ExecRunner` and
`FatalExitCode`: a drain loop, concurrency, graceful shutdown, redelivery in
place and declared handlers. `nyala work` runs it and watches its handlers file
for changes. W1–W5 are pinned by tests.

**M3 — the CLI.** `nyala enqueue | peek | status --json | work | dlq retry | dlq
discard`, with `install.sh` building `bin/nyala`. `status --json` is the
supervisor surface; a dead-lettered job can be inspected and requeued or
discarded without touching the store by hand.

**M4 — the first consumer** shipped on 2026-12-12 in another repository. This
repository also carries an enabled board transition hook,
`.agents/board/enqueue-transition.sh`, which enqueues one job per enabled
transition.

## Design notes

- The **dead-letter table lives in the store** — an append-only JSONL document
  under `deadletter/<escaped-partition>/@state`. Each dead letter is one
  `DeadLetterItem` record; requeue and discard append
  `{requeued|discarded,id,seq}` tombstones instead of rewriting the table.
  Legacy aggregate `{items,version}` documents remain readable. `DeadLetters`
  and `peek --dlq` return only currently present entries, so tombstoned entries
  disappear. Completed work does not keep history: an ack removes the item
  document, and the worker keeps no local copy.
- **No append log is required for correctness.** Ordering comes from `headSeq` in
  a compared-and-swapped document, so a history append is telemetry that may be
  rotated or dropped.
- **No lease renewal in this version.** Renewal adds a heartbeat and a class of
  "renewed too late" bugs; the price is redelivery, which the contract already
  allows.
- **Handlers are declared, not supplied.** A job's `kind` selects a registered
  program and execution timeout; a payload can never name an executable. The
  claim lease is the queue's `WithTTL` (or `work --ttl`), not the handler's
  `ttlSeconds`.

## Configuration files

Nyala has no user-level configuration file; queue stores, Sassaby sockets, and handler files are supplied through flags or environment (`NYALA_STORE_ROOT`, `SASSABY_SOCKET`, `--handlers`). Following the Antelope user-configuration convention, any future Nyala user configuration must live under `$XDG_CONFIG_HOME/nyala/` (default `~/.config/nyala/`), with `config.json` as the primary file.

## The mounted store's rules

Queue writes require a transaction-capable store:

- a document is a **JSONL file named `@…`**; a plain name is refused with `EINVAL`;
- **creating** a document is an exclusive open of the plain path; a write names the version it read (`<path>=<version>`);
- a document's **directory is created on first write**, because a partition's directory cannot pre-exist its partition;
- **atomic transitions** use the Sassaby control socket (`--sassaby-socket` or
  `$SASSABY_SOCKET`), which must be the socket of the daemon serving the mounted
  store. Every `nyala` CLI subcommand requires both a store root and a control
  socket and refuses to open the queue without one rather than falling back to
  non-atomic writes. The library `OpenSassaby` without a socket returns a
  non-transactional `Store` that is usable for direct store operations only;
  queue operations on it fail with `ErrTransactionUnsupported`. The socket path
  must be a clean absolute path, and the store root must resolve under one of
  the daemon's reported roots or opening fails with `ErrNotMounted`.

`./install.sh && bash tests/smoke.sh` exercises `@`-prefixed documents,
directory-on-first-write, enqueue, a declared handler, the dead letter, CLI
requeue and discard, and orphan repair against a real store and its Sassaby
control socket. It does not assert the plain-name `EINVAL` refusal or the
non-transactional exclusive-create path. Set `NYALA_STORE_ROOT` to a disposable
mounted store and `SASSABY_SOCKET` to the daemon socket. The script deletes the
store root on exit, so it must never name a live queue.

### Repairing legacy queues

Older releases could leave an orphan item at or past `nextSeq` (which blocks
future enqueues for that partition) or stale item documents below `headSeq`.
`nyala repair` inspects these without changing the store:

```bash
nyala repair --store-root /mounted/root/_queue --partition board --json
nyala repair --store-root /mounted/root/_queue --partition board --apply
```

It removes only out-of-range item documents: items at or past `nextSeq` and
stale items below `headSeq`. Unsafe findings — missing in-range items, malformed
items, malformed partition state, or an absent partition state that still has
item documents — are reported in `RepairReport.Refused` and `Actions`; the
library `Queue.Repair` returns a nil error for refusals, while the `nyala
repair` CLI exits with a wrapped `ErrCorrupt` when any finding is refused. If a
partition has any unsafe finding, no deletions are planned or applied for that
partition. With `--apply`, deletions are individual store `Remove` calls, not
one Sassaby transaction. An absent empty partition has nothing to refuse.

## Building

```
./install.sh          # bin/nyala
make check            # headers, gofmt, vet, race tests
```

```
nyala enqueue --store-root /mounted/_queue --partition issue:o/p#1 --kind announce --payload job.json
nyala status  --store-root /mounted/_queue --json
nyala work    --store-root /mounted/_queue --handlers handlers.json --once
nyala work    --store-root /mounted/_queue --handlers handlers.json --handlers-refresh 1s
nyala dlq retry --store-root /mounted/_queue --partition issue:o/p#1 --seq 3
nyala dlq discard --store-root /mounted/_queue --partition issue:o/p#1 --seq 4
nyala repair  --store-root /mounted/_queue --json
```

`--store-root` defaults to `$NYALA_STORE_ROOT` and `--sassaby-socket` to
`$SASSABY_SOCKET`; both are required by every CLI subcommand (the control socket
because every queue operation is transactional). The socket path is the daemon's
`--control-socket` path; Nyala maps its store root to the Sassaby-relative prefix
using the daemon's reported roots.

The handlers file is a JSON array of
`{"kind": …, "program": …, "args": […], "ttlSeconds": …, "env": ["KEY=value"]}`.
A handler receives the payload on standard input and the job identity in
`NYALA_JOB_ID`, `NYALA_PARTITION`, `NYALA_KIND`, `NYALA_ATTEMPT` and
`NYALA_IDEMPOTENCY_KEY`; exit status `2` is fatal. `ttlSeconds` bounds the
handler's execution timeout (the worker stops the process at that deadline); the
claim lease is the queue TTL (`--ttl` or `WithTTL`), and the handler TTL falls
back to the queue TTL when omitted. Attempts before dead-lettering come from the
queue's `--max-attempts` / `WithMaxAttempts` (default `5`); the handler object's
optional `maxAttempts` field is currently accepted but not applied.

While `nyala work` runs, it polls the handlers file every `--handlers-refresh`
(default `1s`; `0` disables monitoring; negative values are refused). A changed
file is reloaded only after the complete new document parses; a malformed
rewrite is logged and refused while the previous registry remains active. Atomic
renames of the handlers file are seen on the next poll.

### Command reference

| Command | Flags and behavior |
|---|---|
| `nyala enqueue` | Required `--partition`, `--kind`; optional `--payload FILE\|-` (valid JSON; empty when omitted), `--idempotency-key`, `--available-in DURATION`, `--max-attempts N`. Prints JSON `{partition,seq,id}`. `--available-in` delays the whole partition until `now+delay`, because a partition is ordered and a later job cannot overtake the head. |
| `nyala peek` | Required `--partition`; optional `--dlq` and `--json`. Without `--dlq`, lists pending jobs (seq, kind, attempts, id); with `--dlq`, lists live dead letters (seq, kind, reason, attempts, last error) in stored order. |
| `nyala status` | Optional `--partition` and `--json`. Without `--partition`, reports every partition. JSON fields: `partition`, `depth`, `inflight`, `leasesExpiring`, `availableAt`, `oldestEnqueuedAt`, `deadLetter`. |
| `nyala work` | Required `--handlers`; optional `--handlers-refresh` (default `1s`), `--concurrency` (default `1`), `--partitions` (comma-separated; default all), `--owner` (default `host:pid`), `--ttl` (default handler TTL, then queue TTL), and `--once`. `--once` runs one `Worker.Drain` pass, which claims at most one job per partition per pass, prints `{Claimed,Settled,Failed}`, and exits. |
| `nyala dlq retry` | Required `--partition`, `--seq`. Moves that dead letter to the partition tail with a new sequence/id and a fresh attempt budget, and appends a requeue tombstone in one transaction. Unknown or already-tombstoned entries fail with `ErrNoJob`. |
| `nyala dlq discard` | Required `--partition`, `--seq`. Appends a version-checked discard tombstone without creating queue work or moving `headSeq`/`nextSeq`. Unknown or already-tombstoned entries fail with `ErrNoJob`. |
| `nyala repair` | Optional `--partition`, `--json`, `--apply` (default inspect-only). Reports actions; `--apply` deletes only unreachable items when the partition has no unsafe findings. Exits non-zero with wrapped `ErrCorrupt` when any finding is refused. |

### Go library

`nyala.New(store, options...)` defaults to TTL `1m`, max attempts `5`, base
backoff `1s`, maximum backoff `1m`, and `50` compare-and-swap retries; configure
with `WithTTL`, `WithMaxAttempts`, `WithBackoff`, `WithRetries` and `WithClock`.
The queue methods are `Enqueue`, `EnqueueAfter`, `Claim`, `Ack`, `Retry`,
`Release` (immediate claim release with no backoff; the attempt still counts),
`Requeue`, `Discard`, `Peek`, `Status`, `DeadLetters`, `Partitions`, `Repair`
and `TTL`. `Worker` exposes `Run`, `Drain`, `WatchHandlers` and `SetRegistry`.
Partitions must match `^[A-Za-z0-9._:@#%/\-]+$` and cannot contain `..`; `/` is
escaped as `%2F` in store paths. Sentinel errors are `ErrLeaseLost`,
`ErrCorrupt`, `ErrContended`, `ErrBadPartition`, `ErrNoKind`, `ErrStale`,
`ErrNoJob`, `ErrDocumentAbsent`, `ErrTransactionUnsupported` and
`ErrNotMounted`.

## Licence

MIT. See [LICENSE](LICENSE).

## About ĀYŌDÈ

ĀYŌDÈ is a public benefit corporation dedicated to advancing youth through
opportunities in digital education. As part of that public mission, we develop our
internal tooling in the open and release it under the [MIT License](LICENSE), so
that what we build for our own programs can be inspected, reused and improved by
anyone.

This project is one of the components we have chosen to release; our educational
platform and client applications are proprietary. Learn more at
[ayode.institute](https://ayode.institute).
