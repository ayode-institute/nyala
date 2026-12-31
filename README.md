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
- **Transitions are atomic.** Enqueue, claim, ack, retry/dead-letter, release and
  requeue use one Sassaby `transact` batch with version preconditions, so a
  crash or conflict cannot leave an orphan item, stale item, phantom lease,
  burned attempt or duplicate dead letter.
- **Drained means empty.** `headSeq == nextSeq` and no unexpired claim — not
  "the worker finished a pass".

The full contract, rule by rule, is **[SEMANTICS.md](SEMANTICS.md)**; each rule
names the test that pins it.

## Status

All four milestones are complete. **M1 — the queue.** `Enqueue`, `Claim`, `Ack`,
`Retry`, `Peek` and `Status` over the store, with per-partition ordering, leased
claims, fenced acks, exponential backoff and a dead-letter table. All nine
queue rules (`Q1`–`Q9`) are named in [SEMANTICS.md](SEMANTICS.md); `Q7` is the
bounded-drain rule (a drained partition's documents do not grow with
throughput), not "nothing remains". A mounted-store backend (`OpenSassaby`)
ships behind a mount guard.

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

- The **dead-letter table lives in the store** — one JSONL `DeadLetterItem` per
  record, append-only, and inspectable with the same `peek` as the live queue.
  Completed work does not: an ack removes the item document, and the worker
  keeps no local copy.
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

The `@`-prefix, exclusive-create and directory-on-first-write rules are exercised
by `tests/smoke.sh`; the plain-name refusal is documented here but not asserted
by that script. Queue writes require a transaction-capable store:

- a document is a **JSONL file named `@…`**; a plain name is refused with `EINVAL`;
- **creating** a document is an exclusive open of the plain path; a write names the version it read (`<path>=<version>`);
- a document's **directory is created on first write**, because a partition's directory cannot pre-exist its partition;
- **atomic transitions** use the Sassaby control socket (`--sassaby-socket` or
  `$SASSABY_SOCKET`), which must be the socket of the daemon serving the mounted
  store. Without a control socket the CLI refuses to open the queue rather than
  falling back to non-atomic writes.

`./install.sh && bash tests/smoke.sh` exercises enqueue, a declared handler, the
dead letter, a CLI requeue and orphan repair against a real store and its
Sassaby control socket. Set `NYALA_STORE_ROOT` to a disposable mounted store and
`SASSABY_SOCKET` to the daemon socket. The script deletes the store root on exit,
so it must never name a live queue.

### Repairing legacy queues

Older releases could leave an orphan item at or past `nextSeq` (which blocks
future enqueues for that partition) or stale item documents below `headSeq`.
`nyala repair` inspects these without changing the store:

```bash
nyala repair --store-root /mounted/root/_queue --partition board --json
nyala repair --store-root /mounted/root/_queue --partition board --apply
```

It removes only out-of-range item documents. Missing in-range items, malformed
items or an absent partition state are refused and reported as `ErrCorrupt`
rather than guessed at.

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

`--payload` names a local file, or `-` for standard input. `--store-root`
defaults to `$NYALA_STORE_ROOT` and `--sassaby-socket` to `$SASSABY_SOCKET`; one
or the other is required for the store root, and the control socket is required
for transactional queue operations. The socket path is the daemon's
`--control-socket` path; Nyala maps its store root to the Sassaby-relative prefix
using the daemon's reported roots.

The handlers file is a JSON array of
`{"kind": …, "program": …, "args": […], "ttlSeconds": …, "maxAttempts": …, "env": ["KEY=value"]}`.
A handler receives the payload on standard input and the job identity in
`NYALA_JOB_ID`, `NYALA_PARTITION`, `NYALA_KIND`, `NYALA_ATTEMPT` and
`NYALA_IDEMPOTENCY_KEY`; exit status `2` is fatal.

While `nyala work` runs, it polls the handlers file every `--handlers-refresh`
(default `1s`; `0` disables monitoring). A changed file is reloaded only after the
complete new document parses; a malformed rewrite is logged and refused while the
previous registry remains active. Atomic renames of the handlers file are seen on
the next poll.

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
