# Nyala

Durable, ordered, leased job execution on a store that offers compare-and-swap.

Nyala is for the case where the only durable place to keep work is a mounted
filesystem with atomic replace — a registry document store — and the work must
still survive a crash of every participant.

![A male nyala in Maputo National Park, Mozambique](https://upload.wikimedia.org/wikipedia/commons/thumb/1/17/Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg/960px-Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg)

*A male nyala (Tragelaphus angasii) in Maputo National Park, Mozambique; the nyala is a shy, spiral-horned antelope of dense thickets and riverine bush in south-eastern Africa. Photograph: Charles J. Sharp, CC BY-SA 4.0, via [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg).*

```go
store := nyala.NewMemory() // in-process tests only; not durable
// On Linux over a mounted Sassaby store:
// store, err := nyala.OpenSassaby("/mounted/root")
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
- **Drained means empty.** `headSeq == nextSeq` and no unexpired claim — not
  "the worker finished a pass".

The full contract, rule by rule, is **[SEMANTICS.md](SEMANTICS.md)**; each rule
names the test that pins it.

## Status

All four milestones are complete. **M1 — the queue.** `Enqueue`, `Claim`, `Ack`,
`Retry`, `Peek` and `Status` over the store, with per-partition ordering, leased
claims, fenced acks, exponential backoff and a dead-letter document. All nine
queue rules (`Q1`–`Q9`) are named in [SEMANTICS.md](SEMANTICS.md); `Q7` is the
bounded-drain rule (a drained partition's documents do not grow with
throughput), not "nothing remains". A mounted-store backend (`OpenSassaby`)
ships behind a mount guard.

**M2 — the worker.** `Worker`, `Registry`, `LoadRegistry`, `ExecRunner` and
`FatalExitCode`: a drain loop, concurrency, graceful shutdown, redelivery in
place and declared handlers. `nyala work` runs it. W1–W4 are pinned by tests.

**M3 — the CLI.** `nyala enqueue | peek | status --json | work | dlq retry`, with
`install.sh` building `bin/nyala`. `status --json` is the supervisor surface; a
dead-lettered job can be inspected and requeued without touching the store by hand.

**M4 — the first consumer** shipped on 2026-12-12 in another repository. This
repository also carries an enabled board transition hook,
`.agents/board/enqueue-transition.sh`, which enqueues one job per enabled
transition.

## Design notes

- The **dead-letter document lives in the store** — small, rare, and inspectable
  with the same `peek` as the live queue. Completed work does not: an ack
  removes the item document, and the worker keeps no local copy.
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

## The mounted store's rules

The `@`-prefix, exclusive-create and directory-on-first-write rules are exercised
by `tests/smoke.sh`; the plain-name `EINVAL` refusal is documented here but not
asserted by that script.

- a document is a **JSONL file named `@…`**; a plain name is refused with `EINVAL`;
- **creating** a document is an exclusive open of the plain path; a write names the version it read (`<path>=<version>`);
- a document's **directory is created on first write**, because a partition's directory cannot pre-exist its partition.

`./install.sh && bash tests/smoke.sh` exercises enqueue, a declared handler, the
dead letter and a CLI requeue against a real store. Set `NYALA_STORE_ROOT` to a
disposable mounted store: the script uses that variable when set and deletes that
root on exit, so it must never name a live queue.

## Building

```
./install.sh          # bin/nyala
make check            # headers, gofmt, vet, race tests
```

```
nyala enqueue --store-root /mounted --partition issue:o/p#1 --kind announce --payload job.json
nyala status  --store-root /mounted --json
nyala work    --store-root /mounted --handlers handlers.json --once
```

`--payload` names a local file, or `-` for standard input. `--store-root`
defaults to `$NYALA_STORE_ROOT`; one or the other is required.

The handlers file is a JSON array of
`{"kind": …, "program": …, "args": […], "ttlSeconds": …, "maxAttempts": …, "env": ["KEY=value"]}`.
A handler receives the payload on standard input and the job identity in
`NYALA_JOB_ID`, `NYALA_PARTITION`, `NYALA_KIND`, `NYALA_ATTEMPT` and
`NYALA_IDEMPOTENCY_KEY`; exit status `2` is fatal.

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
