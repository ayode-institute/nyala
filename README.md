# Nyala

Durable, ordered, leased job execution on a store that offers compare-and-swap.

Nyala is for the case where the only durable place to keep work is a mounted
filesystem with atomic replace — a registry document store — and the work must
still survive a crash of every participant.

![A male nyala in Maputo, Mozambique](https://upload.wikimedia.org/wikipedia/commons/thumb/1/17/Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg/960px-Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg)

*A male nyala (Tragelaphus angasii) in Maputo, Mozambique; the nyala is a shy, spiral-horned antelope of dense thickets and riverine bush in south-eastern Africa. Photograph: Charles J. Sharp, CC BY-SA 4.0, via [Wikimedia Commons](https://commons.wikimedia.org/wiki/File:Nyala_%28Tragelaphus_angasii%29_male_Maputo.jpg).*

```go
store := nyala.NewMemory()                 // or nyala.OpenSassaby("/mounted/root")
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

- **At-least-once.** A job may run twice; handlers are idempotent on
  `IdempotencyKey`. Exactly-once is a non-goal.
- **Order within a partition, parallelism across partitions.** Only the head of a
  partition is claimable.
- **Claims are leases.** `leaseUntil` is the only liveness rule: expiry, not a
  nack, is what makes an interrupted job claimable again.
- **Acks are fenced.** An ack is accepted only from the worker that still holds
  the lease.
- **Drained means empty.** `headSeq == nextSeq` and no unexpired claim — not
  "the worker finished a pass".

The full contract, rule by rule, is **[SEMANTICS.md](SEMANTICS.md)**; each rule
names the test that pins it.

## Status

**M3 — the CLI.** `nyala enqueue | peek | status --json | work | dlq retry`, with
`install.sh` building `bin/nyala`. `status --json` is the supervisor surface; a
dead-lettered job can be inspected and requeued without touching the store by hand.

**M1 — the queue.** `Enqueue`, `Claim`, `Ack`, `Retry`, `Peek` and `Status` over
the store, with per-partition ordering, leased claims, fenced acks, exponential
backoff and a dead-letter document. All eight queue rules are pinned by tests,
including `Q4` (a superseded worker's ack is refused) and `Q7` (a drained
partition leaves nothing behind). A mounted-store backend (`OpenSassaby`) ships
behind a mount guard.

M2 adds the worker process. M4 adds the first consumer, in another repository —
deliberately not here.

## Design notes

- The **dead-letter document lives in the store** — small, rare, and inspectable
  with the same `peek` as the live queue. Completed work does not: it belongs to
  the worker's local state directory.
- **No append log is required for correctness.** Ordering comes from `headSeq` in
  a compared-and-swapped document, so a history append is telemetry that may be
  rotated or dropped.
- **No lease renewal in v1.** Renewal adds a heartbeat and a class of "renewed too
  late" bugs; the price is redelivery, which the contract already allows.
- **Handlers are declared, not supplied.** A job's `kind` selects a registered
  program and TTL; a payload can never name an executable.

## The mounted store's rules

Three things only a real mount teaches, now covered by `tests/smoke.sh`:

- a document is a **JSONL file named `@…`**; a plain name is refused with `EINVAL`;
- **creating** a document is an exclusive open of the plain path; a write names the version it read (`<path>=<version>`);
- a document's **directory is created on first write**, because a partition's directory cannot pre-exist its partition.

`./install.sh && bash tests/smoke.sh` exercises enqueue, a declared handler, the
dead letter and a CLI requeue against a real store, in a store root of its own so
it never touches a live queue.

## Building

```
./install.sh          # bin/nyala
make check            # headers, gofmt, vet, race tests
```

```
nyala enqueue --store-root /mounted --partition issue:o/p#1 --kind announce --payload @job.json
nyala status  --store-root /mounted --json
nyala work    --store-root /mounted --handlers handlers.json --once
```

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
