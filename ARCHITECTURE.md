# Nyala architecture

## The problem shape

Work arrives faster than it is done, must be done in order *per thing*, may fail
and must be retried, and must not be lost when the process doing it dies. The only
durable store available is a mounted filesystem with atomic replacement, which
gives compare-and-swap and nothing else — no transactions, no locks with
liveness, no broker.

Everything below is a consequence of those two facts.

## Documents

Three documents per partition, all mutated by compare-and-swap:

```
queue/<partition>          { headSeq, nextSeq, availableAt, inflight: [lease] }
queue/<partition>/<seq>    { id, kind, payload, attempts, maxAttempts, idempotencyKey, lastError }
deadletter/<partition>     { items: [deadLetterItem] }
```

- `queue/<partition>` is bounded by the number of outstanding claims, not by
  throughput: acking removes the item document and advances `headSeq`.
- `deadletter/<partition>` is the one structure that is not drained. It is small
  because it holds only what will not be retried, and it lives in the store
  because it is still work — someone must decide about it.
- Completed jobs are **not** stored here. They belong to the worker's local state
  directory, rotated, and to whatever observability sink is configured.

## Claiming

A claim is one compare-and-swap on the partition document:

1. read the partition;
2. if `availableAt` is in the future, there is nothing to do;
3. take the entry at `headSeq`;
4. it is claimable when it has no lease, or its `leaseUntil` has passed;
5. swap in the lease (`owner`, `leaseUntil = now + ttl`) and the incremented
   attempt count on the item document.

Two workers racing produce one winner and one `ErrStale`; the loser re-reads.
Because only the head is ever claimable, order needs no coordination.

## Settling

- **ack** — swap out the lease and the item document, then advance `headSeq`, and
  only if this worker still holds the lease. A superseded worker's ack is
  refused, so a slow attempt cannot overwrite a newer one.
- **nack(retryable)** — clear the lease, set `availableAt = now + backoff`. The
  job keeps its position.
- **nack(fatal)**, or attempts exhausted at claim — move the job to the
  dead-letter document and advance `headSeq`.

## Liveness

There is exactly one rule: **a lease that has expired is claimable again.** No
heartbeat, no reaper daemon, no renewal. The drain loop examines leases as it
scans, so a crashed worker's job returns to the head by itself, and a job that
crashes every worker reaches its attempt limit instead of circulating.

The cost is redelivery of work that was in fact still running — which the
contract already permits, and which the handler's idempotency key absorbs.

## Why no append log

Ordering lives in `headSeq` inside a compared-and-swapped document, so the log has
no correctness role. That matters on a mounted store, where an append-only file is
the one thing that would grow without bound while the queue was healthy.

A history append is optional telemetry; if a deployment wants it, it is a row per
settled job, rotated by day, and losing it loses nothing but forensics.
