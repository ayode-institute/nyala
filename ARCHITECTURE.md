# Nyala architecture

## The problem shape

Work arrives faster than it is done, must be done in order *per thing*, may fail
and must be retried, and must not be lost when the process doing it dies. The
durable store is Sassaby: per-document compare-and-swap over the mounted store,
plus a local control socket whose `transact` operation applies a version-checked
multi-document batch atomically with durable redo recovery. There are no locks
with liveness and no broker.

Everything below is a consequence of those two facts.

## Documents

Three documents per partition, all mutated by version-checked transactions:

```
queue/<partition>          { headSeq, nextSeq, availableAt, inflight: [lease] }
queue/<partition>/<seq>    { id, kind, payload, attempts, maxAttempts, idempotencyKey, lastError }
deadletter/<partition>     one DeadLetterItem JSONL record per dead-lettered job
```

- `queue/<partition>` is bounded by the number of outstanding claims, not by
  throughput: acking removes the item document and advances `headSeq`.
- `deadletter/<partition>` is the one structure that is not drained. Each entry
  is appended as its own JSONL record; the table is never rewritten to add,
  requeue or discard one. It lives in the store because it is still work —
  someone must decide about it. Legacy aggregate `{items,version}` records
  remain readable.
- Completed jobs are **not** stored here. They belong to the worker's local state
  directory, rotated, and to whatever observability sink is configured.

## Composite transitions and transactions

Every operation that changes more than one document is one Sassaby `transact`
batch carrying the versions read for each existing document:

- **enqueue / enqueue-after** — create the item at `nextSeq` and create or put
  the partition with `nextSeq+1` (and `availableAt` when delayed) together.
- **claim** — increment the item's attempts and put the partition lease in one
  batch; when attempts are exhausted, append the dead letter, advance `headSeq`
  and delete the item in one batch.
- **ack** — advance `headSeq`/clear the lease and delete the item with its
  expected version in one batch.
- **retry/dead-letter** — clear the lease and set the partition backoff, plus
  item `lastError` when present, in one batch; fatal/exhausted retry uses the
  dead-letter batch above.
- **release** — clear the lease and partition due time in one partition put.
- **requeue** — create the new tail item, advance `nextSeq`, and append a
  requeue tombstone to the dead-letter table in one batch.
- **discard** — append a discard tombstone to the dead-letter table in one
  version-checked transaction, without creating an item or changing the
  partition state.

A stale version or duplicate create fails the whole batch with `ErrStale`; the
operation re-reads and retries, bounded by `Options.Retries`. No cleanup append,
delete or compensating write is used. `Peek` and `Status` read a version-guarded
`transact` snapshot so they never mix independently opened documents from two
generations.

## Claiming

A claim is one transaction over the partition and item documents:

1. read the partition and its head item;
2. if `availableAt` is in the future, there is nothing to do;
3. the entry at `headSeq` is claimable when it has no lease, or its `leaseUntil`
   has passed;
4. in one transaction, increment the item's attempts and swap in the lease
   (`owner`, `leaseUntil = now + ttl`) on the partition; if attempts are
   exhausted, instead atomically dead-letter the job, advance `headSeq`, and
   remove the item.

Two workers racing produce one winner and one `ErrStale`; the loser re-reads.
Because only the head is ever claimable, order needs no coordination.

## Settling

- **ack** — one transaction clears the lease, advances `headSeq`, and deletes
  the item only if this worker still holds the lease. A superseded worker's ack
  is refused, so a slow attempt cannot overwrite a newer one.
- **nack(retryable)** — one transaction clears the lease, sets
  `availableAt = now + backoff`, and records the last error on the item. The job
  keeps its position.
- **nack(fatal)**, or attempts exhausted at claim — one transaction appends one
  dead-letter record, clears the lease, advances `headSeq`, and deletes the item.

## Legacy repair

Older releases could leave orphan items at or past `nextSeq` (interrupted
enqueue) or stale items below `headSeq` (interrupted ack). `nyala repair` reports
these without changing anything and deletes them only with `--apply`. Missing
in-range items, malformed items and an absent partition state are refused rather
than guessed at, so repair cannot silently discard live work.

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
