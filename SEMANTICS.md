# Nyala semantics

Normative. Each rule names the test that pins it. A rule without a test is a
wish; a test without a rule is a habit.

Statuses: **implemented** (M0–M3); M4 lives in another repository.

---

## Store (M0, implemented)

**S1 — absence is a state, not an error.** Reading an absent document returns no
data and no version; removing one is a no-op.
`TestS1AbsentDocumentReadsAsEmpty`

**S2 — creation is once.** A compare-and-swap with an empty expected version
creates the document, and fails with `ErrStale` if it already exists.
`TestS2CreateIsOnceOnly`

**S3 — a write is accepted only against the version it read.** A spent version is
refused with `ErrStale`; the accepted bytes are what the next read sees.
`TestS3StaleWriteIsRefused`

**S4 — under concurrent writers, exactly one wins per version.** Every claim and
every ack in this package rests on this property.
`TestS4ConcurrentCASHasOneWinner`

**S5 — listing names direct entries, not nested documents.** A worker can
enumerate partitions without reading them.
`TestS5ListNamesDirectoriesNotNestedDocuments`

**S6 — a store is safe for concurrent use.** A caller that must give up does so
by not calling, not by cancelling a store operation: the store has no context of
its own.
`TestS6StoreHonoursCancelledContext`

**S7 — a transaction batch is atomic and version-checked.** A batch of document
gets, creates, puts, appends and deletes either commits every operation or changes
nothing; existing-document writes and deletes require the version the caller
read, and a stale or duplicate create fails with `ErrStale`. Append adds one
JSONL record and accepts an empty or matching version. Reads inside a batch see
earlier writes in that batch.
`TestS7TransactionIsAtomicAndVersionChecked`

---

## Queue (M1, implemented)

**Q9 — a released claim is immediately claimable and costs no backoff.** A worker
that is shutting down gives its job back rather than leaving it under a lease; the
claim still counts as an attempt, because the handler did start.
`TestW3ShutdownSettlesInFlight`

**Q1 — order within a partition; parallelism across partitions.** Only the head
of a partition is claimable: an entry whose sequence is not `headSeq` is never
claimed, even when idle workers exist.
`TestQ1OnlyTheHeadIsClaimable`

**Q2 — a claim is a lease, and expiry is the only liveness rule.** A claim writes
`leaseUntil`; while it is in the future no other worker may claim the same
sequence; once it has passed the head is claimable again, with no nack required.
`TestQ2ExpiredLeaseIsClaimableAgain`

**Q3 — attempts count claims, not failures.** The attempt is incremented in the
same swap that grants the lease, so a job that kills its worker on every claim
reaches `MaxAttempts` instead of circulating.
`TestQ3AttemptsCountClaims`

**Q4 — an ack is accepted only from the lease holder.** A worker whose lease was
reaped and re-claimed cannot ack; its result is discarded rather than overwriting
a newer attempt.
`TestQ4AckIsFenced`

**Q5 — a nack keeps the job's position and sets a due time.** Backoff is
`min(base·2^attempts, cap)`; the job is re-claimable after `availableAt` and
still at the head.
`TestQ5NackKeepsPositionAndBacksOff`

**Q6 — a job past its attempts, or a non-retryable failure, moves to the
dead-letter table with its reason, attempt count and last error.**
`TestQ6DeadLetterCarriesItsReason`

**Q7 — draining is bounded.** Acking removes the item document and advances
`headSeq` in one transaction, so a drained partition's documents do not grow with
throughput.
`TestQ7DrainedPartitionStaysSmall`

**Q8 — enqueue is durable before it returns.** A job that the caller has seen
enqueued survives a crash of every participant.
`TestQ8EnqueueIsDurable`

**Q10 — every composite queue transition is one atomic transaction.** Enqueue
(including its delay), claim, ack, retry or dead-letter, release and requeue
publish all changed documents in one transaction or none: a failed or conflicting
transition leaves no orphan item, stale item, phantom lease, burned attempt or
duplicate dead-letter record.
`TestQ10CompositeTransitionsAreAtomic`

**Q11 — legacy unreachable items are repaired without touching live work.** An
item at or past `nextSeq` is an unpublished orphan and an item below `headSeq` is
settlement residue; repair reports them, deletes them only with `--apply`, and
refuses missing in-range items, malformed items or an absent partition state.
`TestQ11RepairRemovesOnlyUnreachableItems`

**Q12 — peeks and status use a transaction snapshot.** `Peek` and `Status` read
the partition document and its dependent item/dead-letter documents through one
version-guarded transaction snapshot (retrying when the snapshot moved), so they
do not mix independently opened documents from different transitions.
`TestQ12PeekAndStatusUseAtomicSnapshots`

**Q13 — dead-letter entries are appended as individual JSONL records.** A
dead-letter transition appends only the new entry together with the partition
state put and item delete in one transaction; it never re-sends existing
dead-letter entries. Legacy aggregate `{items,version}` documents remain
readable and appendable, and a requeue records a tombstone without rewriting the
table.
`TestQ13DeadLetterAppendsOneRecord`

**Q14 — a dead-letter entry can be discarded without requeueing it.** `Discard`
removes one known entry by appending a version-checked discard tombstone in one
transaction; it creates no queue item and does not move `headSeq` or `nextSeq`.
An unknown sequence fails with `ErrNoJob` and changes nothing.
`TestQ14DiscardRemovesDeadLetterWithoutRequeue`

---

## Worker (M2, implemented)

**W1 — a worker claims, executes and settles, and a tick with nothing claimable is
a normal idle**, not an error and not a spin.
`TestW1IdleTickIsNormal`

**W2 — a crash between execution and ack causes redelivery, in the same position,
after the lease lapses** — the at-least-once rule stated as a test.
`TestW2CrashMidJobRedeliversInPlace`

**W3 — graceful shutdown stops claiming, settles in-flight work, then exits.**
`TestW3ShutdownSettlesInFlight`

**W4 — handlers are declared, not supplied.** A job's `kind` selects a registered
program and TTL; a payload can never name an executable, and an undeclared kind is
dead-lettered with that reason rather than retried.
`TestW4PayloadCannotNameAProgram`

**W5 — a running worker reloads a changed handlers file atomically.** The handlers
file is monitored while the worker runs; a changed file replaces the registry only
after the complete new document parses, so a malformed rewrite is refused with its
reason and the last valid registry stays active for later claims.
`TestW5RegistryReloadsOnChange`

---

## Non-goals

Exactly-once execution, distributed consensus, cron scheduling, workflow graphs,
and priority ordering. None of these are refused forever; each would be an
amendment to this document, and the amendment is the thing to argue about.
