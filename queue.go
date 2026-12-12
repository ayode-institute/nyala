// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

var (
	// ErrLeaseLost reports an ack or nack from a worker that no longer holds the
	// claim: its lease expired and was taken over, so its result must be
	// discarded rather than written over the newer attempt.
	ErrLeaseLost = errors.New("nyala: the lease is no longer held")
	// ErrCorrupt reports a store that contradicts the queue: a head pointer with
	// no item behind it, or a document that will not decode.
	ErrCorrupt = errors.New("nyala: the store is inconsistent")
	// ErrContended reports a compare-and-swap that lost too many races in a row.
	ErrContended = errors.New("nyala: too much contention")
	// ErrBadPartition reports a partition name that cannot be a path segment.
	ErrBadPartition = errors.New("nyala: invalid partition name")
	// ErrNoKind reports a job with no handler kind.
	ErrNoKind = errors.New("nyala: a job must name a kind")
)

// partitionPattern keeps a partition a single, readable path segment once its
// slashes are escaped, so listing partitions cannot recurse unexpectedly.
var partitionPattern = regexp.MustCompile(`^[A-Za-z0-9._:@#%/\-]+$`)

// Options configure a Queue. Every field has a usable default; a queue built with
// NewMemory and no options is a working queue.
type Options struct {
	// TTL is how long a claim is exclusive. It must exceed the slowest handler.
	TTL time.Duration
	// MaxAttempts is how many claims a job may take before the dead-letter queue.
	MaxAttempts int
	// BaseBackoff and MaxBackoff bound the retry delay after a nack.
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	// Retries bounds compare-and-swap retries on contention.
	Retries int
	// Now supplies the clock. Tests use it to pass a lease deadline.
	Now func() time.Time
}

// Option configures a Queue.
type Option func(*Options)

// WithTTL sets the claim lifetime.
func WithTTL(ttl time.Duration) Option { return func(o *Options) { o.TTL = ttl } }

// WithMaxAttempts sets how many claims a job may take.
func WithMaxAttempts(n int) Option { return func(o *Options) { o.MaxAttempts = n } }

// WithBackoff sets the retry delay bounds.
func WithBackoff(base, max time.Duration) Option {
	return func(o *Options) { o.BaseBackoff, o.MaxBackoff = base, max }
}

// WithRetries bounds compare-and-swap retries.
func WithRetries(n int) Option { return func(o *Options) { o.Retries = n } }

// WithClock replaces the clock.
func WithClock(now func() time.Time) Option { return func(o *Options) { o.Now = now } }

// Queue is one queue over one store. It is safe for concurrent use: every
// mutation is a compare-and-swap, and the store is what serialises them.
type Queue struct {
	store Store
	opts  Options
}

// New returns a queue over store.
func New(store Store, options ...Option) *Queue {
	opts := Options{
		TTL:         time.Minute,
		MaxAttempts: 5,
		BaseBackoff: time.Second,
		MaxBackoff:  time.Minute,
		Retries:     50,
		Now:         time.Now,
	}
	for _, option := range options {
		option(&opts)
	}
	return &Queue{store: store, opts: opts}
}

// Enqueue appends a job to the end of a partition and returns it with its
// assigned id and sequence. It is durable when it returns: the item document
// exists before the partition's nextSeq advances past it.
func (q *Queue) Enqueue(ctx context.Context, partition string, job Job) (Job, error) {
	if err := q.validate(partition, job.Kind); err != nil {
		return Job{}, err
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	now := q.opts.Now().UTC()
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		state, version, err := q.readPartition(ctx, partition)
		if err != nil {
			return Job{}, err
		}
		job.Partition = partition
		job.Seq = state.NextSeq
		job.Version = 1
		job.Attempts = 0
		if job.ID == "" {
			job.ID = newID(partition, job.Seq)
		}
		if job.MaxAttempts == 0 {
			job.MaxAttempts = q.opts.MaxAttempts
		}
		if job.EnqueuedAt.IsZero() {
			job.EnqueuedAt = now
		}
		body, err := json.Marshal(job)
		if err != nil {
			return Job{}, err
		}
		if _, err := q.store.CAS(q.itemPath(partition, job.Seq), "", body); err != nil {
			if errors.Is(err, ErrStale) {
				// Another enqueue took this sequence; the state re-read gives the
				// next one.
				continue
			}
			return Job{}, err
		}
		state.NextSeq = job.Seq + 1
		state.Version++
		if err := q.writePartition(ctx, partition, &state, version); err != nil {
			// The item is unreserved: drop it so a sequence is never orphaned.
			_ = q.store.Remove(q.itemPath(partition, job.Seq))
			if errors.Is(err, ErrStale) {
				continue
			}
			return Job{}, err
		}
		return job, nil
	}
	return Job{}, ErrContended
}

// EnqueueAfter appends a job and delays the partition until now+delay. The delay
// is the partition's due time — the queue is ordered, so a single job cannot be
// delayed past the ones behind it without breaking that order.
func (q *Queue) EnqueueAfter(ctx context.Context, partition string, job Job, delay time.Duration) (Job, error) {
	enqueued, err := q.Enqueue(ctx, partition, job)
	if err != nil || delay <= 0 {
		return enqueued, err
	}
	due := q.opts.Now().UTC().Add(delay)
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		state, version, err := q.readPartition(ctx, partition)
		if err != nil {
			return enqueued, err
		}
		if !state.AvailableAt.Before(due) {
			return enqueued, nil
		}
		state.AvailableAt = due
		state.Version++
		if err := q.writePartition(ctx, partition, &state, version); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return enqueued, err
		}
		return enqueued, nil
	}
	return enqueued, ErrContended
}

// Claim takes the head of a partition under a lease. It returns ErrNoJob when
// there is nothing to do: the partition is empty, its due time has not arrived,
// or the head is held under a live lease.
func (q *Queue) Claim(ctx context.Context, partition, owner string) (Job, error) {
	if err := q.validate(partition, "x"); err != nil {
		return Job{}, err
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	bumped := false
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		state, version, err := q.readPartition(ctx, partition)
		if err != nil {
			return Job{}, err
		}
		if state.HeadSeq >= state.NextSeq {
			return Job{}, ErrNoJob
		}
		now := q.opts.Now().UTC()
		if !state.AvailableAt.IsZero() && now.Before(state.AvailableAt) {
			return Job{}, ErrNoJob
		}
		if lease, held := state.leaseFor(state.HeadSeq); held && now.Before(lease.LeaseUntil) {
			return Job{}, ErrNoJob
		}
		job, itemVersion, err := q.readItem(ctx, partition, state.HeadSeq)
		if err != nil {
			return Job{}, err
		}
		job.Partition = partition
		if !bumped {
			job.Attempts++
			bumped = true
			if job.MaxAttempts > 0 && job.Attempts > job.MaxAttempts {
				if err := q.deadLetter(ctx, partition, job, "attempts-exhausted", job.LastError); err != nil {
					return Job{}, err
				}
				return Job{}, ErrNoJob
			}
			if err := q.writeItem(ctx, partition, job, itemVersion); err != nil {
				if errors.Is(err, ErrStale) {
					continue
				}
				return Job{}, err
			}
		}
		state.setLease(Lease{ID: job.ID, Seq: job.Seq, Owner: owner, LeaseUntil: now.Add(q.opts.TTL)})
		state.Version++
		if err := q.writePartition(ctx, partition, &state, version); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return Job{}, err
		}
		return *job, nil
	}
	return Job{}, ErrContended
}

// Ack settles a job: it advances the head past it and removes the item. It is
// refused with ErrLeaseLost when this worker no longer holds the claim, so a
// slow attempt cannot overwrite a newer one.
func (q *Queue) Ack(ctx context.Context, partition string, job Job, owner string) error {
	state, version, err := q.readPartition(ctx, partition)
	if err != nil {
		return err
	}
	if err := q.requireLease(&state, job, owner); err != nil {
		return err
	}
	state.clearLease(job.Seq)
	if state.HeadSeq == job.Seq {
		state.HeadSeq = job.Seq + 1
	}
	state.Version++
	if err := q.writePartition(ctx, partition, &state, version); err != nil {
		return err
	}
	return q.store.Remove(q.itemPath(partition, job.Seq))
}

// Retry releases a claim without settling it. A retryable failure keeps the
// job's position and sets a due time; a non-retryable one, or one past the
// attempt limit, moves the job to the dead-letter document.
func (q *Queue) Retry(ctx context.Context, partition string, job Job, owner, reason string, retryable bool) error {
	state, version, err := q.readPartition(ctx, partition)
	if err != nil {
		return err
	}
	if err := q.requireLease(&state, job, owner); err != nil {
		return err
	}
	if !retryable || (job.MaxAttempts > 0 && job.Attempts >= job.MaxAttempts) {
		if reason == "" {
			reason = "non-retryable"
		}
		return q.deadLetter(ctx, partition, &job, reason, job.LastError)
	}
	state.clearLease(job.Seq)
	state.AvailableAt = q.opts.Now().UTC().Add(q.backoff(job.Attempts))
	state.Version++
	if err := q.writePartition(ctx, partition, &state, version); err != nil {
		return err
	}
	if job.LastError != "" {
		if current, itemVersion, err := q.readItem(ctx, partition, job.Seq); err == nil {
			current.LastError = job.LastError
			_ = q.writeItem(ctx, partition, current, itemVersion)
		}
	}
	return nil
}

// Release gives a claim back without settling it. It is what a worker does when
// it is shutting down rather than when a handler failed: the lease is cleared and
// the job is claimable immediately, with no backoff. The claim still counts as an
// attempt, because the handler did start.
func (q *Queue) Release(ctx context.Context, partition string, job Job, owner string) error {
	state, version, err := q.readPartition(ctx, partition)
	if err != nil {
		return err
	}
	if err := q.requireLease(&state, job, owner); err != nil {
		return err
	}
	state.clearLease(job.Seq)
	state.AvailableAt = time.Time{}
	state.Version++
	return q.writePartition(ctx, partition, &state, version)
}

// Peek returns the queued jobs of a partition in order, without claiming them.
func (q *Queue) Peek(ctx context.Context, partition string) ([]Job, error) {
	state, _, err := q.readPartition(ctx, partition)
	if err != nil {
		return nil, err
	}
	jobs := make([]Job, 0, state.NextSeq-state.HeadSeq)
	for seq := state.HeadSeq; seq < state.NextSeq; seq++ {
		job, _, err := q.readItem(ctx, partition, seq)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, *job)
	}
	return jobs, nil
}

// TTL is the claim lifetime this queue grants.
func (q *Queue) TTL() time.Duration { return q.opts.TTL }

// Requeue moves a dead-lettered job back to the tail of its partition with a
// fresh attempt budget. The dead-letter record is removed only after the enqueue
// succeeds, so a failure here cannot lose the job.
func (q *Queue) Requeue(ctx context.Context, partition string, seq uint64) (Job, error) {
	letter, version, err := q.readDeadLetter(ctx, partition)
	if err != nil {
		return Job{}, err
	}
	index := -1
	for i, item := range letter.Items {
		if item.Seq == seq {
			index = i
			break
		}
	}
	if index < 0 {
		return Job{}, fmt.Errorf("%w: no dead letter at %s seq %d", ErrNoJob, partition, seq)
	}
	item := letter.Items[index]
	job, err := q.Enqueue(ctx, partition, Job{
		Kind:           item.Kind,
		Payload:        item.Payload,
		IdempotencyKey: item.IdempotencyKey,
		MaxAttempts:    q.opts.MaxAttempts,
	})
	if err != nil {
		return Job{}, err
	}
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		current, currentVersion, err := q.readDeadLetter(ctx, partition)
		if err != nil {
			return job, err
		}
		kept := current.Items[:0]
		for _, existing := range current.Items {
			if existing.Seq != seq || existing.ID != item.ID {
				kept = append(kept, existing)
			}
		}
		current.Items = kept
		current.Version++
		body, err := json.Marshal(current)
		if err != nil {
			return job, err
		}
		if _, err := q.store.CAS(q.deadLetterPath(partition), currentVersion, body); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return job, err
		}
		return job, nil
	}
	_ = version
	return job, ErrContended
}

// Status is what a supervisor reads.
type Status struct {
	Partition string `json:"partition"`
	// Depth is how many jobs are queued, including the one under a claim.
	Depth int `json:"depth"`
	// Inflight is how many claims are live.
	Inflight int `json:"inflight"`
	// LeasesExpiring is how many claims expire within a minute.
	LeasesExpiring int `json:"leasesExpiring"`
	// AvailableAt is when a delayed partition becomes claimable again.
	AvailableAt time.Time `json:"availableAt,omitzero"`
	// OldestEnqueuedAt is the age of the queue's head, or zero when empty.
	OldestEnqueuedAt time.Time `json:"oldestEnqueuedAt,omitzero"`
	// DeadLetter is how many jobs were abandoned.
	DeadLetter int `json:"deadLetter"`
}

// Status reports one partition.
func (q *Queue) Status(ctx context.Context, partition string) (Status, error) {
	state, _, err := q.readPartition(ctx, partition)
	if err != nil {
		return Status{}, err
	}
	status := Status{Partition: partition, Depth: int(state.NextSeq - state.HeadSeq), AvailableAt: state.AvailableAt}
	now := q.opts.Now().UTC()
	for _, lease := range state.Inflight {
		if now.Before(lease.LeaseUntil) {
			status.Inflight++
			if lease.LeaseUntil.Sub(now) <= time.Minute {
				status.LeasesExpiring++
			}
		}
	}
	if state.HeadSeq < state.NextSeq {
		if job, _, err := q.readItem(ctx, partition, state.HeadSeq); err == nil {
			status.OldestEnqueuedAt = job.EnqueuedAt
		}
	}
	if letter, _, err := q.readDeadLetter(ctx, partition); err == nil {
		status.DeadLetter = len(letter.Items)
	}
	return status, nil
}

// DeadLetters returns the abandoned jobs of a partition.
func (q *Queue) DeadLetters(ctx context.Context, partition string) ([]DeadLetterItem, error) {
	letter, _, err := q.readDeadLetter(ctx, partition)
	if err != nil {
		return nil, err
	}
	return append([]DeadLetterItem(nil), letter.Items...), nil
}

// deadLetter moves a job out of the queue: it is appended to the dead-letter
// document first, so a crash can duplicate the record but never lose it, then
// the head advances past it.
func (q *Queue) deadLetter(ctx context.Context, partition string, job *Job, reason, lastError string) error {
	item := DeadLetterItem{
		ID: job.ID, Seq: job.Seq, Kind: job.Kind, Payload: job.Payload,
		Attempts: job.Attempts, IdempotencyKey: job.IdempotencyKey,
		Reason: reason, LastError: lastError, At: q.opts.Now().UTC(),
	}
	if err := q.appendDeadLetter(ctx, partition, item); err != nil {
		return err
	}
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		state, version, err := q.readPartition(ctx, partition)
		if err != nil {
			return err
		}
		if state.HeadSeq != job.Seq {
			// Someone else advanced it; the record is already written.
			return nil
		}
		state.clearLease(job.Seq)
		state.HeadSeq = job.Seq + 1
		state.Version++
		if err := q.writePartition(ctx, partition, &state, version); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return err
		}
		return q.store.Remove(q.itemPath(partition, job.Seq))
	}
	return ErrContended
}

func (q *Queue) appendDeadLetter(ctx context.Context, partition string, item DeadLetterItem) error {
	for attempt := 0; attempt < q.opts.Retries; attempt++ {
		letter, version, err := q.readDeadLetter(ctx, partition)
		if err != nil {
			return err
		}
		for _, existing := range letter.Items {
			if existing.ID == item.ID && existing.Seq == item.Seq {
				return nil
			}
		}
		letter.Version++
		letter.Items = append(letter.Items, item)
		body, err := json.Marshal(letter)
		if err != nil {
			return err
		}
		if _, err := q.store.CAS(q.deadLetterPath(partition), version, body); err != nil {
			if errors.Is(err, ErrStale) {
				continue
			}
			return err
		}
		return nil
	}
	return ErrContended
}

func (q *Queue) requireLease(state *Partition, job Job, owner string) error {
	lease, held := state.leaseFor(job.Seq)
	if !held {
		return fmt.Errorf("%w: %s seq %d has no claim", ErrLeaseLost, job.ID, job.Seq)
	}
	if lease.Owner != owner || lease.ID != job.ID {
		return fmt.Errorf("%w: %s seq %d is held by %q", ErrLeaseLost, job.ID, job.Seq, lease.Owner)
	}
	return nil
}

func (q *Queue) backoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	delay := q.opts.BaseBackoff
	for i := 1; i < attempts; i++ {
		delay *= 2
		if q.opts.MaxBackoff > 0 && delay >= q.opts.MaxBackoff {
			return q.opts.MaxBackoff
		}
	}
	return delay
}

func (q *Queue) validate(partition, kind string) error {
	if !partitionPattern.MatchString(partition) || strings.Contains(partition, "..") {
		return fmt.Errorf("%w: %q", ErrBadPartition, partition)
	}
	if strings.TrimSpace(kind) == "" {
		return ErrNoKind
	}
	return nil
}

func (q *Queue) readPartition(ctx context.Context, partition string) (Partition, string, error) {
	state := Partition{Version: 1}
	data, version, err := q.store.Read(q.statePath(partition))
	if err != nil {
		return state, "", err
	}
	if data == nil {
		return state, "", nil
	}
	if err := json.Unmarshal(data, &state); err != nil {
		return Partition{}, "", fmt.Errorf("%w: %s: %v", ErrCorrupt, q.statePath(partition), err)
	}
	return state, version, nil
}

func (q *Queue) writePartition(ctx context.Context, partition string, state *Partition, version string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	body, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = q.store.CAS(q.statePath(partition), version, body)
	return err
}

func (q *Queue) readItem(ctx context.Context, partition string, seq uint64) (*Job, string, error) {
	data, version, err := q.store.Read(q.itemPath(partition, seq))
	if err != nil {
		return nil, "", err
	}
	if data == nil {
		return nil, "", fmt.Errorf("%w: %s has no item at %d", ErrCorrupt, partition, seq)
	}
	var job Job
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, "", fmt.Errorf("%w: %s seq %d: %v", ErrCorrupt, partition, seq, err)
	}
	return &job, version, nil
}

func (q *Queue) writeItem(ctx context.Context, partition string, job *Job, version string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	job.Version++
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}
	_, err = q.store.CAS(q.itemPath(partition, job.Seq), version, body)
	return err
}

func (q *Queue) readDeadLetter(ctx context.Context, partition string) (DeadLetter, string, error) {
	letter := DeadLetter{Version: 1}
	data, version, err := q.store.Read(q.deadLetterPath(partition))
	if err != nil {
		return letter, "", err
	}
	if data == nil {
		return letter, "", nil
	}
	if err := json.Unmarshal(data, &letter); err != nil {
		return DeadLetter{}, "", fmt.Errorf("%w: %s: %v", ErrCorrupt, q.deadLetterPath(partition), err)
	}
	return letter, version, nil
}

// Paths. A partition is escaped so it stays a single segment: a name may contain
// a colon, a hash or a percent sign, but a slash would turn one partition into a
// tree of directories and make listing ambiguous.
// A document is a JSONL file, and a mounted store names those with a leading @:
// a file without it is an invalid name (EINVAL) rather than a plain file.
func (q *Queue) statePath(partition string) string {
	return "queue/" + escapePartition(partition) + "/@state"
}

func (q *Queue) itemPath(partition string, seq uint64) string {
	return fmt.Sprintf("queue/%s/@%016d", escapePartition(partition), seq)
}

func (q *Queue) deadLetterPath(partition string) string {
	return "deadletter/" + escapePartition(partition) + "/@state"
}

func escapePartition(partition string) string { return strings.ReplaceAll(partition, "/", "%2F") }

// Partitions lists the partitions that have state in the store.
func (q *Queue) Partitions(ctx context.Context) ([]string, error) {
	names, err := q.store.List("queue")
	if err != nil {
		return nil, err
	}
	partitions := make([]string, 0, len(names))
	for _, name := range names {
		partitions = append(partitions, strings.ReplaceAll(name, "%2F", "/"))
	}
	sort.Strings(partitions)
	return partitions, nil
}

func newID(partition string, seq uint64) string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%s#%d", partition, seq)
	}
	return fmt.Sprintf("%s#%d#%s", partition, seq, hex.EncodeToString(buf))
}

// leaseFor returns the claim on a sequence, if any.
func (p Partition) leaseFor(seq uint64) (Lease, bool) {
	for _, lease := range p.Inflight {
		if lease.Seq == seq {
			return lease, true
		}
	}
	return Lease{}, false
}

func (p *Partition) setLease(lease Lease) {
	p.clearLease(lease.Seq)
	p.Inflight = append(p.Inflight, lease)
}

func (p *Partition) clearLease(seq uint64) {
	kept := p.Inflight[:0]
	for _, lease := range p.Inflight {
		if lease.Seq != seq {
			kept = append(kept, lease)
		}
	}
	p.Inflight = kept
}
