// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// testClock is a clock a test can move.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newClock() *testClock {
	return &testClock{now: time.Date(2026, 12, 12, 3, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newQueue(clock *testClock, options ...Option) *Queue {
	base := []Option{WithClock(clock.Now), WithTTL(30 * time.Second), WithMaxAttempts(3), WithBackoff(2*time.Second, 8*time.Second)}
	return New(NewMemory(), append(base, options...)...)
}

func enqueue(t *testing.T, q *Queue, partition, kind string) Job {
	t.Helper()
	job, err := q.Enqueue(context.Background(), partition, Job{Kind: kind})
	if err != nil {
		t.Fatalf("Enqueue(%s) error = %v", kind, err)
	}
	return job
}

// SEMANTICS.md Q1: only the head of a partition is claimable.
func TestQ1OnlyTheHeadIsClaimable(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	first := enqueue(t, q, "p", "one")
	enqueue(t, q, "p", "two")

	claimed, err := q.Claim(context.Background(), "p", "worker-a")
	if err != nil {
		t.Fatalf("Claim() error = %v", err)
	}
	if claimed.Seq != first.Seq {
		t.Fatalf("claimed seq %d, want the head %d", claimed.Seq, first.Seq)
	}
	if _, err := q.Claim(context.Background(), "p", "worker-b"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("second claim while the head is held = %v, want ErrNoJob", err)
	}
}

// SEMANTICS.md Q2: an expired lease is claimable again, with no nack required.
func TestQ2ExpiredLeaseIsClaimableAgain(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "one")

	if _, err := q.Claim(context.Background(), "p", "worker-a"); err != nil {
		t.Fatalf("first claim error = %v", err)
	}
	if _, err := q.Claim(context.Background(), "p", "worker-b"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("claim inside the lease = %v, want ErrNoJob", err)
	}
	clock.Advance(31 * time.Second)
	job, err := q.Claim(context.Background(), "p", "worker-b")
	if err != nil {
		t.Fatalf("claim after the lease lapsed error = %v", err)
	}
	if job.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (each claim counts)", job.Attempts)
	}
}

// SEMANTICS.md Q3: attempts count claims, so a job that kills its worker on
// every claim reaches the dead-letter queue instead of circulating.
func TestQ3AttemptsCountClaims(t *testing.T) {
	clock := newClock()
	q := newQueue(clock, WithMaxAttempts(2))
	enqueue(t, q, "p", "poison")

	for i := 0; i < 2; i++ {
		if _, err := q.Claim(context.Background(), "p", fmt.Sprintf("worker-%d", i)); err != nil {
			t.Fatalf("claim %d error = %v", i, err)
		}
		clock.Advance(31 * time.Second) // let the lease lapse: the worker "died"
	}
	if _, err := q.Claim(context.Background(), "p", "worker-last"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("claim past the attempt limit = %v, want ErrNoJob", err)
	}
	letters, err := q.DeadLetters(context.Background(), "p")
	if err != nil {
		t.Fatalf("DeadLetters() error = %v", err)
	}
	if len(letters) != 1 || letters[0].Reason != "attempts-exhausted" {
		t.Fatalf("dead letters = %+v, want one attempts-exhausted", letters)
	}
}

// SEMANTICS.md Q4: an ack is accepted only from the holder of the lease.
func TestQ4AckIsFenced(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "one")

	job, err := q.Claim(context.Background(), "p", "worker-a")
	if err != nil {
		t.Fatalf("claim error = %v", err)
	}
	// The lease lapses and another worker takes the job.
	clock.Advance(31 * time.Second)
	if _, err := q.Claim(context.Background(), "p", "worker-b"); err != nil {
		t.Fatalf("second claim error = %v", err)
	}
	if err := q.Ack(context.Background(), "p", job, "worker-a"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("superseded ack = %v, want ErrLeaseLost", err)
	}
	// The live holder can still settle it.
	if err := q.Ack(context.Background(), "p", job, "worker-b"); err != nil {
		t.Fatalf("holder ack error = %v", err)
	}
	if status, _ := q.Status(context.Background(), "p"); status.Depth != 0 {
		t.Fatalf("depth = %d after the ack, want 0", status.Depth)
	}
}

// SEMANTICS.md Q5: a retryable nack keeps the job's position and sets a due
// time that grows with the attempt count.
func TestQ5NackKeepsPositionAndBacksOff(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	first := enqueue(t, q, "p", "one")
	enqueue(t, q, "p", "two")

	job, err := q.Claim(context.Background(), "p", "worker-a")
	if err != nil {
		t.Fatalf("claim error = %v", err)
	}
	if err := q.Retry(context.Background(), "p", job, "worker-a", "handler said later", true); err != nil {
		t.Fatalf("Retry() error = %v", err)
	}
	if _, err := q.Claim(context.Background(), "p", "worker-a"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("claim before the due time = %v, want ErrNoJob", err)
	}
	clock.Advance(3 * time.Second)
	again, err := q.Claim(context.Background(), "p", "worker-a")
	if err != nil {
		t.Fatalf("claim after the backoff error = %v", err)
	}
	if again.Seq != first.Seq {
		t.Fatalf("retried job seq = %d, want the same head %d", again.Seq, first.Seq)
	}
	if again.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", again.Attempts)
	}
}

// SEMANTICS.md Q6: a non-retryable failure moves the job to the dead-letter
// document with its reason, attempt count and last error.
func TestQ6DeadLetterCarriesItsReason(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "will-fail")

	job, err := q.Claim(context.Background(), "p", "worker-a")
	if err != nil {
		t.Fatalf("claim error = %v", err)
	}
	job.LastError = "404: the issue was deleted"
	if err := q.Retry(context.Background(), "p", job, "worker-a", "404", false); err != nil {
		t.Fatalf("Retry() error = %v", err)
	}
	letters, err := q.DeadLetters(context.Background(), "p")
	if err != nil {
		t.Fatalf("DeadLetters() error = %v", err)
	}
	if len(letters) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(letters))
	}
	if letters[0].Reason != "404" || letters[0].LastError != "404: the issue was deleted" || letters[0].Attempts != 1 {
		t.Fatalf("dead letter = %+v", letters[0])
	}
	if status, _ := q.Status(context.Background(), "p"); status.Depth != 0 || status.DeadLetter != 1 {
		t.Fatalf("status = %+v, want an empty queue and one dead letter", status)
	}
}

// SEMANTICS.md Q7: draining is bounded — settled jobs leave the documents, so a
// long run of work does not grow them.
func TestQ7DrainedPartitionStaysSmall(t *testing.T) {
	clock := newClock()
	store := NewMemory()
	q := New(store, WithClock(clock.Now), WithTTL(time.Minute))

	const rounds = 50
	for i := 0; i < rounds; i++ {
		job := enqueue(t, q, "p", "work")
		claimed, err := q.Claim(context.Background(), "p", "worker")
		if err != nil {
			t.Fatalf("claim %d error = %v", i, err)
		}
		if err := q.Ack(context.Background(), "p", claimed, "worker"); err != nil {
			t.Fatalf("ack %d error = %v", i, err)
		}
		if claimed.Seq != job.Seq {
			t.Fatalf("claimed seq %d, want %d", claimed.Seq, job.Seq)
		}
	}
	items, err := store.List("queue/p/items")
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	if len(items) != 0 {
		t.Fatalf("items left behind after %d settled jobs: %v", rounds, items)
	}
	status, err := q.Status(context.Background(), "p")
	if err != nil {
		t.Fatalf("Status() error = %v", err)
	}
	if status.Depth != 0 || status.Inflight != 0 {
		t.Fatalf("status = %+v, want an empty partition", status)
	}
}

// SEMANTICS.md Q8: an enqueued job is durable when Enqueue returns — a fresh
// queue over the same store sees it.
func TestQ8EnqueueIsDurable(t *testing.T) {
	store := NewMemory()
	clock := newClock()
	first := New(store, WithClock(clock.Now))
	enqueue(t, first, "p", "one")

	second := New(store, WithClock(clock.Now))
	jobs, err := second.Peek(context.Background(), "p")
	if err != nil {
		t.Fatalf("Peek() error = %v", err)
	}
	if len(jobs) != 1 || jobs[0].Kind != "one" {
		t.Fatalf("a fresh queue sees %+v, want the enqueued job", jobs)
	}
	partitions, err := second.Partitions(context.Background())
	if err != nil {
		t.Fatalf("Partitions() error = %v", err)
	}
	if len(partitions) != 1 || partitions[0] != "p" {
		t.Fatalf("partitions = %v, want [p]", partitions)
	}
}

// A partition name carrying a slash stays one partition, and lists back
// unescaped: the escape is a path detail, not part of the name.
func TestPartitionWithSlashRoundTrips(t *testing.T) {
	q := newQueue(newClock())
	enqueue(t, q, "issue:owner/project#4979", "one")
	partitions, err := q.Partitions(context.Background())
	if err != nil {
		t.Fatalf("Partitions() error = %v", err)
	}
	if len(partitions) != 1 || partitions[0] != "issue:owner/project#4979" {
		t.Fatalf("partitions = %v", partitions)
	}
	if _, err := q.Enqueue(context.Background(), "bad/../name", Job{Kind: "x"}); !errors.Is(err, ErrBadPartition) {
		t.Fatalf("enqueue with a traversal partition = %v, want ErrBadPartition", err)
	}
}
