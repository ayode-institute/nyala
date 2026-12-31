// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// SEMANTICS.md S7: a transaction batch is all-or-nothing and version-checked.
func TestS7TransactionIsAtomicAndVersionChecked(t *testing.T) {
	store := NewMemory()
	first, err := store.CAS("a", "", []byte(`{"n":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CAS("b", "", []byte(`{"n":2}`)); err != nil {
		t.Fatal(err)
	}

	results, err := store.Transact([]TxOp{
		{Kind: TxCreate, Path: "c", Data: []byte(`{"n":3}`)},
		{Kind: TxGet, Path: "c"},
		{Kind: TxPut, Path: "a", ExpectedVersion: first, Data: []byte(`{"n":10}`)},
		{Kind: TxDelete, Path: "b", ExpectedVersion: mustVersion(t, store, "b")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 4 || results[1].Version != results[0].Version || string(results[1].Data) != `{"n":3}` {
		t.Fatalf("read-your-writes results = %+v", results)
	}
	if _, version, _ := store.Read("a"); version == first {
		t.Fatal("put did not advance a's version")
	}
	if data, _, _ := store.Read("b"); data != nil {
		t.Fatalf("deleted b = %q", data)
	}

	// A stale precondition later in the batch must roll back earlier operations.
	beforeC, _, _ := store.Read("c")
	_, err = store.Transact([]TxOp{
		{Kind: TxPut, Path: "c", ExpectedVersion: results[0].Version, Data: []byte(`{"n":4}`)},
		{Kind: TxPut, Path: "a", ExpectedVersion: first, Data: []byte(`{"n":99}`)},
	})
	if !errors.Is(err, ErrStale) {
		t.Fatalf("stale batch error = %v, want ErrStale", err)
	}
	if after, _, _ := store.Read("c"); string(after) != string(beforeC) {
		t.Fatalf("stale batch changed c: %q -> %q", beforeC, after)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxCreate, Path: "c", Data: []byte(`1`)}}); !errors.Is(err, ErrStale) {
		t.Fatalf("duplicate create error = %v, want ErrStale", err)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxGet, Path: "missing"}}); !errors.Is(err, ErrDocumentAbsent) {
		t.Fatalf("absent get error = %v, want ErrDocumentAbsent", err)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxGet, Path: "missing", ExpectedVersion: "v"}}); !errors.Is(err, ErrStale) {
		t.Fatalf("versioned absent get error = %v, want ErrStale", err)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxPut, Path: "c", Data: []byte(`1`)}}); !errors.Is(err, ErrStale) {
		t.Fatalf("put without version error = %v, want ErrStale", err)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxDelete, Path: "c"}}); !errors.Is(err, ErrStale) {
		t.Fatalf("delete without version error = %v, want ErrStale", err)
	}
	appended, err := store.Transact([]TxOp{{Kind: TxAppend, Path: "c", ExpectedVersion: results[0].Version, Data: []byte(`{"n":4}`)}})
	if err != nil {
		t.Fatalf("append error = %v", err)
	}
	if appended[0].Version == results[0].Version {
		t.Fatal("append did not advance the version")
	}
	if data, _, _ := store.Read("c"); string(data) != "{\"n\":3}\n{\"n\":4}\n" {
		t.Fatalf("appended document = %q", data)
	}
	if _, err := store.Transact([]TxOp{{Kind: TxAppend, Path: "c", ExpectedVersion: results[0].Version, Data: []byte(`{"n":5}`)}}); !errors.Is(err, ErrStale) {
		t.Fatalf("stale append error = %v, want ErrStale", err)
	}
}

func mustVersion(t *testing.T, store Store, path string) string {
	t.Helper()
	_, version, err := store.Read(path)
	if err != nil || version == "" {
		t.Fatalf("Read(%s) version=%q err=%v", path, version, err)
	}
	return version
}

type strictStore struct {
	*Memory
	mu           sync.Mutex
	transactions int
	failNext     error
	hook         func([]TxOp) error
	nonTxWrites  int
	readPaths    []string
}

func (s *strictStore) Read(path string) ([]byte, string, error) {
	s.mu.Lock()
	s.readPaths = append(s.readPaths, path)
	s.mu.Unlock()
	return s.Memory.Read(path)
}

func (s *strictStore) CAS(path, expected string, data []byte) (string, error) {
	s.mu.Lock()
	s.nonTxWrites++
	s.mu.Unlock()
	return "", fmt.Errorf("unexpected non-transactional CAS on %s", path)
}

func (s *strictStore) Remove(path string) error {
	s.mu.Lock()
	s.nonTxWrites++
	s.mu.Unlock()
	return fmt.Errorf("unexpected non-transactional Remove on %s", path)
}

func (s *strictStore) Transact(ops []TxOp) ([]TxResult, error) {
	s.mu.Lock()
	s.transactions++
	if s.failNext != nil {
		err := s.failNext
		s.failNext = nil
		s.mu.Unlock()
		return nil, err
	}
	hook := s.hook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(ops); err != nil {
			return nil, err
		}
	}
	return s.Memory.Transact(ops)
}

func (s *strictStore) failNextTransact(err error) {
	s.mu.Lock()
	s.failNext = err
	s.mu.Unlock()
}

func (s *strictStore) transactionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transactions
}

func (s *strictStore) nonTransactionalWrites() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nonTxWrites
}

func (s *strictStore) reads() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.readPaths...)
}

func strictQueue(t *testing.T, options ...Option) (*Queue, *strictStore) {
	t.Helper()
	clock := newClock()
	inner := NewMemory()
	store := &strictStore{Memory: inner}
	base := []Option{WithClock(clock.Now), WithTTL(30 * time.Second), WithMaxAttempts(3), WithBackoff(2*time.Second, 8*time.Second)}
	return New(store, append(base, options...)...), store
}

func readDeadLetters(t *testing.T, store Store, path string) []DeadLetterItem {
	t.Helper()
	data, version, err := store.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if data == nil {
		t.Fatalf("Read(%s) is absent", path)
	}
	if version == "" {
		t.Fatalf("Read(%s) has no version", path)
	}
	items, err := parseDeadLetterItems(data)
	if err != nil {
		t.Fatalf("Read(%s) = %q: %v", path, data, err)
	}
	return items
}

func readJSON(t *testing.T, store Store, path string, target any) {
	t.Helper()
	data, version, err := store.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if data == nil {
		t.Fatalf("Read(%s) is absent", path)
	}
	if version == "" {
		t.Fatalf("Read(%s) has no version", path)
	}
	reflect.ValueOf(target).Elem().SetZero()
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatalf("Read(%s) = %q: %v", path, data, err)
	}
}

func absent(t *testing.T, store Store, path string) {
	t.Helper()
	data, _, err := store.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if data != nil {
		t.Fatalf("%s exists: %q", path, data)
	}
}

// SEMANTICS.md Q10: every composite queue transition is one atomic transaction.
func TestQ10CompositeTransitionsAreAtomic(t *testing.T) {
	ctx := context.Background()
	injected := errors.New("injected transaction failure")

	t.Run("enqueue and enqueue-after", func(t *testing.T) {
		q, store := strictQueue(t)
		store.failNextTransact(injected)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); !errors.Is(err, injected) {
			t.Fatalf("failed Enqueue error = %v", err)
		}
		absent(t, store, q.statePath("p"))
		absent(t, store, q.itemPath("p", 0))

		before := store.transactionCount()
		job, err := q.EnqueueAfter(ctx, "p", Job{Kind: "work"}, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("EnqueueAfter used %d transactions, want 1", store.transactionCount()-before)
		}
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if state.NextSeq != job.Seq+1 || state.AvailableAt.IsZero() {
			t.Fatalf("partition after EnqueueAfter = %+v", state)
		}
		var stored Job
		readJSON(t, store, q.itemPath("p", job.Seq), &stored)
		if stored.ID != job.ID {
			t.Fatalf("stored job = %+v, want %+v", stored, job)
		}
	})

	t.Run("claim normal", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		store.failNextTransact(injected)
		if _, err := q.Claim(ctx, "p", "worker"); !errors.Is(err, injected) {
			t.Fatalf("failed Claim error = %v", err)
		}
		var state Partition
		var job Job
		readJSON(t, store, q.statePath("p"), &state)
		readJSON(t, store, q.itemPath("p", 0), &job)
		if len(state.Inflight) != 0 || job.Attempts != 0 {
			t.Fatalf("failed claim changed state=%+v job=%+v", state, job)
		}
		before := store.transactionCount()
		claimed, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 || claimed.Attempts != 1 {
			t.Fatalf("claim used %d transactions, claimed=%+v", store.transactionCount()-before, claimed)
		}
		readJSON(t, store, q.statePath("p"), &state)
		readJSON(t, store, q.itemPath("p", 0), &job)
		if len(state.Inflight) != 1 || job.Attempts != 1 {
			t.Fatalf("claim state=%+v job=%+v", state, job)
		}
	})

	t.Run("claim attempts exhausted dead-letter", func(t *testing.T) {
		q, store := strictQueue(t, WithMaxAttempts(1))
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		if _, err := q.Claim(ctx, "p", "worker"); err != nil {
			t.Fatal(err)
		}
		clock := q.opts.Now
		q.opts.Now = func() time.Time { return clock().Add(31 * time.Second) }
		store.failNextTransact(injected)
		if _, err := q.Claim(ctx, "p", "worker-2"); !errors.Is(err, injected) {
			t.Fatalf("failed exhausted Claim error = %v", err)
		}
		absent(t, store, q.deadLetterPath("p"))
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if state.HeadSeq != 0 {
			t.Fatalf("failed exhausted claim advanced head: %+v", state)
		}
		before := store.transactionCount()
		if _, err := q.Claim(ctx, "p", "worker-2"); !errors.Is(err, ErrNoJob) {
			t.Fatalf("exhausted Claim error = %v, want ErrNoJob", err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("exhausted claim used %d transactions, want 1", store.transactionCount()-before)
		}
		letter := readDeadLetters(t, store, q.deadLetterPath("p"))
		readJSON(t, store, q.statePath("p"), &state)
		if len(letter) != 1 || state.HeadSeq != 1 {
			t.Fatalf("dead-letter move letter=%+v state=%+v", letter, state)
		}
		absent(t, store, q.itemPath("p", 0))
	})

	t.Run("ack", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		job, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		store.failNextTransact(injected)
		if err := q.Ack(ctx, "p", job, "worker"); !errors.Is(err, injected) {
			t.Fatalf("failed Ack error = %v", err)
		}
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if state.HeadSeq != 0 || len(state.Inflight) != 1 {
			t.Fatalf("failed ack changed state: %+v", state)
		}
		readJSON(t, store, q.itemPath("p", 0), new(Job))
		before := store.transactionCount()
		if err := q.Ack(ctx, "p", job, "worker"); err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("ack used %d transactions, want 1", store.transactionCount()-before)
		}
		readJSON(t, store, q.statePath("p"), &state)
		if state.HeadSeq != 1 || len(state.Inflight) != 0 {
			t.Fatalf("ack state = %+v", state)
		}
		absent(t, store, q.itemPath("p", 0))
	})

	t.Run("retryable retry", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		job, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		job.LastError = "transient"
		store.failNextTransact(injected)
		if err := q.Retry(ctx, "p", job, "worker", "exit 1", true); !errors.Is(err, injected) {
			t.Fatalf("failed Retry error = %v", err)
		}
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if len(state.Inflight) != 1 || !state.AvailableAt.IsZero() {
			t.Fatalf("failed retry changed state: %+v", state)
		}
		before := store.transactionCount()
		if err := q.Retry(ctx, "p", job, "worker", "exit 1", true); err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("retry used %d transactions, want 1", store.transactionCount()-before)
		}
		var stored Job
		readJSON(t, store, q.statePath("p"), &state)
		readJSON(t, store, q.itemPath("p", 0), &stored)
		if len(state.Inflight) != 0 || state.AvailableAt.IsZero() || stored.LastError != "transient" {
			t.Fatalf("retry state=%+v item=%+v", state, stored)
		}
	})

	t.Run("fatal retry dead-letter", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		job, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		store.failNextTransact(injected)
		if err := q.Retry(ctx, "p", job, "worker", "fatal", false); !errors.Is(err, injected) {
			t.Fatalf("failed fatal Retry error = %v", err)
		}
		absent(t, store, q.deadLetterPath("p"))
		readJSON(t, store, q.itemPath("p", 0), new(Job))
		before := store.transactionCount()
		if err := q.Retry(ctx, "p", job, "worker", "fatal", false); err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("dead-letter retry used %d transactions, want 1", store.transactionCount()-before)
		}
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if state.HeadSeq != 1 {
			t.Fatalf("dead-letter state = %+v", state)
		}
		absent(t, store, q.itemPath("p", 0))
	})

	t.Run("release", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		job, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		store.failNextTransact(injected)
		if err := q.Release(ctx, "p", job, "worker"); !errors.Is(err, injected) {
			t.Fatalf("failed Release error = %v", err)
		}
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if len(state.Inflight) != 1 {
			t.Fatalf("failed release changed state: %+v", state)
		}
		before := store.transactionCount()
		if err := q.Release(ctx, "p", job, "worker"); err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("release used %d transactions, want 1", store.transactionCount()-before)
		}
		readJSON(t, store, q.statePath("p"), &state)
		if len(state.Inflight) != 0 || !state.AvailableAt.IsZero() {
			t.Fatalf("release state = %+v", state)
		}
	})

	t.Run("requeue", func(t *testing.T) {
		q, store := strictQueue(t)
		if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
			t.Fatal(err)
		}
		job, err := q.Claim(ctx, "p", "worker")
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Retry(ctx, "p", job, "worker", "fatal", false); err != nil {
			t.Fatal(err)
		}
		store.failNextTransact(injected)
		if _, err := q.Requeue(ctx, "p", job.Seq); !errors.Is(err, injected) {
			t.Fatalf("failed Requeue error = %v", err)
		}
		letter := readDeadLetters(t, store, q.deadLetterPath("p"))
		var state Partition
		readJSON(t, store, q.statePath("p"), &state)
		if len(letter) != 1 || state.NextSeq != 1 {
			t.Fatalf("failed requeue changed letter=%+v state=%+v", letter, state)
		}
		absent(t, store, q.itemPath("p", 1))
		before := store.transactionCount()
		requeued, err := q.Requeue(ctx, "p", job.Seq)
		if err != nil {
			t.Fatal(err)
		}
		if store.transactionCount()-before != 1 {
			t.Fatalf("requeue used %d transactions, want 1", store.transactionCount()-before)
		}
		letter = readDeadLetters(t, store, q.deadLetterPath("p"))
		readJSON(t, store, q.statePath("p"), &state)
		if len(letter) != 0 || state.NextSeq != 2 || requeued.Seq != 1 {
			t.Fatalf("requeue letter=%+v state=%+v job=%+v", letter, state, requeued)
		}
		readJSON(t, store, q.itemPath("p", 1), new(Job))
	})

}

// SEMANTICS.md Q13: dead-letter entries are appended as individual JSONL
// records, and requeue appends a tombstone instead of rewriting the table.
func TestQ13DeadLetterAppendsOneRecord(t *testing.T) {
	ctx := context.Background()
	q, store := strictQueue(t)
	legacyItems := make([]DeadLetterItem, 300)
	for i := range legacyItems {
		legacyItems[i] = DeadLetterItem{
			ID: fmt.Sprintf("legacy-%d", i), Seq: uint64(100 + i), Kind: "work",
			Payload: json.RawMessage(`{"n":1}`), Reason: "legacy", LastError: "old failure",
		}
	}
	legacy, err := json.Marshal(DeadLetter{Items: legacyItems})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Memory.CAS(q.deadLetterPath("p"), "", legacy); err != nil {
		t.Fatal(err)
	}
	if items, err := q.DeadLetters(ctx, "p"); err != nil || len(items) != 300 {
		t.Fatalf("legacy dead letters = %d, err=%v", len(items), err)
	}
	if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
		t.Fatal(err)
	}
	job, err := q.Claim(ctx, "p", "worker")
	if err != nil {
		t.Fatal(err)
	}
	var ops []TxOp
	store.hook = func(operation []TxOp) error {
		ops = append(ops, operation...)
		return nil
	}
	if err := q.Retry(ctx, "p", job, "worker", "fatal", false); err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 || ops[0].Kind != TxAppend || ops[1].Kind != TxPut || ops[2].Kind != TxDelete {
		t.Fatalf("dead-letter ops = %+v", ops)
	}
	if len(ops[0].Data) >= 4096 {
		t.Fatalf("dead-letter append carried %d bytes, want one small entry", len(ops[0].Data))
	}
	items, err := q.DeadLetters(ctx, "p")
	if err != nil || len(items) != 301 || items[len(items)-1].ID != job.ID {
		t.Fatalf("dead letters after append = %d, err=%v", len(items), err)
	}

	ops = nil
	requeued, err := q.Requeue(ctx, "p", job.Seq)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 3 || ops[0].Kind != TxCreate || ops[1].Kind != TxPut || ops[2].Kind != TxAppend {
		t.Fatalf("requeue ops = %+v", ops)
	}
	if requeued.Seq != 1 {
		t.Fatalf("requeued seq = %d, want 1", requeued.Seq)
	}
	if _, err := q.Requeue(ctx, "p", job.Seq); !errors.Is(err, ErrNoJob) {
		t.Fatalf("second requeue error = %v, want ErrNoJob", err)
	}
	items, err = q.DeadLetters(ctx, "p")
	if err != nil || len(items) != 300 {
		t.Fatalf("dead letters after requeue = %d, err=%v", len(items), err)
	}
	status, err := q.Status(ctx, "p")
	if err != nil || status.DeadLetter != 300 {
		t.Fatalf("status after requeue = %+v, err=%v", status, err)
	}
}

// SEMANTICS.md Q14: a dead-letter entry can be discarded without requeueing
// it, by appending a tombstone in one version-checked transaction.
func TestQ14DiscardRemovesDeadLetterWithoutRequeue(t *testing.T) {
	ctx := context.Background()
	injected := errors.New("injected transaction failure")

	q, store := strictQueue(t)
	if _, err := q.Enqueue(ctx, "p", Job{Kind: "work"}); err != nil {
		t.Fatal(err)
	}
	job, err := q.Claim(ctx, "p", "worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Retry(ctx, "p", job, "worker", "fatal", false); err != nil {
		t.Fatal(err)
	}
	var before Partition
	readJSON(t, store, q.statePath("p"), &before)

	store.failNextTransact(injected)
	if err := q.Discard(ctx, "p", job.Seq); !errors.Is(err, injected) {
		t.Fatalf("failed Discard error = %v", err)
	}
	if items, err := q.DeadLetters(ctx, "p"); err != nil || len(items) != 1 {
		t.Fatalf("failed discard changed dead letters = %d, err=%v", len(items), err)
	}

	var ops []TxOp
	store.hook = func(operation []TxOp) error {
		ops = append(ops, operation...)
		return nil
	}
	if err := q.Discard(ctx, "p", job.Seq); err != nil {
		t.Fatalf("Discard() error = %v", err)
	}
	if len(ops) != 1 || ops[0].Kind != TxAppend || ops[0].ExpectedVersion == "" {
		t.Fatalf("discard ops = %+v, want one version-checked append", ops)
	}
	if data, _, err := store.Read(q.deadLetterPath("p")); err != nil || !strings.Contains(string(data), `"discarded":true`) {
		t.Fatalf("dead-letter record = %q, err=%v", data, err)
	}
	if err := q.Discard(ctx, "p", job.Seq); !errors.Is(err, ErrNoJob) {
		t.Fatalf("second Discard error = %v, want ErrNoJob", err)
	}
	if err := q.Discard(ctx, "p", 99); !errors.Is(err, ErrNoJob) {
		t.Fatalf("unknown Discard error = %v, want ErrNoJob", err)
	}
	if items, err := q.DeadLetters(ctx, "p"); err != nil || len(items) != 0 {
		t.Fatalf("dead letters after discard = %d, err=%v", len(items), err)
	}
	status, err := q.Status(ctx, "p")
	if err != nil || status.Depth != 0 || status.DeadLetter != 0 {
		t.Fatalf("status after discard = %+v, err=%v", status, err)
	}
	var after Partition
	readJSON(t, store, q.statePath("p"), &after)
	if after.HeadSeq != before.HeadSeq || after.NextSeq != before.NextSeq {
		t.Fatalf("discard moved partition from %+v to %+v", before, after)
	}
	absent(t, store, q.itemPath("p", after.NextSeq))
}

// SEMANTICS.md Q11: legacy unreachable items are repaired without touching live work.
func TestQ11RepairRemovesOnlyUnreachableItems(t *testing.T) {
	ctx := context.Background()
	store := NewMemory()
	q := New(store, WithClock(newClock().Now))
	seed := func(path string, value any) {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.CAS(path, "", body); err != nil {
			t.Fatal(err)
		}
	}
	seed(q.statePath("p"), Partition{Version: 1, HeadSeq: 3, NextSeq: 5})
	for _, seq := range []uint64{1, 2, 3, 4, 5, 6} {
		seed(q.itemPath("p", seq), Job{Version: 1, ID: fmt.Sprintf("job-%d", seq), Partition: "p", Seq: seq, Kind: "work"})
	}

	report, err := q.Repair(ctx, "p", false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Apply || report.Removed != 0 || report.Refused != 0 {
		t.Fatalf("dry-run report = %+v", report)
	}
	wantActions := map[uint64]string{1: repairDeleteStale, 2: repairDeleteStale, 5: repairDeleteOrphan, 6: repairDeleteOrphan}
	if len(report.Actions) != len(wantActions) {
		t.Fatalf("actions = %+v", report.Actions)
	}
	for _, action := range report.Actions {
		if wantActions[action.Seq] != action.Action || action.Applied {
			t.Fatalf("action = %+v", action)
		}
	}
	for _, seq := range []uint64{1, 2, 3, 4, 5, 6} {
		readJSON(t, store, q.itemPath("p", seq), new(Job))
	}

	report, err = q.Repair(ctx, "p", true)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Apply || report.Removed != 4 || report.Refused != 0 {
		t.Fatalf("applied report = %+v", report)
	}
	for _, seq := range []uint64{1, 2, 5, 6} {
		absent(t, store, q.itemPath("p", seq))
	}
	for _, seq := range []uint64{3, 4} {
		readJSON(t, store, q.itemPath("p", seq), new(Job))
	}

	// A missing in-range item is corrupt and blocks automatic deletion.
	missingStore := NewMemory()
	missingQueue := New(missingStore)
	seedMemory := func(path string, value any) {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := missingStore.CAS(path, "", body); err != nil {
			t.Fatal(err)
		}
	}
	seedMemory(missingQueue.statePath("gap"), Partition{Version: 1, HeadSeq: 0, NextSeq: 3})
	seedMemory(missingQueue.itemPath("gap", 0), Job{Version: 1, ID: "0", Partition: "gap", Seq: 0, Kind: "work"})
	seedMemory(missingQueue.itemPath("gap", 2), Job{Version: 1, ID: "2", Partition: "gap", Seq: 2, Kind: "work"})
	seedMemory(missingQueue.itemPath("gap", 3), Job{Version: 1, ID: "3", Partition: "gap", Seq: 3, Kind: "work"})
	report, err = missingQueue.Repair(ctx, "gap", true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Refused == 0 || report.Removed != 0 {
		t.Fatalf("gap repair report = %+v", report)
	}
	readJSON(t, missingStore, missingQueue.itemPath("gap", 0), new(Job))
	readJSON(t, missingStore, missingQueue.itemPath("gap", 3), new(Job))

	// Malformed in-range item is refused and the partition is not modified.
	badStore := NewMemory()
	badQueue := New(badStore)
	if _, err := badStore.CAS(badQueue.statePath("bad"), "", []byte(`{"version":1,"headSeq":0,"nextSeq":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := badStore.CAS(badQueue.itemPath("bad", 0), "", []byte(`{bad`)); err != nil {
		t.Fatal(err)
	}
	report, err = badQueue.Repair(ctx, "bad", true)
	if err != nil || report.Refused == 0 || report.Removed != 0 {
		t.Fatalf("malformed repair report=%+v err=%v", report, err)
	}
	if data, _, err := badStore.Read(badQueue.itemPath("bad", 0)); err != nil || data == nil {
		t.Fatalf("malformed item was removed: %q %v", data, err)
	}

	// Absent state with item documents is refused rather than guessing.
	orphanStore := NewMemory()
	orphanQueue := New(orphanStore)
	if _, err := orphanStore.CAS(orphanQueue.itemPath("nil", 0), "", []byte(`{"id":"x","seq":0,"kind":"work"}`)); err != nil {
		t.Fatal(err)
	}
	report, err = orphanQueue.Repair(ctx, "nil", true)
	if err != nil || report.Refused == 0 || report.Removed != 0 {
		t.Fatalf("absent-state repair report=%+v err=%v", report, err)
	}
	readJSON(t, orphanStore, orphanQueue.itemPath("nil", 0), new(Job))

	// Malformed partition state is refused rather than parsed or guessed.
	corruptStore := NewMemory()
	corruptQueue := New(corruptStore)
	if _, err := corruptStore.CAS(corruptQueue.statePath("broken"), "", []byte(`{bad`)); err != nil {
		t.Fatal(err)
	}
	report, err = corruptQueue.Repair(ctx, "broken", true)
	if err != nil || report.Refused == 0 || report.Removed != 0 {
		t.Fatalf("malformed-state repair report=%+v err=%v", report, err)
	}

	// The observed wedged shape: headSeq=nextSeq=3090 with a stale item and an orphan.
	liveStore := NewMemory()
	liveQueue := New(liveStore, WithClock(newClock().Now))
	liveSeed := func(path string, value any) {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := liveStore.CAS(path, "", body); err != nil {
			t.Fatal(err)
		}
	}
	liveSeed(liveQueue.statePath("board"), Partition{Version: 1, HeadSeq: 3090, NextSeq: 3090})
	liveSeed(liveQueue.itemPath("board", 2078), Job{Version: 1, ID: "old", Partition: "board", Seq: 2078, Kind: "work"})
	liveSeed(liveQueue.itemPath("board", 3090), Job{Version: 1, ID: "orphan", Partition: "board", Seq: 3090, Kind: "work"})
	report, err = liveQueue.Repair(ctx, "board", true)
	if err != nil || report.Removed != 2 || report.Refused != 0 {
		t.Fatalf("live-shape repair report=%+v err=%v", report, err)
	}
	enqueued, err := liveQueue.Enqueue(ctx, "board", Job{Kind: "work"})
	if err != nil || enqueued.Seq != 3090 {
		t.Fatalf("enqueue after repair = %+v, %v", enqueued, err)
	}
}

// SEMANTICS.md Q12: peeks and status read a transaction snapshot rather than a
// mix of independently opened item documents.
func TestQ12PeekAndStatusUseAtomicSnapshots(t *testing.T) {
	ctx := context.Background()
	q, store := strictQueue(t)
	enqueued, err := q.Enqueue(ctx, "p", Job{Kind: "work"})
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	var allGet bool
	store.mu.Lock()
	store.readPaths = nil
	store.hook = func(ops []TxOp) error {
		calls++
		allGet = true
		for _, op := range ops {
			if op.Kind != TxGet {
				allGet = false
			}
		}
		if calls == 1 {
			return ErrStale
		}
		return nil
	}
	store.mu.Unlock()
	jobs, err := q.Peek(ctx, "p")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].Seq != enqueued.Seq || calls != 2 || !allGet {
		t.Fatalf("Peek jobs=%+v calls=%d allGet=%t", jobs, calls, allGet)
	}
	for _, path := range store.reads() {
		if path == q.itemPath("p", enqueued.Seq) {
			t.Fatalf("Peek read item directly from the mount instead of a transaction snapshot")
		}
	}

	calls = 0
	allGet = true
	store.mu.Lock()
	store.readPaths = nil
	store.hook = func(ops []TxOp) error {
		calls++
		for _, op := range ops {
			if op.Kind != TxGet {
				allGet = false
			}
		}
		if calls == 1 {
			return ErrStale
		}
		return nil
	}
	store.mu.Unlock()
	status, err := q.Status(ctx, "p")
	if err != nil {
		t.Fatal(err)
	}
	if status.Depth != 1 || calls != 2 || !allGet {
		t.Fatalf("Status = %+v calls=%d allGet=%t", status, calls, allGet)
	}
	for _, path := range store.reads() {
		if path == q.itemPath("p", enqueued.Seq) {
			t.Fatalf("Status read head item directly from the mount instead of a transaction snapshot")
		}
	}
}
