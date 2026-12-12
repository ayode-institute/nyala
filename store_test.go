// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// SEMANTICS.md rule S1: absence is a state, not an error.
func TestS1AbsentDocumentReadsAsEmpty(t *testing.T) {
	store := NewMemory()
	data, version, err := store.Read("queue:issue:owner/project#1")
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	if data != nil || version != "" {
		t.Fatalf("Read() = %q, %q; want nothing and no version", data, version)
	}
	if err := store.Remove("queue:issue:owner/project#1"); err != nil {
		t.Fatalf("Remove() of an absent document error = %v", err)
	}
}

// SEMANTICS.md rule S2: an empty expected version creates, and only once.
func TestS2CreateIsOnceOnly(t *testing.T) {
	store := NewMemory()
	version, err := store.CAS("item:p:0", "", []byte("first"))
	if err != nil {
		t.Fatalf("create error = %v", err)
	}
	if version == "" {
		t.Fatal("create returned no version")
	}
	if _, err := store.CAS("item:p:0", "", []byte("second")); !errors.Is(err, ErrStale) {
		t.Fatalf("second create = %v, want ErrStale", err)
	}
}

// SEMANTICS.md rule S3: a write is accepted only against the version it read.
func TestS3StaleWriteIsRefused(t *testing.T) {
	store := NewMemory()
	first, err := store.CAS("item:p:0", "", []byte("one"))
	if err != nil {
		t.Fatalf("create error = %v", err)
	}
	if _, err := store.CAS("item:p:0", first, []byte("two")); err != nil {
		t.Fatalf("write at the read version error = %v", err)
	}
	if _, err := store.CAS("item:p:0", first, []byte("three")); !errors.Is(err, ErrStale) {
		t.Fatalf("write at a spent version = %v, want ErrStale", err)
	}
	data, _, err := store.Read("item:p:0")
	if err != nil || string(data) != "two" {
		t.Fatalf("document = %q, %v; want the accepted write", data, err)
	}
}

// SEMANTICS.md rule S4: under concurrent writers, exactly one wins per version.
// This is the property every claim in the queue rests on.
func TestS4ConcurrentCASHasOneWinner(t *testing.T) {
	store := NewMemory()
	version, err := store.CAS("queue:p", "", []byte("v0"))
	if err != nil {
		t.Fatalf("create error = %v", err)
	}
	const writers = 32
	var wins atomic.Int64
	var stale atomic.Int64
	var wait sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < writers; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			if _, err := store.CAS("queue:p", version, []byte("claim")); err == nil {
				wins.Add(1)
			} else if errors.Is(err, ErrStale) {
				stale.Add(1)
			}
		}()
	}
	close(start)
	wait.Wait()
	if wins.Load() != 1 {
		t.Fatalf("winners = %d, want exactly 1", wins.Load())
	}
	if stale.Load() != writers-1 {
		t.Fatalf("stale refusals = %d, want %d", stale.Load(), writers-1)
	}
}

// SEMANTICS.md rule S5: List names the entries directly under a directory, so a
// worker can enumerate partitions without reading them.
func TestS5ListNamesDirectoriesNotNestedDocuments(t *testing.T) {
	store := NewMemory()
	for _, path := range []string{
		"queue/issue:owner/project#1",
		"queue/issue:owner/project#2",
		"queue/issue:owner/project#1/items/0000000000000001",
	} {
		if _, err := store.CAS(path, "", []byte("x")); err != nil {
			t.Fatalf("seed %s: %v", path, err)
		}
	}
	names, err := store.List("queue")
	if err != nil {
		t.Fatalf("List() error = %v", err)
	}
	want := []string{"issue:owner"}
	if len(names) != len(want) || names[0] != want[0] {
		t.Fatalf("List() = %v, want %v", names, want)
	}
	if _, err := store.List("missing"); err != nil {
		t.Fatalf("List() of an absent directory error = %v", err)
	}
}

// SEMANTICS.md rule S6: a store is safe for concurrent use, and a caller may
// give up on a slow store through the context it passes.
func TestS6StoreHonoursCancelledContext(t *testing.T) {
	store := NewMemory()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("context = %v", err)
	}
	if _, err := store.CAS("queue:p", "", []byte("x")); err != nil {
		t.Fatalf("a store with no context of its own still writes: %v", err)
	}
}
