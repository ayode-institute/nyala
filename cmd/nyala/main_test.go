// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ayode-institute/nyala"
)

// withMemoryStore points the CLI at an in-memory store for the duration of a
// test, so the contract under test is the flag surface and the behaviour rather
// than the backend.
func withMemoryStore(t *testing.T) {
	t.Helper()
	previous := openStore
	// One store for the whole test: separate CLI invocations are separate
	// processes in reality and must see the same durable state.
	store := nyala.NewMemory()
	openStore = func(string, ...nyala.SassabyOption) (nyala.Store, error) { return store, nil }
	t.Cleanup(func() { openStore = previous })
}

// capture runs the CLI and returns what it wrote to stdout.
func capture(t *testing.T, args ...string) (string, error) {
	t.Helper()
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = write
	defer func() { os.Stdout = stdout }()
	runErr := run(args)
	_ = write.Close()
	body, _ := io.ReadAll(read)
	os.Stdout = stdout
	return string(body), runErr
}

func TestCLIEnqueueStatusPeek(t *testing.T) {
	withMemoryStore(t)
	payload := filepath.Join(t.TempDir(), "payload.json")
	if err := os.WriteFile(payload, []byte(`{"hello":"world"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := capture(t, "enqueue", "--store-root", "/unused", "--partition", "issue:o/p#1",
		"--kind", "announce", "--payload", payload, "--idempotency-key", "k1")
	if err != nil {
		t.Fatalf("enqueue error = %v", err)
	}
	var enqueued struct {
		Partition string `json:"partition"`
		Seq       uint64 `json:"seq"`
	}
	if err := json.Unmarshal([]byte(out), &enqueued); err != nil {
		t.Fatalf("enqueue output = %q: %v", out, err)
	}
	if enqueued.Partition != "issue:o/p#1" || enqueued.Seq != 0 {
		t.Fatalf("enqueued = %+v", enqueued)
	}

	out, err = capture(t, "status", "--store-root", "/unused", "--json", "--partition", "issue:o/p#1")
	if err != nil {
		t.Fatalf("status error = %v", err)
	}
	if !strings.Contains(out, `"depth": 1`) {
		t.Fatalf("status = %q, want a depth of one", out)
	}

	out, err = capture(t, "peek", "--store-root", "/unused", "--partition", "issue:o/p#1")
	if err != nil {
		t.Fatalf("peek error = %v", err)
	}
	if !strings.Contains(out, "announce") {
		t.Fatalf("peek = %q, want the queued kind", out)
	}
}

func TestCLIWorkDrainsADeclaredHandler(t *testing.T) {
	withMemoryStore(t)
	handlers := filepath.Join(t.TempDir(), "handlers.json")
	if err := os.WriteFile(handlers, []byte(`[{"kind":"announce","program":"/bin/true"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := capture(t, "enqueue", "--store-root", "/unused", "--partition", "p", "--kind", "announce"); err != nil {
		t.Fatalf("enqueue error = %v", err)
	}
	out, err := capture(t, "work", "--store-root", "/unused", "--handlers", handlers, "--once", "--partitions", "p")
	if err != nil {
		t.Fatalf("work error = %v\n%s", err, out)
	}
	if !strings.Contains(out, `"Settled": 1`) {
		t.Fatalf("work = %q, want one settled job", out)
	}
}

// A job whose kind no handler declares is dead-lettered and can be requeued by
// the CLI, which is the operator's whole recovery path.
func TestCLIDeadLetterAndRequeue(t *testing.T) {
	withMemoryStore(t)
	handlers := filepath.Join(t.TempDir(), "handlers.json")
	if err := os.WriteFile(handlers, []byte(`[{"kind":"announce","program":"/bin/true"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := capture(t, "enqueue", "--store-root", "/unused", "--partition", "p", "--kind", "unknown"); err != nil {
		t.Fatalf("enqueue error = %v", err)
	}
	if _, err := capture(t, "work", "--store-root", "/unused", "--handlers", handlers, "--once", "--partitions", "p"); err != nil {
		t.Fatalf("work error = %v", err)
	}
	out, err := capture(t, "peek", "--store-root", "/unused", "--partition", "p", "--dlq", "--json")
	if err != nil {
		t.Fatalf("peek --dlq error = %v", err)
	}
	if !strings.Contains(out, "no handler declared") {
		t.Fatalf("dead letter = %q, want the reason", out)
	}
	out, err = capture(t, "dlq", "retry", "--store-root", "/unused", "--partition", "p", "--seq", "0")
	if err != nil {
		t.Fatalf("dlq retry error = %v", err)
	}
	if !strings.Contains(out, `"seq": 1`) {
		t.Fatalf("requeued = %q, want the tail sequence", out)
	}
	if out, _ := capture(t, "peek", "--store-root", "/unused", "--partition", "p", "--dlq", "--json"); strings.Contains(out, "no handler declared") {
		t.Fatalf("the dead letter survived the requeue: %q", out)
	}
}

func TestCLIDiscardDeadLetter(t *testing.T) {
	withMemoryStore(t)
	handlers := filepath.Join(t.TempDir(), "handlers.json")
	if err := os.WriteFile(handlers, []byte(`[{"kind":"announce","program":"/bin/true"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := capture(t, "enqueue", "--store-root", "/unused", "--partition", "p", "--kind", "unknown"); err != nil {
		t.Fatalf("enqueue error = %v", err)
	}
	if _, err := capture(t, "work", "--store-root", "/unused", "--handlers", handlers, "--once", "--partitions", "p"); err != nil {
		t.Fatalf("work error = %v", err)
	}
	out, err := capture(t, "dlq", "discard", "--store-root", "/unused", "--partition", "p", "--seq", "0")
	if err != nil {
		t.Fatalf("dlq discard error = %v", err)
	}
	if !strings.Contains(out, `"discarded": true`) {
		t.Fatalf("discard output = %q, want discarded true", out)
	}
	if out, _ := capture(t, "peek", "--store-root", "/unused", "--partition", "p", "--dlq", "--json"); strings.Contains(out, "no handler declared") {
		t.Fatalf("the dead letter survived the discard: %q", out)
	}
	if out, err := capture(t, "status", "--store-root", "/unused", "--json", "--partition", "p"); err != nil || !strings.Contains(out, `"deadLetter": 0`) || !strings.Contains(out, `"depth": 0`) {
		t.Fatalf("status after discard = %q, err=%v", out, err)
	}
	if _, err := capture(t, "dlq", "discard", "--store-root", "/unused", "--partition", "p", "--seq", "0"); err == nil {
		t.Fatal("second discard of the same entry succeeded, want ErrNoJob")
	}
}

func TestCLIRepairReportsAndAppliesOrphans(t *testing.T) {
	store := nyala.NewMemory()
	previous := openStore
	openStore = func(string, ...nyala.SassabyOption) (nyala.Store, error) { return store, nil }
	t.Cleanup(func() { openStore = previous })
	if _, err := store.CAS("queue/p/@state", "", []byte(`{"version":1,"headSeq":2,"nextSeq":2}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CAS("queue/p/@0000000000000001", "", []byte(`{"id":"old","seq":1,"kind":"work"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CAS("queue/p/@0000000000000002", "", []byte(`{"id":"orphan","seq":2,"kind":"work"}`)); err != nil {
		t.Fatal(err)
	}
	out, err := capture(t, "repair", "--store-root", "/unused", "--partition", "p", "--json")
	if err != nil {
		t.Fatalf("repair dry-run error = %v", err)
	}
	if !strings.Contains(out, "delete-stale") || !strings.Contains(out, "delete-orphan") || !strings.Contains(out, `"removed": 0`) {
		t.Fatalf("dry-run report = %q", out)
	}
	if data, _, err := store.Read("queue/p/@0000000000000002"); err != nil || data == nil {
		t.Fatalf("dry-run removed orphan: %q %v", data, err)
	}
	out, err = capture(t, "repair", "--store-root", "/unused", "--partition", "p", "--apply", "--json")
	if err != nil {
		t.Fatalf("repair apply error = %v", err)
	}
	if !strings.Contains(out, `"removed": 2`) {
		t.Fatalf("apply report = %q", out)
	}
	if data, _, _ := store.Read("queue/p/@0000000000000002"); data != nil {
		t.Fatalf("orphan survived apply: %q", data)
	}
}
