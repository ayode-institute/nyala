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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// scriptRunner executes handlers by looking the kind up in a table of functions,
// so a test can decide what a job does without spawning a process.
type scriptRunner struct {
	mu      sync.Mutex
	program []string // program and args the runner was handed, in order
	calls   int
	run     func(ctx context.Context, handler Handler, job Job) error
}

func (r *scriptRunner) Run(ctx context.Context, handler Handler, job Job) error {
	r.mu.Lock()
	r.calls++
	r.program = append(append([]string(nil), r.program...), handler.Program)
	r.mu.Unlock()
	if r.run == nil {
		return nil
	}
	return r.run(ctx, handler, job)
}

func (r *scriptRunner) programs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.program...)
}

func testWorker(q *Queue, runner Runner) *Worker {
	registry := Registry{}
	_ = registry.Add(Handler{Kind: "work", Program: "/declared/handler", TTL: 5 * time.Second})
	return &Worker{Queue: q, Registry: registry, Owner: "worker-1", Concurrency: 1, Runner: runner}
}

// SEMANTICS.md W1: a pass with nothing claimable is a normal idle — no error, no
// spin, and the job is still there afterwards.
func TestW1IdleTickIsNormal(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	worker := testWorker(q, &scriptRunner{})

	empty, err := worker.Drain(context.Background())
	if err != nil {
		t.Fatalf("Drain() on an empty queue error = %v", err)
	}
	if empty.Claimed != 0 {
		t.Fatalf("claimed %d on an empty queue", empty.Claimed)
	}

	enqueue(t, q, "p", "work")
	worker.Runner = &scriptRunner{run: func(ctx context.Context, h Handler, j Job) error {
		// Hold the head under a live lease that this worker will not settle.
		return &ExitError{Code: FatalExitCode, Output: "refused"}
	}}
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	// The head was settled fatally, so the queue is drained again: still no error.
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("second Drain() error = %v", err)
	}
}

// SEMANTICS.md W2: a crash between execution and ack causes redelivery, in the
// same position, once the lease lapses.
//
// A process that dies carries no record of what it did, so the observable event
// is a claim that is never settled. The test claims as a worker would, abandons
// the claim as a crash would, and then requires a real worker to deliver the same
// sequence again.
func TestW2CrashMidJobRedeliversInPlace(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	first := enqueue(t, q, "p", "work")

	claimed, err := q.Claim(context.Background(), "p", "worker-1")
	if err != nil {
		t.Fatalf("claim error = %v", err)
	}
	if claimed.Seq != first.Seq {
		t.Fatalf("claimed seq %d, want %d", claimed.Seq, first.Seq)
	}

	// Inside the lease another worker must not take it.
	other := testWorker(q, &scriptRunner{})
	other.Owner = "worker-2"
	if jobs, _ := q.Peek(context.Background(), "p"); len(jobs) != 1 || jobs[0].Seq != first.Seq {
		t.Fatalf("queue = %+v, want the unsettled job still there", jobs)
	}
	if running, _ := other.Drain(context.Background()); running.Claimed != 0 {
		t.Fatalf("a second worker claimed inside the lease: %+v", running)
	}

	// The lease lapses: the same job, in the same position, is delivered again.
	clock.Advance(31 * time.Second)
	delivered := make(chan Job, 1)
	other.Runner = &scriptRunner{run: func(ctx context.Context, h Handler, j Job) error {
		delivered <- j
		return nil
	}}
	if _, err := other.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() after the lease lapsed error = %v", err)
	}
	select {
	case job := <-delivered:
		if job.Seq != first.Seq {
			t.Fatalf("redelivered seq %d, want %d", job.Seq, first.Seq)
		}
		if job.Attempts != 2 {
			t.Fatalf("redelivered attempts = %d, want 2", job.Attempts)
		}
	default:
		t.Fatal("the job was not redelivered after the lease lapsed")
	}
}

// SEMANTICS.md W3: graceful shutdown stops claiming, settles what is in flight,
// and exits promptly — a cancelled run gives its job back rather than sitting
// under a lease.
func TestW3ShutdownSettlesInFlight(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "work")

	started := make(chan struct{})
	worker := testWorker(q, &scriptRunner{run: func(ctx context.Context, h Handler, j Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}})
	worker.Concurrency = 1
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler never started")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run() did not return after cancellation")
	}
	// The job must be back in the queue, claimable immediately: no lease left
	// behind by the shutdown.
	jobs, err := q.Peek(context.Background(), "p")
	if err != nil || len(jobs) != 1 {
		t.Fatalf("queue after shutdown = %+v, %v; want the job back", jobs, err)
	}
	claimed, err := q.Claim(context.Background(), "p", "worker-9")
	if err != nil {
		t.Fatalf("claim after shutdown error = %v", err)
	}
	if claimed.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", claimed.Attempts)
	}
}

// SEMANTICS.md W4: handlers are declared, not supplied — a payload cannot name a
// program.
func TestW4PayloadCannotNameAProgram(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	if _, err := q.Enqueue(context.Background(), "p", Job{
		Kind:    "work",
		Payload: []byte(`{"program":"/bin/sh","args":["-c","touch /tmp/nyala-injected"]}`),
	}); err != nil {
		t.Fatalf("Enqueue() error = %v", err)
	}
	runner := &scriptRunner{}
	worker := testWorker(q, runner)
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	programs := runner.programs()
	if len(programs) != 1 || programs[0] != "/declared/handler" {
		t.Fatalf("programs run = %v, want only the declared handler", programs)
	}
}

// An undeclared kind is a configuration defect and must land in the dead letter
// naming it, rather than retrying forever.
func TestUndeclaredKindIsDeadLettered(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "nobody-handles-this")
	worker := testWorker(q, &scriptRunner{})
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	letters, err := q.DeadLetters(context.Background(), "p")
	if err != nil {
		t.Fatalf("DeadLetters() error = %v", err)
	}
	if len(letters) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(letters))
	}
	if letters[0].Reason != "no handler declared for kind nobody-handles-this" {
		t.Fatalf("reason = %q", letters[0].Reason)
	}
}

// A handler that exits fatally is dead-lettered with its output; a handler that
// exits otherwise is retried with backoff.
func TestHandlerExitCodesDecide(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	enqueue(t, q, "p", "work")

	worker := testWorker(q, &scriptRunner{run: func(ctx context.Context, h Handler, j Job) error {
		return &ExitError{Code: FatalExitCode, Output: "config missing"}
	}})
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	letters, _ := q.DeadLetters(context.Background(), "p")
	if len(letters) != 1 || letters[0].LastError == "" {
		t.Fatalf("dead letters = %+v, want one with its output", letters)
	}

	enqueue(t, q, "p", "work")
	worker.Runner = &scriptRunner{run: func(ctx context.Context, h Handler, j Job) error {
		return &ExitError{Code: 1, Output: "transient"}
	}}
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() error = %v", err)
	}
	if jobs, _ := q.Peek(context.Background(), "p"); len(jobs) != 1 || jobs[0].Attempts != 1 {
		t.Fatalf("queue = %+v, want the transient failure retried in place", jobs)
	}
	if _, err := q.Claim(context.Background(), "p", "w"); !errors.Is(err, ErrNoJob) {
		t.Fatalf("claim before the backoff = %v, want ErrNoJob", err)
	}
}

// waitLog waits for one worker log line containing the wanted substring.
func waitLog(t *testing.T, logs <-chan string, wanted string) string {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case line := <-logs:
			if strings.Contains(line, wanted) {
				return line
			}
		case <-deadline:
			t.Fatalf("timed out waiting for log %q", wanted)
		}
	}
}

// SEMANTICS.md W5: a running worker reloads its handlers file only after the
// new document parses completely, and a malformed rewrite keeps the last valid
// registry active.
func TestW5RegistryReloadsOnChange(t *testing.T) {
	clock := newClock()
	q := newQueue(clock)
	path := filepath.Join(t.TempDir(), "handlers.json")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write handlers: %v", err)
		}
	}
	write(`[{"kind":"old","program":"/declared/old"}]`)
	registry, err := LoadRegistry(path)
	if err != nil {
		t.Fatalf("LoadRegistry() error = %v", err)
	}
	// A rewrite between the caller's load and the watcher's start must be
	// applied on convergence rather than mistaken for the baseline.
	write(`[{"kind":"new","program":"/declared/new"}]`)
	runner := &scriptRunner{}
	logs := make(chan string, 32)
	worker := &Worker{
		Queue:       q,
		Registry:    registry,
		Owner:       "worker-1",
		Concurrency: 1,
		Runner:      runner,
		Logf: func(format string, args ...any) {
			logs <- fmt.Sprintf(format, args...)
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.WatchHandlers(ctx, path, 10*time.Millisecond) }()
	waitLog(t, logs, "watching for changes")
	enqueue(t, q, "p", "new")
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() after startup convergence error = %v", err)
	}
	if programs := runner.programs(); len(programs) != 1 || programs[0] != "/declared/new" {
		t.Fatalf("programs after startup convergence = %v, want [/declared/new]", programs)
	}

	// A valid rewrite becomes the live registry for subsequent claims.
	write(`[{"kind":"newer","program":"/declared/newer"}]`)
	waitLog(t, logs, "reloaded 1 handler(s)")
	enqueue(t, q, "p", "newer")
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() after reload error = %v", err)
	}
	if programs := runner.programs(); len(programs) != 2 || programs[1] != "/declared/newer" {
		t.Fatalf("programs after reload = %v, want [/declared/new /declared/newer]", programs)
	}

	// A malformed rewrite is refused and the last valid registry still serves.
	write(`[{"kind":"newer","program":"/declared/first"},{"kind":"newer","program":"/declared/duplicate"}]`)
	waitLog(t, logs, "reload refused")
	enqueue(t, q, "p", "newer")
	if _, err := worker.Drain(context.Background()); err != nil {
		t.Fatalf("Drain() after refused reload error = %v", err)
	}
	programs := runner.programs()
	if len(programs) != 3 || programs[2] != "/declared/newer" {
		t.Fatalf("programs after refused reload = %v, want the last valid handler repeated", programs)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("WatchHandlers() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WatchHandlers() did not return after cancellation")
	}
}
