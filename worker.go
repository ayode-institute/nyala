// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FatalExitCode is the exit status a handler uses to say "this will never work".
// Every other non-zero status is retried. The convention exists so a handler does
// not need to understand the queue to refuse a poison job.
const FatalExitCode = 2

// Handler declares how one kind of job is executed. The declaration, not the
// payload, decides which program runs: a payload can never name an executable.
type Handler struct {
	// Kind is the job kind this handler serves.
	Kind string `json:"kind"`
	// Program is the executable, resolved by the operating system's PATH if not
	// absolute.
	Program string `json:"program"`
	// Args are fixed arguments. They are not expanded and never come from a
	// payload.
	Args []string `json:"args,omitempty"`
	// TTL bounds one execution: the worker stops the handler at this deadline.
	// The claim lease is the queue's TTL, not this value.
	TTL time.Duration `json:"-"`
	// TTLSecs carries TTL through JSON configuration.
	TTLSecs int `json:"ttlSeconds,omitempty"`
	// MaxAttempts overrides the queue's limit for this kind.
	MaxAttempts int `json:"maxAttempts,omitempty"`
	// Env is extra environment for the program.
	Env []string `json:"env,omitempty"`
}

func (h Handler) ttl(fallback time.Duration) time.Duration {
	if h.TTL > 0 {
		return h.TTL
	}
	if h.TTLSecs > 0 {
		return time.Duration(h.TTLSecs) * time.Second
	}
	return fallback
}

// Registry is the declared set of handlers, keyed by job kind.
type Registry map[string]Handler

// Add declares a handler.
func (r Registry) Add(h Handler) error {
	if strings.TrimSpace(h.Kind) == "" {
		return fmt.Errorf("nyala: a handler needs a kind")
	}
	if strings.TrimSpace(h.Program) == "" {
		return fmt.Errorf("nyala: handler %q needs a program", h.Kind)
	}
	if _, exists := r[h.Kind]; exists {
		return fmt.Errorf("nyala: handler %q is declared twice", h.Kind)
	}
	r[h.Kind] = h
	return nil
}

// LoadRegistry reads a JSON array of handlers.
func LoadRegistry(path string) (Registry, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	registry, err := parseRegistry(body)
	if err != nil {
		return nil, fmt.Errorf("nyala: %s: %v", path, err)
	}
	return registry, nil
}

// parseRegistry decodes and validates one complete handlers document. A caller
// may replace the live registry only after this returns without error, so a
// malformed rewrite can never partially replace the previous registry.
func parseRegistry(body []byte) (Registry, error) {
	var declared []Handler
	if err := json.Unmarshal(body, &declared); err != nil {
		return nil, err
	}
	registry := Registry{}
	for _, handler := range declared {
		if err := registry.Add(handler); err != nil {
			return nil, err
		}
	}
	return registry, nil
}

// Runner executes one handler for one job. It exists so the worker's behaviour —
// claiming, settling, shutting down — can be tested without spawning processes.
type Runner interface {
	// Run executes the handler and reports the outcome: a nil error means the
	// job succeeded; an ExitError means the handler refused it, with the code
	// deciding whether the queue retries.
	Run(ctx context.Context, handler Handler, job Job) error
}

// ExitError is a handler that ran and refused the job.
type ExitError struct {
	// Code is the process exit status; FatalExitCode means "never retry".
	Code int
	// Output is the tail of the handler's output, kept for the dead letter.
	Output string
}

func (e *ExitError) Error() string {
	if e.Output == "" {
		return fmt.Sprintf("nyala: handler exited %d", e.Code)
	}
	return fmt.Sprintf("nyala: handler exited %d: %s", e.Code, e.Output)
}

// Retryable reports whether the queue should try this failure again.
func (e *ExitError) Retryable() bool { return e.Code != FatalExitCode }

// ExecRunner runs handlers as processes: the job's payload on stdin, the job's
// identity in the environment.
type ExecRunner struct {
	// Stdout and Stderr are the handler's streams, defaulting to the worker's.
	Stdout io.Writer
	Stderr io.Writer
}

// Run starts the declared program with the payload on stdin.
func (r ExecRunner) Run(ctx context.Context, handler Handler, job Job) error {
	command := exec.CommandContext(ctx, handler.Program, handler.Args...)
	command.Env = append(os.Environ(),
		"NYALA_JOB_ID="+job.ID,
		"NYALA_PARTITION="+job.Partition,
		"NYALA_KIND="+job.Kind,
		fmt.Sprintf("NYALA_ATTEMPT=%d", job.Attempts),
		"NYALA_IDEMPOTENCY_KEY="+job.IdempotencyKey,
	)
	command.Env = append(command.Env, handler.Env...)
	command.Stdin = bytes.NewReader(job.Payload)
	stdout, stderr := r.Stdout, r.Stderr
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	var captured bytes.Buffer
	command.Stdout = io.MultiWriter(stdout, &captured)
	command.Stderr = io.MultiWriter(stderr, &captured)
	if err := command.Run(); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			return &ExitError{Code: exit.ExitCode(), Output: tail(captured.String(), 2000)}
		}
		return err
	}
	return nil
}

// Worker drains partitions and executes the jobs it claims.
type Worker struct {
	Queue    *Queue
	Registry Registry
	// registryMu guards Registry so a handler-file reload can swap the whole
	// registry while in-flight jobs keep the handler they claimed.
	registryMu sync.RWMutex
	// Owner identifies this worker in a lease. Two workers must never share one.
	Owner string
	// Concurrency is how many jobs this worker runs at once.
	Concurrency int
	// Partitions, when set, restricts the worker to these partitions; otherwise
	// it drains every partition the store knows.
	Partitions []string
	// Runner executes the handlers; ExecRunner is the default.
	Runner Runner
	// Logf receives one line per settled job.
	Logf func(format string, args ...any)
}

// Jobs is the outcome of one drain pass, for a supervisor and for tests.
type Jobs struct {
	Claimed int
	Settled int
	Failed  int
}

// Run drains until the context is cancelled. A pass with nothing claimable is a
// normal idle: the worker sleeps briefly and looks again, which is also how an
// expired lease is noticed.
func (w *Worker) Run(ctx context.Context) error {
	if w.Concurrency < 1 {
		w.Concurrency = 1
	}
	if w.Runner == nil {
		w.Runner = ExecRunner{}
	}
	if w.Logf == nil {
		w.Logf = func(string, ...any) {}
	}
	sem := make(chan struct{}, w.Concurrency)
	var inflight sync.WaitGroup
	for {
		if err := ctx.Err(); err != nil {
			break
		}
		worked, err := w.drainOnce(ctx, sem, &inflight, &counters{})
		if err != nil {
			return err
		}
		if !worked {
			select {
			case <-ctx.Done():
			case <-time.After(w.idleDelay()):
			}
		}
	}
	inflight.Wait()
	return nil
}

// Drain runs one pass and returns without waiting, for a supervisor that drives
// the loop itself.
func (w *Worker) Drain(ctx context.Context) (Jobs, error) {
	if w.Concurrency < 1 {
		w.Concurrency = 1
	}
	if w.Runner == nil {
		w.Runner = ExecRunner{}
	}
	if w.Logf == nil {
		w.Logf = func(string, ...any) {}
	}
	sem := make(chan struct{}, w.Concurrency)
	var inflight sync.WaitGroup
	counts := &counters{}
	if _, err := w.drainOnce(ctx, sem, &inflight, counts); err != nil {
		return counts.jobs(), err
	}
	inflight.Wait()
	return counts.jobs(), nil
}

// counters record what one drain did, for Drain and for a supervisor.
type counters struct {
	claimed atomic.Int64
	settled atomic.Int64
	failed  atomic.Int64
}

func (c *counters) jobs() Jobs {
	return Jobs{Claimed: int(c.claimed.Load()), Settled: int(c.settled.Load()), Failed: int(c.failed.Load())}
}

func (w *Worker) drainOnce(ctx context.Context, sem chan struct{}, inflight *sync.WaitGroup, counts *counters) (bool, error) {
	partitions, err := w.partitions(ctx)
	if err != nil {
		return false, err
	}
	worked := false
	for _, partition := range partitions {
		if err := ctx.Err(); err != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return worked, nil
		}
		job, err := w.Queue.Claim(ctx, partition, w.Owner)
		if err != nil {
			<-sem
			if errors.Is(err, ErrNoJob) {
				continue
			}
			return worked, err
		}
		worked = true
		counts.claimed.Add(1)
		inflight.Add(1)
		go func(job Job) {
			defer inflight.Done()
			defer func() { <-sem }()
			w.settle(ctx, job, counts)
		}(job)
	}
	return worked, nil
}

// SetRegistry replaces the declared handler registry atomically. In-flight jobs
// keep the handler they already claimed; later claims see the new registry.
func (w *Worker) SetRegistry(registry Registry) {
	w.registryMu.Lock()
	w.Registry = registry
	w.registryMu.Unlock()
}

// handlerFor returns the current declaration for a job kind.
func (w *Worker) handlerFor(kind string) (Handler, bool) {
	w.registryMu.RLock()
	defer w.registryMu.RUnlock()
	handler, declared := w.Registry[kind]
	return handler, declared
}

// settle executes one claimed job and records its outcome.
func (w *Worker) settle(ctx context.Context, job Job, counts *counters) {
	handler, declared := w.handlerFor(job.Kind)
	if !declared {
		// An undeclared kind is a configuration defect, not a job failure: refuse
		// it fatally so it lands in the dead letter naming the reason.
		_ = w.Queue.Retry(ctx, job.Partition, job, w.Owner, "no handler declared for kind "+job.Kind, false)
		counts.failed.Add(1)
		w.Logf("job %s partition %s: no handler for kind %q", job.ID, job.Partition, job.Kind)
		return
	}
	runCtx, cancel := context.WithTimeout(ctx, handler.ttl(w.Queue.TTL()))
	defer cancel()
	err := w.Runner.Run(runCtx, handler, job)
	if err == nil {
		if ackErr := w.Queue.Ack(context.WithoutCancel(ctx), job.Partition, job, w.Owner); ackErr != nil {
			counts.failed.Add(1)
			w.Logf("job %s partition %s: ack refused: %v", job.ID, job.Partition, ackErr)
			return
		}
		counts.settled.Add(1)
		w.Logf("job %s partition %s: done", job.ID, job.Partition)
		return
	}
	retryable := true
	var exit *ExitError
	if errors.As(err, &exit) {
		retryable = exit.Retryable()
	}
	job.LastError = err.Error()
	// A cancelled run is a shutdown, not a failure: give the job back at once,
	// with no backoff, rather than leaving it under a lease until the deadline
	// passes.
	if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
		if releaseErr := w.Queue.Release(context.WithoutCancel(ctx), job.Partition, job, w.Owner); releaseErr != nil {
			w.Logf("job %s partition %s: release refused: %v", job.ID, job.Partition, releaseErr)
			return
		}
		w.Logf("job %s partition %s: released on shutdown", job.ID, job.Partition)
		return
	}
	counts.failed.Add(1)
	if retryErr := w.Queue.Retry(context.WithoutCancel(ctx), job.Partition, job, w.Owner, reasonFor(err), retryable); retryErr != nil {
		w.Logf("job %s partition %s: retry refused: %v", job.ID, job.Partition, retryErr)
		return
	}
	w.Logf("job %s partition %s: failed (retryable=%t): %v", job.ID, job.Partition, retryable, err)
}

func reasonFor(err error) string {
	var exit *ExitError
	if errors.As(err, &exit) {
		return fmt.Sprintf("exit %d", exit.Code)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline exceeded"
	}
	return "handler error"
}

func (w *Worker) partitions(ctx context.Context) ([]string, error) {
	if len(w.Partitions) > 0 {
		partitions := append([]string(nil), w.Partitions...)
		sort.Strings(partitions)
		return partitions, nil
	}
	return w.Queue.Partitions(ctx)
}

func (w *Worker) idleDelay() time.Duration {
	delay := w.Queue.TTL() / 6
	if delay < 50*time.Millisecond {
		delay = 50 * time.Millisecond
	}
	if delay > 5*time.Second {
		delay = 5 * time.Second
	}
	return delay
}

func tail(text string, limit int) string {
	text = strings.TrimSpace(text)
	if len(text) <= limit {
		return text
	}
	return text[len(text)-limit:]
}
