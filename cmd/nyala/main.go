// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Command nyala enqueues, inspects and executes durable jobs.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ayode-institute/nyala"
)

const usage = `nyala — durable, ordered, leased job execution.

usage:
  nyala enqueue --partition P --kind K [--payload FILE|-] [--idempotency-key K]
                [--available-in D] [--max-attempts N] [--store-root DIR]
  nyala peek    --partition P [--dlq] [--json] [--store-root DIR]
  nyala status  [--partition P] [--json] [--store-root DIR]
  nyala work    [--concurrency N] [--once] [--partitions P1,P2] --handlers FILE
                [--handlers-refresh D] [--store-root DIR]
  nyala dlq     retry|discard --partition P --seq N [--store-root DIR]
  nyala repair  [--partition P] [--json] [--apply] [--store-root DIR]

A store is required: --store-root names a mounted document store and
--sassaby-socket (or $SASSABY_SOCKET) names its control socket. The queue and
its dead letters live there, so nothing is remembered between invocations.
`

// openStore is a variable so a test can substitute an in-memory store: the CLI
// contract is the flag surface and the behaviour, not the backend.
var openStore = func(root string, options ...nyala.SassabyOption) (nyala.Store, error) {
	return nyala.OpenSassaby(root, options...)
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "nyala:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("a subcommand is required")
	}
	switch args[0] {
	case "enqueue":
		return runEnqueue(args[1:])
	case "peek":
		return runPeek(args[1:])
	case "status":
		return runStatus(args[1:])
	case "work":
		return runWork(args[1:])
	case "dlq":
		return runDLQ(args[1:])
	case "repair":
		return runRepair(args[1:])
	case "-h", "--help", "help":
		fmt.Print(usage)
		return nil
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

// queueFlags are the flags every subcommand shares.
type queueFlags struct {
	storeRoot     string
	sassabySocket string
	partition     string
}

func bind(fs *flag.FlagSet, storeOnly bool) *queueFlags {
	values := &queueFlags{}
	fs.StringVar(&values.storeRoot, "store-root", os.Getenv("NYALA_STORE_ROOT"), "mounted document store root (or $NYALA_STORE_ROOT)")
	fs.StringVar(&values.sassabySocket, "sassaby-socket", os.Getenv("SASSABY_SOCKET"), "Sassaby control socket (or $SASSABY_SOCKET)")
	if !storeOnly {
		fs.StringVar(&values.partition, "partition", "", "partition name")
	}
	return values
}

func openQueue(fs *flag.FlagSet, values *queueFlags, options ...nyala.Option) (*nyala.Queue, error) {
	if strings.TrimSpace(values.storeRoot) == "" {
		fs.Usage()
		return nil, fmt.Errorf("--store-root is required (or set NYALA_STORE_ROOT)")
	}
	storeOptions := []nyala.SassabyOption{}
	if strings.TrimSpace(values.sassabySocket) != "" {
		storeOptions = append(storeOptions, nyala.WithControlSocket(values.sassabySocket))
	}
	store, err := openStore(values.storeRoot, storeOptions...)
	if err != nil {
		return nil, err
	}
	if _, ok := store.(nyala.Transactor); !ok {
		return nil, fmt.Errorf("%w: pass --sassaby-socket or set SASSABY_SOCKET", nyala.ErrTransactionUnsupported)
	}
	return nyala.New(store, options...), nil
}

func runEnqueue(args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, false)
	kind := fs.String("kind", "", "handler kind")
	payloadPath := fs.String("payload", "", "payload file, or - for stdin")
	idempotency := fs.String("idempotency-key", "", "idempotency key for the handler")
	availableIn := fs.Duration("available-in", 0, "delay before the job is claimable")
	maxAttempts := fs.Int("max-attempts", 0, "claims allowed before the dead letter")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *kind == "" || values.partition == "" {
		return fmt.Errorf("--partition and --kind are required")
	}
	options := []nyala.Option{}
	if *maxAttempts > 0 {
		options = append(options, nyala.WithMaxAttempts(*maxAttempts))
	}
	queue, err := openQueue(fs, values, options...)
	if err != nil {
		return err
	}
	var payload []byte
	if *payloadPath != "" {
		if *payloadPath == "-" {
			payload, err = readAll(os.Stdin)
		} else {
			payload, err = os.ReadFile(*payloadPath)
		}
		if err != nil {
			return err
		}
	}
	job, err := queue.EnqueueAfter(context.Background(), values.partition, nyala.Job{
		Kind:           *kind,
		Payload:        payload,
		IdempotencyKey: *idempotency,
	}, *availableIn)
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{"partition": job.Partition, "seq": job.Seq, "id": job.ID})
}

func runPeek(args []string) error {
	fs := flag.NewFlagSet("peek", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, false)
	jsonOut := fs.Bool("json", false, "print JSON")
	dlq := fs.Bool("dlq", false, "show the dead-letter queue instead")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if values.partition == "" {
		return fmt.Errorf("--partition is required")
	}
	queue, err := openQueue(fs, values)
	if err != nil {
		return err
	}
	if *dlq {
		items, err := queue.DeadLetters(context.Background(), values.partition)
		if err != nil {
			return err
		}
		if *jsonOut {
			return writeJSON(items)
		}
		for _, item := range items {
			fmt.Printf("%d\t%s\t%s\t%d\t%s\n", item.Seq, item.Kind, item.Reason, item.Attempts, item.LastError)
		}
		return nil
	}
	jobs, err := queue.Peek(context.Background(), values.partition)
	if err != nil {
		return err
	}
	if *jsonOut {
		return writeJSON(jobs)
	}
	for _, job := range jobs {
		fmt.Printf("%d\t%s\tattempts=%d\t%s\n", job.Seq, job.Kind, job.Attempts, job.ID)
	}
	return nil
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, false)
	jsonOut := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	queue, err := openQueue(fs, values)
	if err != nil {
		return err
	}
	ctx := context.Background()
	partitions := []string{values.partition}
	if values.partition == "" {
		partitions, err = queue.Partitions(ctx)
		if err != nil {
			return err
		}
	}
	statuses := make([]nyala.Status, 0, len(partitions))
	for _, partition := range partitions {
		status, err := queue.Status(ctx, partition)
		if err != nil {
			return err
		}
		statuses = append(statuses, status)
	}
	if *jsonOut {
		return writeJSON(statuses)
	}
	if len(statuses) == 0 {
		fmt.Println("no partitions")
		return nil
	}
	for _, status := range statuses {
		fmt.Printf("%-40s depth=%-4d inflight=%-2d dlq=%-3d oldest=%s\n",
			status.Partition, status.Depth, status.Inflight, status.DeadLetter, age(status.OldestEnqueuedAt))
	}
	return nil
}

func runWork(args []string) error {
	fs := flag.NewFlagSet("work", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, true)
	handlersPath := fs.String("handlers", "", "JSON array of declared handlers (required)")
	handlersRefresh := fs.Duration("handlers-refresh", time.Second, "handlers file poll interval; 0 disables reload")
	concurrency := fs.Int("concurrency", 1, "jobs run at once")
	once := fs.Bool("once", false, "drain one pass and exit")
	partitionList := fs.String("partitions", "", "comma-separated partitions; default every partition")
	owner := fs.String("owner", "", "lease owner; defaults to host:pid")
	ttl := fs.Duration("ttl", 0, "claim lifetime; default per handler")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *handlersPath == "" {
		return fmt.Errorf("--handlers is required: a job kind never selects its own program")
	}
	if *handlersRefresh < 0 {
		return fmt.Errorf("--handlers-refresh must not be negative")
	}
	registry, err := nyala.LoadRegistry(*handlersPath)
	if err != nil {
		return err
	}
	options := []nyala.Option{}
	if *ttl > 0 {
		options = append(options, nyala.WithTTL(*ttl))
	}
	queue, err := openQueue(fs, values, options...)
	if err != nil {
		return err
	}
	worker := &nyala.Worker{
		Queue:       queue,
		Registry:    registry,
		Owner:       *owner,
		Concurrency: *concurrency,
		Runner:      nyala.ExecRunner{},
		Logf:        func(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) },
	}
	if worker.Owner == "" {
		host, _ := os.Hostname()
		worker.Owner = fmt.Sprintf("%s:%d", host, os.Getpid())
	}
	if *partitionList != "" {
		for _, partition := range strings.Split(*partitionList, ",") {
			if trimmed := strings.TrimSpace(partition); trimmed != "" {
				worker.Partitions = append(worker.Partitions, trimmed)
			}
		}
	}
	if *once {
		jobs, err := worker.Drain(context.Background())
		if err != nil {
			return err
		}
		return writeJSON(jobs)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *handlersRefresh > 0 {
		go func() {
			if err := worker.WatchHandlers(ctx, *handlersPath, *handlersRefresh); err != nil {
				fmt.Fprintf(os.Stderr, "nyala: handlers watch: %v\n", err)
			}
		}()
	}
	return worker.Run(ctx)
}

func runDLQ(args []string) error {
	if len(args) == 0 || (args[0] != "retry" && args[0] != "discard") {
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("dlq needs the retry or discard subcommand")
	}
	action := args[0]
	fs := flag.NewFlagSet("dlq "+action, flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, false)
	seq := fs.Uint64("seq", 0, "sequence of the dead letter to "+action)
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if values.partition == "" {
		return fmt.Errorf("--partition is required")
	}
	queue, err := openQueue(fs, values)
	if err != nil {
		return err
	}
	if action == "discard" {
		if err := queue.Discard(context.Background(), values.partition, *seq); err != nil {
			return err
		}
		return writeJSON(map[string]any{"partition": values.partition, "seq": *seq, "discarded": true})
	}
	job, err := queue.Requeue(context.Background(), values.partition, *seq)
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{"partition": job.Partition, "seq": job.Seq, "id": job.ID})
}

func runRepair(args []string) error {
	fs := flag.NewFlagSet("repair", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	values := bind(fs, false)
	jsonOut := fs.Bool("json", false, "print the repair report as JSON")
	apply := fs.Bool("apply", false, "delete reported orphan and stale item documents")
	if err := fs.Parse(args); err != nil {
		return err
	}
	queue, err := openQueue(fs, values)
	if err != nil {
		return err
	}
	report, err := queue.Repair(context.Background(), values.partition, *apply)
	if err != nil {
		return err
	}
	if *jsonOut {
		if err := writeJSON(report); err != nil {
			return err
		}
	} else {
		for _, action := range report.Actions {
			fmt.Printf("%s\tseq=%d\t%s\t%s\treason=%s\n", action.Partition, action.Seq, action.Name, action.Action, action.Reason)
		}
		if len(report.Actions) == 0 {
			fmt.Println("no repair actions")
		} else {
			fmt.Printf("actions=%d removed=%d refused=%d apply=%t\n", len(report.Actions), report.Removed, report.Refused, report.Apply)
		}
	}
	if report.Refused > 0 {
		return fmt.Errorf("%w: repair refused %d unsafe finding(s)", nyala.ErrCorrupt, report.Refused)
	}
	return nil
}

func writeJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func age(when time.Time) string {
	if when.IsZero() {
		return "-"
	}
	return time.Since(when).Truncate(time.Second).String()
}

func readAll(file *os.File) ([]byte, error) {
	return io.ReadAll(file)
}
