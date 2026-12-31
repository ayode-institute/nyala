// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"encoding/json"
	"errors"
	"time"
)

// ErrStale reports a compare-and-swap whose expected version no longer matches
// the stored document.
var ErrStale = errors.New("nyala: document version is stale")

// ErrNoJob reports that a partition has nothing claimable: it is empty, its next
// job is not yet due, or the head is held under a live lease.
var ErrNoJob = errors.New("nyala: nothing claimable")

// ErrDocumentAbsent reports that a transaction Get found no document. Store.Read
// represents absence as (nil, "", nil); a transaction read is strict so a
// missing document inside a planned batch cannot silently pass.
var ErrDocumentAbsent = errors.New("nyala: document is absent")

// ErrTransactionUnsupported reports a Store that cannot execute an atomic
// multi-document transaction.
var ErrTransactionUnsupported = errors.New("nyala: store does not support transactions")

// Store is the durable surface the queue needs. Every mutation that matters to
// ordering is a compare-and-swap, so two workers can never both win a claim.
type Store interface {
	// Read returns a document and its opaque version. An absent document is
	// (nil, "", nil): absence is a state, not an error.
	Read(path string) (data []byte, version string, err error)
	// CAS replaces a document only when its current version equals expected. An
	// empty expected means "create": it fails with ErrStale if the document
	// already exists. A version that no longer matches fails with ErrStale.
	CAS(path, expected string, data []byte) (version string, err error)
	// List returns the names directly under dir, sorted. An absent directory is
	// an empty list.
	List(dir string) ([]string, error)
	// Remove deletes a document. Removing an absent document is not an error.
	Remove(path string) error
}

// TxOpKind identifies one operation in an atomic transaction batch.
type TxOpKind string

const (
	// TxGet reads an existing document and its version.
	TxGet TxOpKind = "get"
	// TxCreate creates a document; it fails with ErrStale if it exists.
	TxCreate TxOpKind = "create"
	// TxPut replaces an existing document at the expected version.
	TxPut TxOpKind = "put"
	// TxAppend appends one JSONL record to an existing table (or creates it).
	// When ExpectedVersion is non-empty it must still name the table version
	// the caller read; an empty expected version appends to the current table.
	TxAppend TxOpKind = "append"
	// TxDelete removes an existing document at the expected version.
	TxDelete TxOpKind = "delete"
)

// TxOp is one operation inside a transaction batch. Every existing-document
// write or delete carries the version the caller read; create requires an empty
// ExpectedVersion. An empty expected version on put or delete is rejected;
// append accepts an empty or matching expected version.
type TxOp struct {
	Kind            TxOpKind
	Path            string
	ExpectedVersion string
	Data            []byte
}

// TxResult is the ordered result of one transaction operation.
type TxResult struct {
	Data    []byte
	Version string
}

// Transactor is implemented by stores that can apply a batch of document
// operations atomically: every operation succeeds, or none takes effect. A
// version conflict returns ErrStale; a transaction Get on a missing document
// returns ErrDocumentAbsent.
type Transactor interface {
	Transact(ops []TxOp) ([]TxResult, error)
}

// Lease is one in-flight claim on a partition's head.
type Lease struct {
	// ID is the job's identifier, carried so an ack can name what it acks.
	ID string `json:"id"`
	// Seq is the job's position in its partition.
	Seq uint64 `json:"seq"`
	// Owner is the worker holding the claim.
	Owner string `json:"owner"`
	// LeaseUntil is the instant the claim stops being exclusive. A claim with a
	// passed deadline is claimable again; that is the only liveness rule the
	// queue needs.
	LeaseUntil time.Time `json:"leaseUntil"`
}

// Partition is one ordered queue: the head pointer, the next sequence number, a
// due time, and the claims currently outstanding.
type Partition struct {
	Version int `json:"version"`
	// HeadSeq is the position the next claim will take. It advances only on ack
	// or on a move to the dead-letter queue.
	HeadSeq uint64 `json:"headSeq"`
	// NextSeq is the sequence the next enqueue will take.
	NextSeq uint64 `json:"nextSeq"`
	// AvailableAt delays the whole partition, which is how a nack backs off
	// without losing the job's position.
	AvailableAt time.Time `json:"availableAt,omitzero"`
	// Inflight holds the outstanding claims. At most one entry may be live for a
	// given sequence.
	Inflight []Lease `json:"inflight,omitempty"`
}

// Job is one unit of work.
type Job struct {
	Version int    `json:"version"`
	ID      string `json:"id"`
	// Partition is the queue the job belongs to, carried so a worker can settle
	// what it claimed without being told again.
	Partition string `json:"partition"`
	Seq       uint64 `json:"seq"`
	// Kind selects the handler that executes this job.
	Kind string `json:"kind"`
	// Payload is the handler's input, opaque to the queue.
	Payload json.RawMessage `json:"payload,omitempty"`
	// Attempts counts claims, not failures. A job that kills its worker on every
	// claim therefore reaches MaxAttempts instead of circulating forever.
	Attempts int `json:"attempts"`
	// MaxAttempts is how many claims the job may take before the dead-letter
	// queue. Zero means the queue's default.
	MaxAttempts int `json:"maxAttempts,omitempty"`
	// IdempotencyKey names the effect this job must have at most once, as far as
	// the handler can arrange it.
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	// LastError is the most recent handler failure, kept for the dead-letter
	// record.
	LastError string `json:"lastError,omitempty"`
	// EnqueuedAt is when the job entered the queue.
	EnqueuedAt time.Time `json:"enqueuedAt,omitzero"`
}

// DeadLetter is the in-memory view of a partition's dead-letter entries.
// Individual entries are persisted as JSONL records, one DeadLetterItem per
// line; the legacy aggregate {items,version} shape remains readable.
type DeadLetter struct {
	Items []DeadLetterItem `json:"items"`
}

// deadLetterTombstone marks a dead-letter entry as requeued or discarded
// without rewriting the append-only table. It is an internal JSONL record, not
// a DeadLetterItem.
type deadLetterTombstone struct {
	Requeued  bool   `json:"requeued,omitempty"`
	Discarded bool   `json:"discarded,omitempty"`
	ID        string `json:"id,omitempty"`
	Seq       uint64 `json:"seq,omitempty"`
}

// DeadLetterItem is one abandoned job.
type DeadLetterItem struct {
	ID             string          `json:"id"`
	Seq            uint64          `json:"seq"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Attempts       int             `json:"attempts"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	// Reason is why it was abandoned: "attempts-exhausted" or the handler's own.
	Reason string `json:"reason"`
	// LastError is the last handler failure, verbatim.
	LastError string `json:"lastError,omitempty"`
	// At is when it was abandoned.
	At time.Time `json:"at"`
}
