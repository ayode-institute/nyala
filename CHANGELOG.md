# Changelog

All notable changes. Pre-1.0, the contract may change in a minor release; a change
to a rule in SEMANTICS.md is always recorded here.

## Unreleased

### Added

- **M0 — the contract and the store surface.** `SEMANTICS.md` with the store
  rules S1–S6, the document types (`Partition`, `Job`, `Lease`, `DeadLetter`), the
  `Store` interface, and an in-memory store with genuine compare-and-swap
  (`ErrStale` on a spent version, one winner under concurrency).

### Notes

- The queue rules Q1–Q8 and worker rules W1–W4 are written down and not yet
  implemented; each names the test that will pin it.
