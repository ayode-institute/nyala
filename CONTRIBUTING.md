# Contributing

## Before you start

Read [SEMANTICS.md](SEMANTICS.md). It is the contract, and a change that alters a
guarantee is a change to that document first.

## The shape of a change

1. State the rule you are adding, changing or removing, and why.
2. Add or change the test that pins it, named after the rule.
3. Change the code.
4. `make check`.

A pull request that changes behaviour without touching SEMANTICS.md will be
asked which rule it thinks it is not changing.

## Style

- Go 1.27, `gofmt`, `go vet` clean.
- Every file carries the licence header; `make check` verifies it.
- Errors are values the caller can test: sentinel errors for the two conditions
  callers branch on (`ErrStale`, `ErrNoJob`), wrapped errors for everything else.
- No dependency is added to this module without a discussion first: the library
  is meant to be small enough to read in one sitting.

## Commits

One logical change per commit, imperative subject, body explaining the *why*.
Sign-off is not required; the copyright header is.
