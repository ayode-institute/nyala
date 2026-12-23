<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# This repository

Nyala is durable, ordered, leased job execution on a store that offers
compare-and-swap. It is for the case where the only durable place to keep work is
a mounted filesystem with atomic replace, and the work must still survive a crash
of every participant.

## Layout

| Path | What lives there |
|---|---|
| `cmd/nyala` | the command surface: enqueue, peek, work, status and dead-letter operations |
| `queue.go`, `store.go` | queue ordering, claims, retries and the store contract |
| `worker.go` | handler registry and execution |
| `sassaby.go` | the Sassaby store adapter |
| `SEMANTICS.md` | the normative rules, each naming its test |
| `ARCHITECTURE.md` | the design and its boundaries |

## Commands

| Command | What it proves |
|---|---|
| `make check` | headers, gofmt, `go vet` and the race-enabled suite |
| `make test` | the race-enabled tests |
| `make build` | the binary builds at `bin/nyala` |
| `make install` | the installer contract |

## Environment

Go 1.27. Tests use no network, no paid inference and no credentials. A test that
needs a store uses an in-memory or temporary fixture.

## Invariants

- `SEMANTICS.md` is normative; code follows it.
- A test without a rule is a habit; a rule without a test is a wish.
- Compare-and-swap is the only synchronisation primitive.
- Handlers are declared, not supplied; a payload never names an executable.
- No hidden state: everything the queue knows is readable with `peek` or `status`.

## Code search

`.puku.json` configures the curated documentation and source paths used by
puku's semantic and hybrid search. When puku is available, use
`puku query callers|affected|symbol|references|explain` for code-graph
questions and `puku query lexical|exact|semantic|hybrid` for text evidence; the
index must exist (`puku index build` or `puku index refresh`). Puku is a static
index: verify cited files and never treat an unavailable or stale index as
coverage.
