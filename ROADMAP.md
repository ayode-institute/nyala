# Roadmap

| Milestone | Contents | Exit condition | Status |
|---|---|---|---|
| **M0 — contract** | repository skeleton, SEMANTICS.md normative, `Store` interface, in-memory store | the contract reads as rules, each with a test name | **done** |
| **M1 — queue** | partition/item documents, claim/ack/nack, backoff, dead-letter, a mounted store backend | Q1–Q8 pass, including fencing and bounded drain | **done** |
| **M2 — worker** | drain loop, lease reaping, graceful shutdown, handler registry with per-kind TTL | W1–W4 pass, including crash-mid-job redelivery in place | **done** |
| **M3 — surface** | CLI (`enqueue`, `peek`, `status --json`, `work`, `dlq retry`), install | `status --json` is what a supervisor would read | **done** |
| **M4 — first consumer** | a transition hook in a separate project enqueues one job per edge | a transition produces exactly one job per edge, and an outage costs a retry, not a stopped route | deferred by owner decision (2026-12-12) |

M4 lives in another repository on purpose: this project never learns what a route,
an issue or a tracker is. It accepts a partition name, a job kind and a payload.
