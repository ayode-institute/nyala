<!--
© 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
SPDX-License-Identifier: MIT

Licensed under the MIT License. See LICENSE in the repository root.
https://ayode.institute
-->

# Nyala contributor and agent conventions

Use the public MIT conventions in this repository: the ĀYŌDÈ copyright notice and
`SPDX-License-Identifier: MIT`. Every Go file carries the five-line header; every
Markdown file that carries the notice uses the HTML comment form above.

## The rules that matter

1. **SEMANTICS.md is normative.** Code follows it, not the other way round. A new
   guarantee is a new rule with a test named after it, in the same change.
2. **A test without a rule is a habit; a rule without a test is a wish.** Every
   rule in SEMANTICS.md names its test, and that test must exist.
3. **Version-checked compare-and-swap is the only synchronisation primitive;
   composite transitions use one Sassaby transaction.** Nothing in this package
   may assume a lock with liveness. If a design needs one, the design is wrong.
4. **Bounded by construction.** Any structure that is not drained must justify
   why it cannot grow with throughput. The dead-letter document is the only
   sanctioned exception, and its bound is the failure rate.
5. **Handlers are declared, not supplied.** A payload never names an executable.
6. **No hidden state.** Anything the queue knows must be readable with `peek`
   or `status`; an invisible state is a defect, not an implementation detail.

## Checks

```
make check
```

runs the header check, `go vet`, and the tests. A change that cannot pass
`make check` is not ready to review.

## Code retrieval

`.puku.json` selects the curated documentation and source paths for puku. When
puku is available, build or refresh the index (`puku index build` or
`puku index refresh`) and use its code-graph and search commands (`puku query
callers|affected|symbol|references|explain`, `lexical|exact|semantic|hybrid`)
to inspect callers and documentation. Verify cited files before relying on an
answer; puku is a static index, not proof of behaviour.

## Workflow

Every change travels the same five steps: plan, plan review, implement, review,
merge. The normative description is [.agents/workflow.md](.agents/workflow.md);
the state machine is [.agents/machine.json](.agents/machine.json); this
repository's layout, commands and prerequisites are
[.agents/repository.md](.agents/repository.md).

- A plan names its files, its proof and its non-goals. A plan that cannot name
  its proof is refused.
- `make check` green is the floor, not the proof: a behaviour change needs a test
  that fails without it.
- A review verdict is `approve`, `request_changes` or `blocked`, bound to a
  commit. A green check proves no behaviour.
- Only a reviewed, approved commit is merged to `main`. Never force-push `main`.
- The only terminal state is `closed`; `disposition` is the holding state. `merged` is a
  step, never a terminal. The `route-planner` role is repository-owned and never
  acts in a step.

Optional board automation is project-owned under
[.agents/board/](.agents/board/); it is disabled unless `transition-map.json`
sets `enabled: true`.
