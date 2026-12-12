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
3. **Compare-and-swap is the only synchronisation primitive.** Nothing in this
   package may assume a lock with liveness. If a design needs one, the design is
   wrong.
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
