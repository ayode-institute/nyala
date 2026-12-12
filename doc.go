// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

// Package nyala provides durable, ordered, leased job execution on a store that
// offers compare-and-swap.
//
// The contract is in SEMANTICS.md and each rule there names the test that pins
// it. In short: work is grouped by partition, only the head of a partition is
// claimable, a claim is a lease, an ack is accepted only from the holder of that
// lease, and delivery is at-least-once.
package nyala
