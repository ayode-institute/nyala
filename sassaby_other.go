// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

//go:build !linux

package nyala

import "errors"

// ErrNotMounted reports a root that is not a mounted store.
var ErrNotMounted = errors.New("nyala: the root is not a mounted store")

// OpenSassaby is unavailable off Linux: the mounted store is a FUSE filesystem
// and its compare-and-swap is the filesystem's own.
func OpenSassaby(root string, options ...SassabyOption) (Store, error) {
	return nil, ErrNotMounted
}
