// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

//go:build linux

package nyala

import (
	"errors"
	"os"
	"testing"
)

// TestSassabyStoreRequiresAMount proves the guard: a directory that is not a
// mounted store is refused rather than treated as one, because a plain
// filesystem cannot answer a compare-and-swap and would silently turn a claim
// into an overwrite.
func TestSassabyStoreRequiresAMount(t *testing.T) {
	if _, err := OpenSassaby(t.TempDir()); err == nil {
		t.Fatal("a plain directory was accepted as a mounted store")
	} else if !errors.Is(err, ErrNotMounted) {
		t.Fatalf("error = %v, want ErrNotMounted", err)
	}
}

// TestSassabyStoreEndToEnd exercises the queue over a mounted store when one is
// offered: NYALA_STORE_ROOT points at the mount.
func TestSassabyStoreEndToEnd(t *testing.T) {
	root := os.Getenv("NYALA_STORE_ROOT")
	if root == "" {
		t.Skip("NYALA_STORE_ROOT is not set: no mounted store to exercise")
	}
	store, err := OpenSassaby(root)
	if err != nil {
		t.Fatalf("OpenSassaby() error = %v", err)
	}
	partition := "nyala/selftest"
	if _, err := store.CAS("queue/"+partition+"/state", "", []byte(`{"version":1}`)); err != nil && !errors.Is(err, ErrStale) {
		t.Fatalf("create error = %v", err)
	}
	_ = store.Remove("queue/" + partition + "/state")
}
