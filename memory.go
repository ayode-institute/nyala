// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Memory is an in-process Store. It exists so the contract can be tested
// without a mounted filesystem, and it is a real compare-and-swap: a version is
// a monotonic counter per document, so a stale write is refused exactly as a
// real store would refuse it.
//
// Memory is safe for concurrent use. It is not durable, and nothing should treat
// it as such.
type Memory struct {
	mu    sync.Mutex
	docs  map[string]memoryDoc
	clock func() int64
	seq   int64
}

type memoryDoc struct {
	data    []byte
	version int64
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory {
	return &Memory{docs: map[string]memoryDoc{}}
}

// Read returns a copy of the document's bytes and its version.
func (m *Memory) Read(path string) ([]byte, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	doc, ok := m.docs[path]
	if !ok {
		return nil, "", nil
	}
	return append([]byte(nil), doc.data...), strconv.FormatInt(doc.version, 10), nil
}

// CAS replaces the document when expected matches, and creates it when expected
// is empty.
func (m *Memory) CAS(path, expected string, data []byte) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	doc, exists := m.docs[path]
	current := ""
	if exists {
		current = strconv.FormatInt(doc.version, 10)
	}
	if expected != current {
		return "", fmt.Errorf("%w: %s", ErrStale, path)
	}
	m.seq++
	m.docs[path] = memoryDoc{data: append([]byte(nil), data...), version: m.seq}
	return strconv.FormatInt(m.seq, 10), nil
}

// List returns the names directly under dir, sorted.
func (m *Memory) List(dir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := dir
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	seen := map[string]struct{}{}
	for path := range m.docs {
		if !strings.HasPrefix(path, prefix) {
			continue
		}
		rest := strings.TrimPrefix(path, prefix)
		if rest == "" {
			continue
		}
		name := rest
		if index := strings.Index(rest, "/"); index >= 0 {
			name = rest[:index]
		}
		seen[name] = struct{}{}
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// Remove deletes a document. Removing an absent document is not an error.
func (m *Memory) Remove(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.docs, path)
	return nil
}
