// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"
)

// WatchHandlers monitors a handlers file and reloads the worker's registry when
// its bytes change. The file is polled rather than watched through a platform
// API so the monitor has no dependency and also sees an atomic rename. A change
// replaces the registry only after the whole new document parses; a malformed or
// unreadable rewrite is logged and the last known-good registry stays active.
// The call blocks until ctx is cancelled.
func (w *Worker) WatchHandlers(ctx context.Context, path string, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("nyala: handlers refresh interval must be positive")
	}
	logf := w.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	initial, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("nyala: watch handlers %s: %v", path, err)
	}
	seen := append([]byte(nil), initial...)
	logf("handlers %s: watching for changes (interval %s)", path, interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastReadErr := ""
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			body, err := os.ReadFile(path)
			if err != nil {
				if message := err.Error(); message != lastReadErr {
					lastReadErr = message
					logf("handlers %s: re-read refused: %v", path, err)
				}
				continue
			}
			lastReadErr = ""
			if bytes.Equal(body, seen) {
				continue
			}
			seen = append(seen[:0], body...)
			registry, err := parseRegistry(body)
			if err != nil {
				logf("handlers %s: reload refused: %v", path, err)
				continue
			}
			w.SetRegistry(registry)
			logf("handlers %s: reloaded %d handler(s)", path, len(registry))
		}
	}
}
