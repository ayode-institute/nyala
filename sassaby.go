// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

//go:build linux

package nyala

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// fuseSuperMagic identifies a FUSE filesystem in statfs, so opening a directory
// that merely looks like a mount cannot silently degrade a compare-and-swap into
// a plain overwrite.
const fuseSuperMagic = 0x65735546

// ErrNotMounted reports a root that is not a mounted store.
var ErrNotMounted = errors.New("nyala: the root is not a mounted store")

type sassabyStore struct {
	root string
}

type sassabyTxnStore struct {
	*sassabyStore
	control *sassabyControlClient
	prefix  string
}

// OpenSassaby opens a Store over a mounted document store. The mount implements
// compare-and-swap by opening "<path>=<expected>": the filesystem refuses the
// open when the document's version no longer matches, which is the ESTALE this
// package maps to ErrStale.
//
// Supplying WithControlSocket enables Transact over the daemon's control socket.
// The socket may also come from SASSABY_SOCKET. Without it the returned Store
// retains the existing single-document API and does not implement Transactor.
func OpenSassaby(root string, options ...SassabyOption) (Store, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrNotMounted, abs)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(abs, &st); err != nil {
		return nil, err
	}
	if uint32(st.Type) != fuseSuperMagic {
		return nil, fmt.Errorf("%w: %s is not a FUSE mount", ErrNotMounted, abs)
	}
	base := &sassabyStore{root: abs}
	cfg := sassabyConfig{}
	for _, option := range options {
		option(&cfg)
	}
	socket := cfg.controlSocket
	if socket == "" {
		socket = os.Getenv("SASSABY_SOCKET")
	}
	if socket == "" {
		return base, nil
	}
	client, err := newSassabyControlClient(socket)
	if err != nil {
		return nil, err
	}
	roots, err := client.info()
	if err != nil {
		return nil, err
	}
	prefix, err := sassabyPrefix(abs, roots)
	if err != nil {
		return nil, err
	}
	return &sassabyTxnStore{sassabyStore: base, control: client, prefix: prefix}, nil
}

func validateDocumentPath(virtual string) error {
	if virtual == "" || strings.HasPrefix(virtual, "/") {
		return fmt.Errorf("%w: invalid path %q", ErrBadPartition, virtual)
	}
	for _, part := range strings.Split(virtual, "/") {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("%w: invalid path %q", ErrBadPartition, virtual)
		}
	}
	return nil
}

func (s *sassabyStore) resolve(virtual string) (string, error) {
	if err := validateDocumentPath(virtual); err != nil {
		return "", err
	}
	return filepath.Join(s.root, filepath.FromSlash(virtual)), nil
}

// Read returns the document without its version trailer, and the version the
// store itself recorded.
func (s *sassabyStore) Read(path string) ([]byte, string, error) {
	full, err := s.resolve(path)
	if err != nil {
		return nil, "", err
	}
	body, err := os.ReadFile(full)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, "", nil
		}
		return nil, "", err
	}
	data, version := splitTrailer(body)
	return data, version, nil
}

// CAS writes the document when the store's current version equals expected.
func (s *sassabyStore) CAS(path, expected string, data []byte) (string, error) {
	full, err := s.resolve(path)
	if err != nil {
		return "", err
	}
	// A document's directory is created on first write: the queue names its
	// partitions, and a partition's directory cannot be expected to exist before
	// the partition does.
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		return "", err
	}
	// Creation is exclusive on the plain path; a write cheapens itself by naming
	// the version it read, which the store validates. A suffix on a create would
	// be "=<nothing>", which the store refuses as an invalid name.
	target, flags := full, os.O_WRONLY|os.O_CREATE|os.O_EXCL
	if expected != "" {
		target, flags = full+"="+expected, os.O_WRONLY|os.O_TRUNC
	}
	file, err := os.OpenFile(target, flags, 0o666)
	if err != nil {
		if errors.Is(err, fs.ErrExist) || errors.Is(err, syscall.ESTALE) || errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("%w: %s", ErrStale, path)
		}
		return "", err
	}
	if err := writeAndSync(file, data); err != nil {
		if errors.Is(err, syscall.ESTALE) {
			return "", fmt.Errorf("%w: %s", ErrStale, path)
		}
		return "", err
	}
	_, version, err := s.Read(path)
	if err != nil {
		return "", err
	}
	if version == "" {
		return "", fmt.Errorf("%w: %s has no content version", ErrCorrupt, path)
	}
	return version, nil
}

// List names the entries directly under a directory.
func (s *sassabyStore) List(dir string) ([]string, error) {
	full, err := s.resolve(dir)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(full)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names, nil
}

// Remove deletes a document. Removing an absent document is not an error.
func (s *sassabyStore) Remove(path string) error {
	full, err := s.resolve(path)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func writeAndSync(file *os.File, data []byte) error {
	if len(data) == 0 || data[len(data)-1] != '\n' {
		data = append(append([]byte(nil), data...), '\n')
	}
	_, writeErr := file.Write(data)
	syncErr := file.Sync()
	closeErr := file.Close()
	if writeErr != nil {
		return writeErr
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// splitTrailer separates a document from the trailing metadata record the store
// keeps, which carries the content version.
func splitTrailer(body []byte) ([]byte, string) {
	trimmed := bytes.TrimRight(body, "\n")
	if len(trimmed) == 0 {
		return nil, ""
	}
	index := bytes.LastIndexByte(trimmed, '\n')
	last := trimmed[index+1:]
	var meta struct {
		Metadata struct {
			FileVersion string `json:"fileVersion"`
		} `json:"_metadata"`
	}
	if json.Unmarshal(last, &meta) != nil || meta.Metadata.FileVersion == "" {
		return body, ""
	}
	if index < 0 {
		return nil, meta.Metadata.FileVersion
	}
	return trimmed[:index+1], meta.Metadata.FileVersion
}
