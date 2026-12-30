// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

//go:build linux

package nyala

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	controlProtocolVersion = 1
	controlDialTimeout     = 5 * time.Second
	controlIOTimeout       = 30 * time.Second
)

type sassabyControlClient struct {
	path string
}

type controlRequest struct {
	V   int         `json:"v"`
	Op  string      `json:"op"`
	Ops []controlOp `json:"ops,omitempty"`
}

type controlOp struct {
	Op        string             `json:"op"`
	Path      string             `json:"path"`
	Records   *[]json.RawMessage `json:"records,omitempty"`
	IfVersion string             `json:"ifVersion,omitempty"`
}

type controlResult struct {
	Op      string            `json:"op"`
	Path    string            `json:"path"`
	Version string            `json:"version,omitempty"`
	Records []json.RawMessage `json:"records,omitempty"`
	Count   int               `json:"count"`
}

type controlResponse struct {
	Roots   []string        `json:"roots,omitempty"`
	Results []controlResult `json:"results,omitempty"`
	Errno   string          `json:"errno,omitempty"`
	Error   string          `json:"error,omitempty"`
}

type controlProtocolError struct {
	errno   string
	message string
}

func (e *controlProtocolError) Error() string {
	if e.message == "" {
		return e.errno
	}
	return e.errno + ": " + e.message
}

func newSassabyControlClient(socket string) (*sassabyControlClient, error) {
	if strings.TrimSpace(socket) == "" {
		return nil, fmt.Errorf("sassaby control socket path is required")
	}
	if !filepath.IsAbs(socket) || filepath.Clean(socket) != socket {
		return nil, fmt.Errorf("sassaby control socket path must be a clean absolute path")
	}
	return &sassabyControlClient{path: socket}, nil
}

func sassabyPrefix(storeRoot string, roots []string) (string, error) {
	resolvedStore, err := filepath.EvalSymlinks(storeRoot)
	if err != nil {
		return "", err
	}
	bestRoot := ""
	bestPrefix := ""
	for _, root := range roots {
		resolvedRoot, err := filepath.EvalSymlinks(root)
		if err != nil {
			continue
		}
		if resolvedStore != resolvedRoot && !strings.HasPrefix(resolvedStore, resolvedRoot+string(filepath.Separator)) {
			continue
		}
		rel, err := filepath.Rel(resolvedRoot, resolvedStore)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			continue
		}
		prefix := ""
		if rel != "." {
			prefix = filepath.ToSlash(rel)
		}
		if len(resolvedRoot) > len(bestRoot) {
			bestRoot = resolvedRoot
			bestPrefix = prefix
		}
	}
	if bestRoot == "" {
		return "", fmt.Errorf("%w: store root %s is not under any Sassaby root %q", ErrNotMounted, storeRoot, roots)
	}
	return bestPrefix, nil
}

func (c *sassabyControlClient) info() ([]string, error) {
	response, err := c.call(controlRequest{V: controlProtocolVersion, Op: "info"})
	if err != nil {
		return nil, err
	}
	return response.Roots, nil
}

func (c *sassabyControlClient) call(request controlRequest) (controlResponse, error) {
	conn, err := net.DialTimeout("unix", c.path, controlDialTimeout)
	if err != nil {
		return controlResponse{}, fmt.Errorf("connect to Sassaby control socket %s: %w", c.path, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(controlIOTimeout))
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		return controlResponse{}, fmt.Errorf("send Sassaby control request: %w", err)
	}
	var response controlResponse
	if err := json.NewDecoder(bufio.NewReader(conn)).Decode(&response); err != nil {
		return controlResponse{}, fmt.Errorf("read Sassaby control response: %w", err)
	}
	if response.Errno != "" {
		return controlResponse{}, &controlProtocolError{errno: response.Errno, message: response.Error}
	}
	return response, nil
}

func (s *sassabyTxnStore) fullPath(virtual string) (string, error) {
	if err := validateDocumentPath(virtual); err != nil {
		return "", err
	}
	if s.prefix == "" {
		return virtual, nil
	}
	return path.Join(s.prefix, virtual), nil
}

func singleTxRecord(data []byte) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	var raw json.RawMessage
	if err := decoder.Decode(&raw); err != nil {
		return nil, fmt.Errorf("transaction document is not JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("transaction document contains more than one JSON value")
		}
		return nil, fmt.Errorf("transaction document trailing data: %w", err)
	}
	return raw, nil
}

// Transact maps Nyala document operations onto one Sassaby transact request.
func (s *sassabyTxnStore) Transact(ops []TxOp) ([]TxResult, error) {
	if len(ops) == 0 {
		return []TxResult{}, nil
	}
	requestOps := make([]controlOp, len(ops))
	prepareDirs := make([]string, 0, len(ops))
	for i, op := range ops {
		full, err := s.fullPath(op.Path)
		if err != nil {
			return nil, err
		}
		wire := controlOp{Op: string(op.Kind), Path: full}
		switch op.Kind {
		case TxGet:
			if len(op.Data) != 0 {
				return nil, fmt.Errorf("transaction get %s must not carry data", op.Path)
			}
			wire.IfVersion = op.ExpectedVersion
		case TxCreate:
			if op.ExpectedVersion != "" {
				return nil, fmt.Errorf("%w: create %s must not carry a version", ErrStale, op.Path)
			}
			raw, err := singleTxRecord(op.Data)
			if err != nil {
				return nil, err
			}
			records := []json.RawMessage{raw}
			wire.Records = &records
			prepareDirs = append(prepareDirs, op.Path)
		case TxPut:
			if op.ExpectedVersion == "" {
				return nil, fmt.Errorf("%w: put %s requires a version", ErrStale, op.Path)
			}
			raw, err := singleTxRecord(op.Data)
			if err != nil {
				return nil, err
			}
			records := []json.RawMessage{raw}
			wire.Records = &records
			wire.IfVersion = op.ExpectedVersion
			prepareDirs = append(prepareDirs, op.Path)
		case TxAppend:
			raw, err := singleTxRecord(op.Data)
			if err != nil {
				return nil, err
			}
			records := []json.RawMessage{raw}
			wire.Records = &records
			wire.IfVersion = op.ExpectedVersion
			prepareDirs = append(prepareDirs, op.Path)
		case TxDelete:
			if op.ExpectedVersion == "" {
				return nil, fmt.Errorf("%w: delete %s requires a version", ErrStale, op.Path)
			}
			wire.IfVersion = op.ExpectedVersion
		default:
			return nil, fmt.Errorf("unknown transaction operation %q for %s", op.Kind, op.Path)
		}
		requestOps[i] = wire
	}
	for _, virtual := range prepareDirs {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(s.root, filepath.FromSlash(virtual))), 0o755); err != nil {
			return nil, fmt.Errorf("prepare transaction directory for %s: %w", virtual, err)
		}
	}
	response, err := s.control.call(controlRequest{V: controlProtocolVersion, Op: "transact", Ops: requestOps})
	if err != nil {
		var protocolErr *controlProtocolError
		if errors.As(err, &protocolErr) {
			switch protocolErr.errno {
			case "ESTALE", "EEXIST":
				return nil, fmt.Errorf("%w: %s", ErrStale, protocolErr.message)
			case "ENOENT":
				return nil, fmt.Errorf("%w: %s", ErrDocumentAbsent, protocolErr.message)
			default:
				return nil, fmt.Errorf("Sassaby transact %s: %s", protocolErr.errno, protocolErr.message)
			}
		}
		return nil, err
	}
	if len(response.Results) != len(ops) {
		return nil, fmt.Errorf("Sassaby transact returned %d result(s) for %d operation(s)", len(response.Results), len(ops))
	}
	results := make([]TxResult, len(ops))
	for i, op := range ops {
		result := response.Results[i]
		if result.Op != "" && result.Op != string(op.Kind) {
			return nil, fmt.Errorf("Sassaby transact result %d names operation %q, want %q", i, result.Op, op.Kind)
		}
		switch op.Kind {
		case TxGet:
			var data []byte
			for j, record := range result.Records {
				if j > 0 {
					data = append(data, '\n')
				}
				data = append(data, record...)
			}
			if len(result.Records) > 1 {
				data = append(data, '\n')
			}
			results[i] = TxResult{Data: data, Version: result.Version}
		case TxCreate, TxPut, TxAppend:
			if result.Version == "" {
				return nil, fmt.Errorf("%w: transaction %s %s returned no version", ErrCorrupt, op.Kind, op.Path)
			}
			results[i] = TxResult{Version: result.Version}
		case TxDelete:
			results[i] = TxResult{Version: result.Version}
		}
	}
	return results, nil
}
