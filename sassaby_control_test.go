// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

//go:build linux

package nyala

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func startFakeSassabyControl(t *testing.T, handler func(controlRequest) controlResponse) string {
	t.Helper()
	socket := filepath.Join(t.TempDir(), "control.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var request controlRequest
				if err := json.NewDecoder(conn).Decode(&request); err != nil {
					return
				}
				_ = json.NewEncoder(conn).Encode(handler(request))
			}(conn)
		}
	}()
	return socket
}

func TestSassabyControlTransactMapping(t *testing.T) {
	var mu sync.Mutex
	var received controlRequest
	calls := 0
	socket := startFakeSassabyControl(t, func(request controlRequest) controlResponse {
		mu.Lock()
		received = request
		calls++
		mu.Unlock()
		raw := []json.RawMessage{json.RawMessage(`{"state":"ok"}`)}
		return controlResponse{
			Results: []controlResult{
				{Op: "get", Path: "_queue/queue/p/@state", Version: "v0", Records: raw, Count: 1},
				{Op: "create", Path: "_queue/queue/p/@0000000000000001", Version: "v1", Count: 1},
				{Op: "put", Path: "_queue/queue/p/@state", Version: "v2", Count: 1},
				{Op: "delete", Path: "_queue/queue/p/@old", Version: "v9", Count: 0},
				{Op: "append", Path: "_queue/deadletter/p/@state", Version: "v10", Count: 2},
			},
		}
	})
	client, err := newSassabyControlClient(socket)
	if err != nil {
		t.Fatal(err)
	}
	tx := &sassabyTxnStore{
		sassabyStore: &sassabyStore{root: t.TempDir()},
		control:      client,
		prefix:       "_queue",
	}
	results, err := tx.Transact([]TxOp{
		{Kind: TxGet, Path: "queue/p/@state", ExpectedVersion: "v0"},
		{Kind: TxCreate, Path: "queue/p/@0000000000000001", Data: []byte("{\"id\":\"job\"}")},
		{Kind: TxPut, Path: "queue/p/@state", ExpectedVersion: "v0", Data: []byte("{\"nextSeq\":2}")},
		{Kind: TxDelete, Path: "queue/p/@old", ExpectedVersion: "v9"},
		{Kind: TxAppend, Path: "deadletter/p/@state", Data: []byte(`{"id":"dead"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 5 ||
		results[0].Version != "v0" || string(results[0].Data) != `{"state":"ok"}` ||
		results[1].Version != "v1" || results[2].Version != "v2" || results[3].Version != "v9" ||
		results[4].Version != "v10" {
		t.Fatalf("results = %+v", results)
	}
	mu.Lock()
	request := received
	count := calls
	mu.Unlock()
	if count != 1 || request.V != controlProtocolVersion || request.Op != "transact" || len(request.Ops) != 5 {
		t.Fatalf("request = %+v calls=%d", request, count)
	}
	if request.Ops[0].Op != "get" || request.Ops[0].Path != "_queue/queue/p/@state" || request.Ops[0].IfVersion != "v0" || request.Ops[0].Records != nil {
		t.Fatalf("get op = %+v", request.Ops[0])
	}
	if request.Ops[1].Op != "create" || request.Ops[1].IfVersion != "" || request.Ops[1].Records == nil || len(*request.Ops[1].Records) != 1 || string((*request.Ops[1].Records)[0]) != `{"id":"job"}` {
		t.Fatalf("create op = %+v", request.Ops[1])
	}
	if request.Ops[2].Op != "put" || request.Ops[2].IfVersion != "v0" || request.Ops[2].Records == nil {
		t.Fatalf("put op = %+v", request.Ops[2])
	}
	if request.Ops[3].Op != "delete" || request.Ops[3].IfVersion != "v9" || request.Ops[3].Records != nil {
		t.Fatalf("delete op = %+v", request.Ops[3])
	}
	if request.Ops[4].Op != "append" || request.Ops[4].IfVersion != "" || request.Ops[4].Records == nil || len(*request.Ops[4].Records) != 1 || string((*request.Ops[4].Records)[0]) != `{"id":"dead"}` {
		t.Fatalf("append op = %+v", request.Ops[4])
	}
}

func TestSassabyControlTransactGetReturnsAllJSONLRecords(t *testing.T) {
	socket := startFakeSassabyControl(t, func(controlRequest) controlResponse {
		return controlResponse{Results: []controlResult{{
			Op: "get", Path: "_queue/deadletter/p/@state", Version: "v1",
			Records: []json.RawMessage{json.RawMessage(`{"id":"a","seq":0}`), json.RawMessage(`{"id":"b","seq":1}`)}, Count: 2,
		}}}
	})
	client, err := newSassabyControlClient(socket)
	if err != nil {
		t.Fatal(err)
	}
	tx := &sassabyTxnStore{sassabyStore: &sassabyStore{root: t.TempDir()}, control: client}
	results, err := tx.Transact([]TxOp{{Kind: TxGet, Path: "deadletter/p/@state", ExpectedVersion: "v1"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(results[0].Data); got != "{\"id\":\"a\",\"seq\":0}\n{\"id\":\"b\",\"seq\":1}\n" {
		t.Fatalf("multi-record get data = %q", got)
	}
}

func TestSassabyControlErrorsAndValidation(t *testing.T) {
	for _, tc := range []struct {
		errno string
		want  error
	}{
		{"ESTALE", ErrStale},
		{"EEXIST", ErrStale},
		{"ENOENT", ErrDocumentAbsent},
		{"EACCES", nil},
	} {
		t.Run(tc.errno, func(t *testing.T) {
			socket := startFakeSassabyControl(t, func(controlRequest) controlResponse {
				return controlResponse{Errno: tc.errno, Error: "refused"}
			})
			client, err := newSassabyControlClient(socket)
			if err != nil {
				t.Fatal(err)
			}
			tx := &sassabyTxnStore{sassabyStore: &sassabyStore{root: t.TempDir()}, control: client}
			_, err = tx.Transact([]TxOp{{Kind: TxGet, Path: "queue/p/@state"}})
			if tc.want == nil {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
		})
	}

	calls := 0
	socket := startFakeSassabyControl(t, func(controlRequest) controlResponse {
		calls++
		return controlResponse{}
	})
	client, err := newSassabyControlClient(socket)
	if err != nil {
		t.Fatal(err)
	}
	tx := &sassabyTxnStore{sassabyStore: &sassabyStore{root: t.TempDir()}, control: client}
	if _, err := tx.Transact([]TxOp{{Kind: TxCreate, Path: "queue/p/@0", Data: []byte("not json")}}); err == nil {
		t.Fatal("invalid transaction document was accepted")
	}
	if _, err := tx.Transact([]TxOp{{Kind: TxPut, Path: "queue/p/@0", Data: []byte(`{"n":1}`)}}); !errors.Is(err, ErrStale) {
		t.Fatalf("put without version error = %v", err)
	}
	if _, err := tx.Transact([]TxOp{{Kind: TxDelete, Path: "queue/p/@0"}}); !errors.Is(err, ErrStale) {
		t.Fatalf("delete without version error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("invalid operations reached the control socket %d time(s)", calls)
	}
}

func TestSassabyPrefix(t *testing.T) {
	base := t.TempDir()
	mount := filepath.Join(base, "registry")
	backing := filepath.Join(base, "store")
	queue := filepath.Join(mount, "_queue")
	for _, dir := range []string{backing, queue} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	prefix, err := sassabyPrefix(queue, []string{backing, mount})
	if err != nil || prefix != "_queue" {
		t.Fatalf("prefix = %q, %v; want _queue", prefix, err)
	}
	prefix, err = sassabyPrefix(mount, []string{backing, mount})
	if err != nil || prefix != "" {
		t.Fatalf("mount prefix = %q, %v; want empty", prefix, err)
	}
	if _, err := sassabyPrefix(queue, []string{backing, filepath.Join(base, "other")}); !errors.Is(err, ErrNotMounted) {
		t.Fatalf("outside-root prefix error = %v, want ErrNotMounted", err)
	}
}
