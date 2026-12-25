// © 2024–2026 ĀYŌDÈ: Organization for the Advancement of Youth through Opportunities in Digital Education.
// SPDX-License-Identifier: MIT
//
// Licensed under the MIT License. See LICENSE in the repository root.
// https://ayode.institute

package nyala

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	repairDeleteOrphan = "delete-orphan"
	repairDeleteStale  = "delete-stale"
	repairRefuse       = "refuse"
)

// RepairAction is one item document considered by Repair.
type RepairAction struct {
	Partition string `json:"partition"`
	Seq       uint64 `json:"seq"`
	Name      string `json:"name,omitempty"`
	Action    string `json:"action"`
	Reason    string `json:"reason,omitempty"`
	Applied   bool   `json:"applied"`
}

// RepairReport is the result of a dry-run or applied Repair pass.
type RepairReport struct {
	Apply   bool           `json:"apply"`
	Actions []RepairAction `json:"actions"`
	Removed int            `json:"removed"`
	Refused int            `json:"refused"`
}

func parseItemName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "@") || len(name) < 2 {
		return 0, false
	}
	digits := name[1:]
	for _, r := range digits {
		if r < '0' || r > '9' {
			return 0, false
		}
	}
	seq, err := strconv.ParseUint(digits, 10, 64)
	if err != nil {
		return 0, false
	}
	return seq, true
}

// Repair inspects queue item documents for legacy residue left by the old
// non-atomic transitions. An item at seq >= nextSeq is an unpublished orphan;
// an item at seq < headSeq is stale residue. In-range gaps, malformed state or
// malformed in-range items are refused and prevent automatic deletion for that
// partition. Without apply it reports the plan and changes nothing.
func (q *Queue) Repair(ctx context.Context, partition string, apply bool) (RepairReport, error) {
	report := RepairReport{Apply: apply, Actions: []RepairAction{}}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	partitions := []string{}
	if partition != "" {
		if err := q.validate(partition, "x"); err != nil {
			return report, err
		}
		partitions = []string{partition}
	} else {
		var err error
		partitions, err = q.Partitions(ctx)
		if err != nil {
			return report, err
		}
	}
	for _, current := range partitions {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if err := q.repairPartition(ctx, current, apply, &report); err != nil {
			return report, err
		}
	}
	return report, nil
}

func (q *Queue) repairPartition(ctx context.Context, partition string, apply bool, report *RepairReport) error {
	state, stateVersion, err := q.readPartition(ctx, partition)
	if err != nil {
		if errors.Is(err, ErrCorrupt) {
			report.Actions = append(report.Actions, RepairAction{
				Partition: partition, Action: repairRefuse, Reason: err.Error(),
			})
			report.Refused++
			return nil
		}
		return err
	}
	stateExists := stateVersion != ""
	names, err := q.store.List("queue/" + escapePartition(partition))
	if err != nil {
		return err
	}
	if !stateExists {
		for _, name := range names {
			seq, ok := parseItemName(name)
			if !ok {
				continue
			}
			report.Actions = append(report.Actions, RepairAction{
				Partition: partition, Seq: seq, Name: name, Action: repairRefuse,
				Reason: "partition state is absent; refusing automatic item deletion",
			})
			report.Refused++
		}
		return nil
	}
	type planned struct {
		action RepairAction
		path   string
	}
	plannedActions := []planned{}
	unsafe := false
	seen := map[uint64]bool{}
	for _, name := range names {
		seq, ok := parseItemName(name)
		if !ok {
			continue
		}
		path := q.itemPath(partition, seq)
		action := RepairAction{Partition: partition, Seq: seq, Name: name}
		switch {
		case seq >= state.NextSeq:
			action.Action = repairDeleteOrphan
			action.Reason = "item at or past nextSeq was never published"
			plannedActions = append(plannedActions, planned{action: action, path: path})
		case seq < state.HeadSeq:
			action.Action = repairDeleteStale
			action.Reason = "item below headSeq is settlement residue"
			plannedActions = append(plannedActions, planned{action: action, path: path})
		default:
			seen[seq] = true
			data, _, readErr := q.store.Read(path)
			if readErr != nil {
				return readErr
			}
			if data == nil {
				action.Action = repairRefuse
				action.Reason = "item disappeared while repairing"
				unsafe = true
				report.Refused++
				report.Actions = append(report.Actions, action)
				continue
			}
			var job Job
			if err := json.Unmarshal(data, &job); err != nil {
				action.Action = repairRefuse
				action.Reason = "item document is malformed: " + err.Error()
				unsafe = true
				report.Refused++
				report.Actions = append(report.Actions, action)
				continue
			}
			if job.Seq != seq {
				action.Action = repairRefuse
				action.Reason = fmt.Sprintf("item says seq %d but its name says %d", job.Seq, seq)
				unsafe = true
				report.Refused++
				report.Actions = append(report.Actions, action)
			}
		}
	}
	for seq := state.HeadSeq; seq < state.NextSeq; seq++ {
		if !seen[seq] {
			unsafe = true
			report.Refused++
			report.Actions = append(report.Actions, RepairAction{
				Partition: partition, Seq: seq, Action: repairRefuse,
				Reason: "missing item in queue range",
			})
		}
	}
	for _, item := range plannedActions {
		if apply && !unsafe {
			if err := q.store.Remove(item.path); err != nil {
				return err
			}
			item.action.Applied = true
			report.Removed++
		}
		report.Actions = append(report.Actions, item.action)
	}
	return nil
}
