// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type actionKind int

const (
	// Changes since the last pass.
	actionSnapshotDeselected actionKind = iota
	actionCopiesChecked

	// Work to consider after applying status changes.
	actionCleanupDue
	actionSnapshotSelected
)

// Actions borrow their inputs only until this pass writes status.
type action struct {
	kind     actionKind
	uid      string
	snapshot *snapshotv1alpha1.NodeCacheSnapshot
	result   *outcome
}

type plannedWork struct {
	local *operation
}

// Deselections free rows and completed inspections claim them. Handle both
// before deciding which selected copies still need inspection.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []action {
	var actions []action
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if snapshotDeselected(obj, row) {
			actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
		}
	}
	for i := range c.finished {
		result := &c.finished[i]
		actions = append(actions, action{kind: actionCopiesChecked, result: result})
	}

	if c.local != nil {
		return actions
	}
	if !c.cleaned {
		if c.due(cacheCleanKey, now) {
			actions = append(actions, action{kind: actionCleanupDue})
		}
		return actions
	}
	for i := range obj.Spec.Snapshots {
		actions = append(actions, action{kind: actionSnapshotSelected, snapshot: &obj.Spec.Snapshots[i]})
	}
	return actions
}

func (c *Controller) handleAction(_ context.Context, next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, a action, now time.Time) {
	switch a.kind {
	case actionSnapshotDeselected:
		c.onSnapshotDeselected(next, a.uid)
	case actionCopiesChecked:
		for target, found := range a.result.checkedCopies {
			target.onCopyChecked(next, found)
		}
	case actionCleanupDue:
		work.local = &operation{kind: opClean}
	case actionSnapshotSelected:
		c.onSnapshotSelected(next, work, a.snapshot, now)
	}
}
