// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type actionKind int

const (
	// Changes since the last pass.
	actionSnapshotDeselected actionKind = iota
	actionCopiesChecked

	// Work to consider after applying status changes.
	actionCleanupDue
	actionPlanCopies
)

// A completion action carries the worker result until the controller applies it.
type action struct {
	kind   actionKind
	uid    string
	result *outcome
}

type plannedWork struct {
	local *operation
}

// Deselections free rows and completed inspections claim them. Handle both
// before deciding which selected copies still need inspection.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache) []action {
	var actions []action
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if snapshotDeselected(obj, row) {
			actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
		}
	}
	actions = append(actions, c.finished...)
	if c.local != nil {
		return actions
	}
	if !c.cleaned {
		if _, pending := c.failures[cacheCleanKey]; !pending {
			actions = append(actions, action{kind: actionCleanupDue})
		}
		return actions
	}
	actions = append(actions, action{kind: actionPlanCopies})
	return actions
}

func (c *Controller) handleAction(_ context.Context, next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, a action) {
	switch a.kind {
	case actionSnapshotDeselected:
		c.onSnapshotDeselected(next, a.uid)
	case actionCopiesChecked:
		c.onCopiesChecked(next, a.result)
	case actionCleanupDue:
		work.local = &operation{kind: opClean}
	case actionPlanCopies:
		c.planCopies(next, work)
	}
}
