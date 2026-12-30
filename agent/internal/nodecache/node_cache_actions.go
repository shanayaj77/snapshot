// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type actionKind int

const (
	// Changes since the last pass.
	actionFillWithdrawn actionKind = iota
	actionSnapshotDeselected
	actionFillFinished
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
	local, fill *operation
	waitForFill bool
}

// Deselections free rows and completed inspections claim them. Handle both
// before deciding which selected copies still need inspection.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache) []action {
	var actions []action
	if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
		actions = append(actions, action{kind: actionFillWithdrawn})
	}
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if snapshotDeselected(obj, row) {
			actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
		}
	}
	actions = append(actions, c.finished...)
	if c.local != nil || c.fill != nil {
		return actions
	}
	if (!c.cleaned || c.drainUID != "") && c.local == nil && c.fill == nil && !c.failures[cacheCleanKey].deferred {
		return append(actions, action{kind: actionCleanupDue})
	}
	if !c.cleaned {
		return actions
	}
	return append(actions, action{kind: actionPlanCopies})
}

func (c *Controller) handleAction(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, a action, now time.Time) {
	switch a.kind {
	case actionFillWithdrawn:
		c.onFillWithdrawn()
	case actionSnapshotDeselected:
		c.onSnapshotDeselected(next, a.uid)
	case actionFillFinished:
		c.onFillFinished(next, a.result)
	case actionCopiesChecked:
		c.onCopiesChecked(next, a.result, now)
	case actionCleanupDue:
		work.local = &operation{kind: opClean}
	case actionPlanCopies:
		c.planCopies(next, work, now)
	}
}

// Use one grant and space calculation for the whole inspection batch.
func (c *Controller) planCopies(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, now time.Time) {
	if checks := c.pendingChecks(next); len(checks) > 0 {
		work.local = &operation{kind: opInspect, targets: checks}
		return
	}

	grant, free := c.fillCandidate(next, work, now)
	storeReady := grant != nil && c.broker.StoreReady()
	if checks := c.discoveryChecks(next, grant, free, storeReady); len(checks) > 0 {
		work.local = &operation{kind: opInspect, targets: checks}
		return
	}
	if grant != nil && !needsPendingDiscovery(next, grant, free) {
		if !storeReady {
			work.waitForFill = true
			return
		}
		work.fill = c.onFillGranted(next, grant, free)
	}
}
