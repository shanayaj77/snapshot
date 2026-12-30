// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type actionKind int

const (
	// Changes since the last pass.
	actionFillWithdrawn actionKind = iota
	actionSnapshotDeselected
	actionFillFinished
	actionCopiesChecked
	actionRemovalFinished
	actionCopyMissing

	// Work to consider after applying status changes.
	actionCleanupDue
	actionPlanCopies
)

// A completion action carries the worker result until the controller applies it.
type action struct {
	kind    actionKind
	uid     string
	result  *outcome
	missing localcopy.Decision
}

type plannedWork struct {
	local, fill *operation
	waitForFill bool
}

// Apply results and changes in ownership before choosing work that needs
// a free row, disk space, or access to the same directory.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache) []action {
	var actions []action
	if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
		actions = append(actions, action{kind: actionFillWithdrawn})
	}
	if c.cleaned {
		for i := range obj.Status.Snapshots {
			row := &obj.Status.Snapshots[i]
			if snapshotDeselected(obj, row) {
				actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
			}
		}
	}
	actions = append(actions, c.finished...)
	if (!c.cleaned || c.drainUID != "") && c.local == nil && c.fill == nil && !c.failures[cacheCleanKey].deferred {
		return append(actions, action{kind: actionCleanupDue})
	}
	if !c.cleaned {
		return actions
	}
	for _, observed := range c.view.drainMissing() {
		actions = append(actions, action{kind: actionCopyMissing, missing: observed})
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
	case actionRemovalFinished:
		c.onRemovalFinished(next, a.result)
	case actionCopyMissing:
		c.onCopyMissing(next, a.missing)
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
	grant, free := c.fillCandidate(next, work, now)
	storeReady := grant != nil && c.broker.StoreReady()
	if checks := c.nextInspections(next, grant, free, storeReady); len(checks) > 0 {
		work.local = &operation{kind: opInspect, targets: checks}
		return
	}

	// Only an unrelated removal can run alongside a new fill.
	if c.local == nil {
		if removal := c.nextRemoval(next); removal != nil {
			work.local = &operation{kind: opRemove, row: *removal}
		}
	}
	if grant != nil && !needsPendingDiscovery(next, grant, free) {
		if !storeReady {
			work.waitForFill = true
			return
		}
		if c.local == nil || (c.local.kind == opRemove && c.local.row.ContentUID != grant.ContentUID) {
			work.fill = c.onFillGranted(next, grant, free)
		}
	}
}

func (c *Controller) nextInspections(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot,
	free uint64, storeReady bool,
) []inspection {
	if c.local != nil || c.fill != nil {
		return nil
	}
	if checks := c.pendingChecks(next); len(checks) > 0 {
		return checks
	}
	return c.discoveryChecks(next, grant, free, storeReady)
}
