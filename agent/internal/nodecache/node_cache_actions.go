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
	actionFillWithdrawn actionKind = iota
	actionFillStartUnconfirmed
	actionSnapshotDeselected
	actionFillFinished
	actionCopiesChecked
	actionRemovalFinished
	actionCopyMissing

	// Work to consider after applying status changes.
	actionCleanupDue
	actionPlanCopies
)

// Actions borrow their inputs only until this pass writes status.
type action struct {
	kind    actionKind
	uid     string
	result  *outcome
	missing missingPath
}

type plannedWork struct {
	local, fill  *operation
	waitForStore bool
}

// Apply results and changes in ownership before choosing work that needs
// a free row, disk space, or access to the same directory.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []action {
	var actions []action
	if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
		actions = append(actions, action{kind: actionFillWithdrawn})
	}
	if c.unconfirmed != nil {
		actions = append(actions, action{kind: actionFillStartUnconfirmed})
	}
	if c.cleaned {
		for i := range obj.Status.Snapshots {
			row := &obj.Status.Snapshots[i]
			if snapshotDeselected(obj, row) {
				actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
			}
		}
	}
	for i := range c.finished {
		result := &c.finished[i]
		switch result.op.kind {
		case opFill:
			// Leave an uncertain copy in Filling so pendingChecks verifies it on disk.
			if result.fill != fillUncertain {
				actions = append(actions, action{kind: actionFillFinished, result: result})
			}
		case opRemove:
			if result.err == nil {
				actions = append(actions, action{kind: actionRemovalFinished, result: result})
			}
		case opInspect:
			actions = append(actions, action{kind: actionCopiesChecked, result: result})
		}
	}
	for _, path := range c.view.pendingPaths() {
		actions = append(actions, action{kind: actionCopyMissing, missing: path})
	}

	if !c.cleaned {
		if c.local == nil && c.fill == nil && c.retryDue(cacheCleanKey, now) {
			actions = append(actions, action{kind: actionCleanupDue})
		}
		return actions
	}
	return append(actions, action{kind: actionPlanCopies})
}

func (c *Controller) handleAction(ctx context.Context, next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, a action, now time.Time) {
	switch a.kind {
	case actionFillWithdrawn:
		c.onFillWithdrawn()
	case actionFillStartUnconfirmed:
		c.onFillStartUnconfirmed(ctx, next)
	case actionSnapshotDeselected:
		c.onSnapshotDeselected(next, a.uid)
	case actionFillFinished:
		c.onFillFinished(next, a.result)
	case actionRemovalFinished:
		c.onRemovalFinished(next, a.result)
	case actionCopyMissing:
		c.onCopyMissing(next, a.missing)
	case actionCopiesChecked:
		for target, found := range a.result.checkedCopies {
			c.onCopyChecked(next, target, found, now)
		}
	case actionCleanupDue:
		work.local = &operation{kind: opClean}
	case actionPlanCopies:
		c.planCopies(next, work, now)
	}
}

// Use one grant and space calculation for the whole inspection batch.
func (c *Controller) planCopies(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, now time.Time) {
	grant, free := c.fillCandidate(next, now)
	if grant != nil && !c.broker.StoreReady() {
		// Discovery can still find a local copy while the stores sync.
		work.waitForStore = true
		grant = nil
	}

	if checks := c.nextInspections(next, grant, free, now); len(checks) > 0 {
		// Pending checks defer the fill for this pass even if a removal wins.
		work.local = c.chooseInspectionOrRemoval(next, now, checks)
		return
	}

	// At capacity, another owner may already have published the shared directory.
	if grant != nil && free == 0 && sharedRetry(next, grant) {
		if c.local == nil && c.retryDue(grant.ContentUID, now) {
			target := inspection{
				purpose:  checkSharedRetry,
				uid:      grant.ContentUID,
				from:     snapshotv1alpha1.NodeCacheCopyPending,
				snapshot: grant.DeepCopy(),
			}
			work.local = &operation{kind: opInspect, targets: []inspection{target}}
			return
		}
		grant = nil
	}

	// Only an unrelated removal can run alongside a new fill.
	var removal *snapshotv1alpha1.NodeCacheSnapshotStatus
	if c.local == nil {
		removal = c.nextRemoval(next, now)
		if removal != nil {
			work.local = c.onRemovalDue(next, removal.ContentUID)
		}
	}
	if grant != nil && canFillAlongside(grant, c.local, removal) {
		work.fill = c.onFillGranted(next, grant.ContentUID, free)
	}
}

func (c *Controller) nextInspections(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot,
	free uint64, now time.Time,
) []inspection {
	if c.local != nil {
		return nil
	}
	// During a fill, only pending probes in other directories may run.
	if checks := c.pendingChecks(next, now); len(checks) > 0 || c.fill != nil {
		return checks
	}
	return c.discoveryChecks(next, grant, free, now)
}

// Recovery and fresh checks keep priority. A series of timeouts must not prevent a delete.
func (c *Controller) chooseInspectionOrRemoval(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time, checks []inspection) *operation {
	inspect := &operation{kind: opInspect, targets: checks}
	if !c.inspectionTimedOut {
		return inspect
	}
	for _, target := range checks {
		canYield := target.purpose == discoverCopy || target.purpose == verifyMissingContainer
		if !canYield || c.retries[target.uid].failures == 0 {
			return inspect
		}
	}
	if row := c.nextRemoval(next, now); row != nil {
		return c.onRemovalDue(next, row.ContentUID)
	}
	return inspect
}
