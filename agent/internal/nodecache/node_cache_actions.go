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

	// Work to consider after applying status changes.
	actionCleanupDue
	actionPlanCopies
)

// Actions borrow their inputs only until this pass writes status.
type action struct {
	kind   actionKind
	uid    string
	result *outcome
}

type plannedWork struct {
	local, fill  *operation
	waitForStore bool
}

// Deselections free rows and completed inspections claim them. Handle both
// before deciding which selected copies still need inspection.
func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []action {
	var actions []action
	if c.fill != nil && !cacheGrantMatches(obj, c.fill.snapshot) {
		actions = append(actions, action{kind: actionFillWithdrawn})
	}
	if c.unconfirmed != nil {
		actions = append(actions, action{kind: actionFillStartUnconfirmed})
	}
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if snapshotDeselected(obj, row) {
			actions = append(actions, action{kind: actionSnapshotDeselected, uid: row.ContentUID})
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
		case opInspect:
			actions = append(actions, action{kind: actionCopiesChecked, result: result})
		}
	}

	if c.local != nil || c.fill != nil {
		return actions
	}
	if !c.cleaned {
		if c.retryDue(cacheCleanKey, now) {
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
	// Confirming a lost status reply can start a fill earlier in this pass.
	if c.fill != nil {
		return
	}
	if checks := c.pendingChecks(next, now); len(checks) > 0 {
		work.local = &operation{kind: opInspect, targets: checks}
		return
	}

	grant, free := c.fillCandidate(next, now)
	if grant != nil && !c.broker.StoreReady() {
		// Discovery can still find a local copy while the stores sync.
		work.waitForStore = true
		grant = nil
	}
	// At capacity, another owner may already have published the shared directory.
	if grant != nil && free == 0 && sharedRetry(next, grant) {
		if c.retryDue(grant.ContentUID, now) {
			target := inspection{
				purpose:  checkSharedRetry,
				uid:      grant.ContentUID,
				from:     snapshotv1alpha1.NodeCacheCopyPending,
				snapshot: grant.DeepCopy(),
			}
			work.local = &operation{kind: opInspect, targets: []inspection{target}}
			return
		}
		// Other copies can still be inspected while this retry waits.
		grant = nil
	}

	if checks := c.discoveryChecks(next, grant, free, now); len(checks) > 0 {
		work.local = &operation{kind: opInspect, targets: checks}
		return
	}
	if grant != nil {
		work.fill = c.onFillGranted(next, grant.ContentUID, free)
	}
}
