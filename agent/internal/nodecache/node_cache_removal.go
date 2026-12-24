// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
)

// A check of the previous directory also expires when the selection changes.
func snapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if selected := cacheSelection(next, row.ContentUID); selected != nil {
		return checkedPending(row) && row.ArtifactUID != selected.ArtifactUID
	}
	switch row.State {
	case snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyPending:
		return true
	case snapshotv1alpha1.NodeCacheCopyFailed:
		return row.Reason != snapshotv1alpha1.NodeCacheCopyMissing
	default:
		return false
	}
}

func (c *Controller) onSnapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	row := cacheRow(next, uid)
	if row == nil {
		return
	}
	if row.State == snapshotv1alpha1.NodeCacheCopyReady {
		// Record Removing before PageBroker deletes anything.
		row.State = snapshotv1alpha1.NodeCacheCopyRemoving
		return
	}
	dropRow(next, uid)
}

func (c *Controller) onRemovalDue(next *snapshotv1alpha1.SnapshotNodeCache, uid string) *operation {
	row := cacheRow(next, uid)
	if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
		return nil
	}
	c.lastRemoved = uid
	return &operation{kind: opRemove, row: snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: uid}}
}

func (c *Controller) onRemovalFinished(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome) {
	removed := &result.op.row
	if !cacheRowsEqual(cacheRow(next, removed.ContentUID), removed) {
		return
	}
	if s := result.replacement; s != nil {
		selected := cacheSelection(next, s.ContentUID)
		if selected == nil || selected.ArtifactUID != s.ArtifactUID || selected.ContentName != s.ContentName {
			return
		}
		row := cacheRow(next, s.ContentUID)
		if row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
			return
		}
		// Replace the old row even when the status table is full.
		dropRow(next, removed.ContentUID)
		setRow(next, readyRow(*cachePending(*selected, nil), s.ArtifactUID, result.size))
	} else {
		dropRow(next, removed.ContentUID)
	}
	recheckSharedCopies(next, cacheRowArtifactUID(removed))
}

// nextRemoval returns the next row in Removing that is due, after the one
// tried last.
func (c *Controller) nextRemoval(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	var first, after *snapshotv1alpha1.NodeCacheSnapshotStatus
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		if row.State != snapshotv1alpha1.NodeCacheCopyRemoving || !c.retryDue(row.ContentUID, now) {
			continue
		}
		if first == nil || row.ContentUID < first.ContentUID {
			first = row
		}
		if row.ContentUID > c.lastRemoved && (after == nil || row.ContentUID < after.ContentUID) {
			after = row
		}
	}
	if after != nil {
		return after
	}
	return first
}

// deleteCopy deletes the directory of a Removing row, unless another selected
// copy uses the same directory.
func (c *Controller) deleteCopy(ctx context.Context, op *operation) outcome {
	removeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	directory := cacheRowArtifactUID(&op.row)
	live, err := c.read(removeCtx)
	if err != nil {
		return outcome{err: err}
	}
	if live == nil || live.UID != op.cacheUID || !cacheRowsEqual(cacheRow(live, op.row.ContentUID), &op.row) {
		return outcome{err: errCacheWithdrawn}
	}
	for _, entry := range live.Spec.Snapshots {
		if directoryOwnerUnclear(entry, cacheRow(live, entry.ContentUID)) {
			return outcome{err: errCacheUnavailable}
		}
	}
	if err := artifact.ValidatePathElement("artifact owner UID", directory); err != nil {
		return outcome{err: errCacheInvalidCopy}
	}
	if shared := sharedSelection(live, op.row.ContentUID, directory); shared != nil {
		return c.keepSharedDirectory(removeCtx, live, shared)
	}
	err = c.broker.Delete(removeCtx, uuid.NewString(), directory)
	if err != nil && !errors.Is(err, errCacheCopyInUse) {
		err = cacheSafeFailure(err)
	}
	return outcome{err: err}
}

// A missing or conflicting UID can hide another owner of the directory.
func directoryOwnerUnclear(entry snapshotv1alpha1.NodeCacheSnapshot, row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if entry.ArtifactUID == "" {
		return true
	}
	return row != nil && cacheRowHoldsDirectory(row) && cacheRowArtifactUID(row) != entry.ArtifactUID
}

// Prefer a copy that already accounts for this directory, then one we can verify.
func sharedSelection(obj *snapshotv1alpha1.SnapshotNodeCache, contentUID, directory string) *snapshotv1alpha1.NodeCacheSnapshot {
	var shared *snapshotv1alpha1.NodeCacheSnapshot
	for i := range obj.Spec.Snapshots {
		s := &obj.Spec.Snapshots[i]
		if s.ContentUID == contentUID || s.ArtifactUID != directory {
			continue
		}
		row := cacheRow(obj, s.ContentUID)
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady {
			return s
		}
		if shared == nil || row == nil || row.State == snapshotv1alpha1.NodeCacheCopyPending {
			shared = s
		}
	}
	return shared
}

// Wait for any detached tree to disappear before releasing the old reservation.
func (c *Controller) keepSharedDirectory(ctx context.Context, live *snapshotv1alpha1.SnapshotNodeCache, s *snapshotv1alpha1.NodeCacheSnapshot) outcome {
	state, err := c.broker.Probe(ctx, s.ArtifactUID, "")
	if err != nil || state == CopyAbsent {
		return outcome{err: err}
	}
	if state != CopyPresent {
		return outcome{err: errCacheUnavailable}
	}
	row := cacheRow(live, s.ContentUID)
	if row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
		// Preserve existing ownership and terminal failures.
		return outcome{}
	}
	// A probe alone does not validate the new owner's containers.
	found := c.inspect(ctx, newDiscoveryInspection(s))
	if found.State.unresolved() {
		return outcome{err: errCacheUnavailable}
	}
	if found.State == CopyPresent {
		return outcome{replacement: s, size: found.Size}
	}
	return outcome{}
}
