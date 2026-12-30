// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CopyStatus describes PageBroker's answer for one directory.
type CopyStatus struct {
	State CopyState
	Size  uint64
}

var (
	errInspectionDenied  = errors.New("node cache inspection: permission denied")
	errInspectionTimeout = errors.New("node cache inspection timed out")
)

// CopyState describes a directory at the time of an inspection or presence probe.
type CopyState int

const (
	// CopyUnknown means that PageBroker gave no conclusive answer.
	CopyUnknown CopyState = iota
	// CopyAbsent means that nothing is at the destination.
	CopyAbsent
	// CopyPresent means the path exists. Only Inspect establishes ownership.
	CopyPresent
	// CopyBlocked means that the destination holds something else.
	CopyBlocked
	// CopyUnreadable means that PageBroker could not read the directory.
	CopyUnreadable
	// A detached directory still occupies disk space.
	CopyRemoving
)

func (state CopyState) unresolved() bool {
	return state == CopyUnknown || state == CopyUnreadable || state == CopyRemoving
}

// finding is what PageBroker reports for one copy.
type finding struct {
	CopyStatus
	err error
}

// inspectCopy asks about the physical directory. An error never proves absence.
func (c *Controller) inspectCopy(ctx context.Context, uid string) finding {
	if artifact.ValidatePathElement("local content UID", uid) != nil {
		return finding{err: errCacheInvalidCopy}
	}
	probeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	status, err := c.broker.Inspect(probeCtx, uid)
	if probeCtx.Err() != nil {
		err = probeCtx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = errInspectionTimeout
	}
	var found finding
	switch {
	case errors.Is(err, errInspectionDenied):
		found.State, found.err = CopyUnreadable, err
	case errors.Is(err, errCacheInvalidCopy):
		found.State = CopyBlocked
	case err != nil:
		found.err = err
	case status.State == CopyAbsent || status.State == CopyBlocked || status.State == CopyRemoving:
		found.State = status.State
	case status.State != CopyPresent:
		found.err = errCacheUnavailable
	default:
		found.CopyStatus = status
	}
	return found
}

// inspect looks at one copy. It never changes the disk.
func (c *Controller) inspect(ctx context.Context, target inspection) finding {
	// Check source identity separately from the local directory name.
	artifactUID := target.artifactUID
	if artifactUID == "" && target.snapshot != nil {
		artifactUID = target.snapshot.ArtifactUID
	}
	if target.snapshot != nil && (artifactUID == "" || target.snapshot.ArtifactUID != artifactUID) {
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errCacheInvalidCopy}
	}
	found := c.inspectCopy(ctx, target.uid)
	// A live fill already validated its source before Commit.
	if found.State != CopyPresent || target.snapshot == nil || target.commitFailure != nil {
		return found
	}
	content, err := c.readContent(ctx, target.snapshot.ContentName)
	if err != nil && !errors.Is(err, errCacheInvalidCopy) {
		return finding{err: err}
	}
	if err == nil && string(content.UID) == target.snapshot.ContentUID {
		if uid, _, err := cacheContentIdentity(content); err == nil && uid == artifactUID {
			return found
		}
	}
	return finding{CopyStatus: CopyStatus{State: CopyBlocked}}
}

func (c *Controller) readContent(ctx context.Context, name string) (*snapshotv1alpha1.PodSnapshotContent, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: name}, content)
	// A slow content read ends the batch just like a slow broker call.
	if err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(readCtx.Err(), context.DeadlineExceeded)) {
		return nil, errInspectionTimeout
	}
	return content, err
}

// cacheContentIdentity returns the source UID and, for an import, the
// container named by its artifact handle.
func cacheContentIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, string, error) {
	uid, importedContainer, err := localcopy.ArtifactIdentity(content)
	if err != nil || len(uid) > snapshotv1alpha1.NodeCacheMaxArtifactUIDLength {
		return "", "", errCacheInvalidCopy
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", "", errCacheInvalidCopy
	}
	return uid, importedContainer, nil
}

// Resolve interrupted fills and withdrawn copies before discovery.
func (c *Controller) pendingChecks(next *snapshotv1alpha1.SnapshotNodeCache) []inspection {
	var targets []inspection
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		selected := cacheSelection(next, row.ContentUID)
		target := inspection{uid: row.ContentUID, from: row.State, artifactUID: cacheRowArtifactUID(row)}
		switch {
		case row.State == snapshotv1alpha1.NodeCacheCopyFilling:
			target.purpose = resolveFill
			target.commitFailure = c.commitFailure
		case selected == nil && needsWithdrawalCheck(row):
			target.purpose = recoverWithdrawnCopy
			target.withdrawnRow = row.DeepCopy()
		default:
			continue
		}
		if c.deferredInspection(target.uid, target.purpose) {
			continue
		}
		target.snapshot = selected.DeepCopy()
		targets = append(targets, target)
	}
	return targets
}

// A Pending grant can use a local copy at capacity without a download.
func needsPendingDiscovery(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot, free uint64) bool {
	if grant == nil || free != 0 {
		return false
	}
	row := cacheRow(next, grant.ContentUID)
	return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending &&
		(!checkedPending(row) || row.ArtifactUID != grant.ArtifactUID)
}

func (c *Controller) discoveryChecks(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot,
	free uint64, storeReady bool,
) []inspection {
	var checks []inspection
	if needsPendingDiscovery(next, grant, free) && !c.deferredInspection(grant.ContentUID, discoverCopy) {
		target := newDiscoveryInspection(grant)
		target.from = snapshotv1alpha1.NodeCacheCopyPending
		checks = append(checks, target)
	}
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return checks
	}
	// A fill waiting for the store must not delay local discovery.
	prioritizeFill := storeReady && free > 0
	for i := range next.Spec.Snapshots {
		s := &next.Spec.Snapshots[i]
		if s.ArtifactUID == "" || cacheRow(next, s.ContentUID) != nil || c.deferredInspection(s.ContentUID, discoverCopy) {
			continue
		}
		if _, retry := c.failures[s.ContentUID]; retry && prioritizeFill && s.ContentUID != grant.ContentUID {
			continue
		}
		checks = append(checks, newDiscoveryInspection(s))
	}
	return checks
}

func newDiscoveryInspection(s *snapshotv1alpha1.NodeCacheSnapshot) inspection {
	return inspection{purpose: discoverCopy, uid: s.ContentUID, snapshot: s.DeepCopy()}
}

// Report existing copies first so they get any remaining status rows.
func (c *Controller) onCopiesChecked(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome, now time.Time) {
	for _, present := range []bool{true, false} {
		for i, found := range result.findings {
			if !found.State.unresolved() && (found.State == CopyPresent) == present {
				c.onCopyChecked(next, result.op.targets[i], found, now)
			}
		}
	}
}

// A result can outlive the status row or the selected directory it describes.
func (target inspection) matches(row *snapshotv1alpha1.NodeCacheSnapshotStatus, selected *snapshotv1alpha1.NodeCacheSnapshot) bool {
	var state snapshotv1alpha1.NodeCacheCopyState
	if row != nil {
		state = row.State
		if target.artifactUID != "" && target.artifactUID != cacheRowArtifactUID(row) {
			return false
		}
	}
	if state != target.from {
		return false
	}
	if target.purpose == recoverWithdrawnCopy {
		return selected == nil && cacheRowsEqual(row, target.withdrawnRow)
	}
	if target.snapshot == nil || selected == nil {
		// An interrupted fill can publish even after its selection is gone.
		return target.purpose == resolveFill
	}
	return sameSelection(target.snapshot, selected)
}

func (c *Controller) onCopyChecked(next *snapshotv1alpha1.SnapshotNodeCache, target inspection, found finding, now time.Time) {
	row, selected := cacheRow(next, target.uid), cacheSelection(next, target.uid)
	if !target.matches(row, selected) {
		return
	}
	switch target.purpose {
	case resolveFill:
		target.recoverFill(next, row, selected, found, now)
	case recoverWithdrawnCopy:
		recoverWithdrawnDirectory(next, row, found)
	case discoverCopy:
		c.recordDiscoveredCopy(next, row, selected, found)
	}
}

func (c *Controller) recordDiscoveredCopy(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus,
	selected *snapshotv1alpha1.NodeCacheSnapshot, found finding,
) {
	if row != nil {
		if !cacheGrantMatches(next, *selected) {
			return
		}
	} else if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return
	}
	if found.State == CopyPresent {
		setRow(next, readyRow(*cachePending(*selected, nil), selected.ArtifactUID, found.Size))
		return
	}
	if row != nil {
		if free, err := cacheFreeBytes(next, c.maxSize); err == nil && free == 0 {
			setRow(next, *refusedRow(*selected, row))
		}
		return
	}
	// Remember which source was checked so a later grant can use that result.
	pending := cachePending(*selected, nil)
	pending.ArtifactUID = selected.ArtifactUID
	setRow(next, *pending)
}

// Only a managed copy can enter Removing.
func recoverWithdrawnDirectory(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus, found finding) {
	switch found.State {
	case CopyPresent:
		removing := readyRow(*row, row.ArtifactUID, found.Size)
		removing.State = snapshotv1alpha1.NodeCacheCopyRemoving
		*row = removing
	case CopyAbsent, CopyBlocked:
		dropRow(next, row.ContentUID)
	}
}

func markCopyMissing(row *snapshotv1alpha1.NodeCacheSnapshotStatus) {
	row.State = snapshotv1alpha1.NodeCacheCopyFailed
	row.Reason = snapshotv1alpha1.NodeCacheCopyMissing
	row.ArtifactUID = cacheRowArtifactUID(row)
	row.Size = nil
	row.Message = "a restore found no local copy"
}
