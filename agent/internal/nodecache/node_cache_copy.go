// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CopyStatus describes PageBroker's answer for one directory.
type CopyStatus struct {
	State      CopyState
	Size       uint64
	Containers []string
}

var (
	errInspectionDenied  = errors.New("node cache inspection: permission denied")
	errInspectionTimeout = errors.New("node cache inspection timed out")
)

func validateCacheManifest(uid, container string, data []byte) error {
	manifest, err := types.ParseManifest(data)
	if err != nil || !manifest.Artifact.Matches(uid, container) {
		return errCacheInvalidCopy
	}
	return nil
}

// CopyState describes a directory at the time of an inspection or presence probe.
type CopyState int

const (
	// CopyUnknown means that PageBroker gave no conclusive answer.
	CopyUnknown CopyState = iota
	// CopyAbsent means that nothing is at the destination.
	CopyAbsent
	// CopyPresent means the path exists. Only a full inspection validates the manifests.
	CopyPresent
	// CopyBlocked means that the destination holds something else.
	CopyBlocked
	// CopyUnreadable means that PageBroker could not read the directory.
	CopyUnreadable
	// PageBroker is still cleaning up the detached directory.
	CopyRemoving
)

func (state CopyState) unresolved() bool {
	return state == CopyUnknown || state == CopyUnreadable || state == CopyRemoving
}

// finding is what PageBroker reports for one copy.
type finding struct {
	CopyStatus
	artifactUID string
	err         error
}

// inspectCopy asks about the physical directory. An error never proves absence.
func (c *Controller) inspectCopy(ctx context.Context, uid string, expected []string) finding {
	probeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	status, err := c.broker.Inspect(probeCtx, uid)
	if probeCtx.Err() != nil {
		err = probeCtx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = errInspectionTimeout
	}
	found := finding{artifactUID: uid}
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
	case len(status.Containers) == 0 || expected != nil && !sameContainers(expected, status.Containers):
		found.State = CopyBlocked
	default:
		found.CopyStatus = status
	}
	return found
}

// PageBroker returns unique names in sorted order. Kubernetes can list them in any order.
func sameContainers(expected, actual []string) bool {
	names := slices.Clone(expected)
	slices.Sort(names)
	return slices.Equal(names, actual)
}

// inspect looks at one copy. It never changes the disk.
func (c *Controller) inspect(ctx context.Context, target inspection) finding {
	if target.purpose == verifyMissingContainer {
		return c.inspectMissing(ctx, target)
	}
	// A row that holds a directory names it. Otherwise the selection does.
	artifactUID := target.artifactUID
	if artifactUID == "" && target.snapshot != nil {
		artifactUID = target.snapshot.ArtifactUID
	}
	if artifactUID == "" || target.snapshot != nil && target.snapshot.ArtifactUID != artifactUID {
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errCacheInvalidCopy}
	}
	found := c.inspectCopy(ctx, artifactUID, nil)
	if found.State != CopyPresent {
		return found
	}
	if target.snapshot != nil {
		// Something is at the destination. The content names the containers
		// that a complete copy holds.
		uid, names, err := c.copyIdentity(ctx, *target.snapshot)
		switch {
		case errors.Is(err, errCacheInvalidCopy), err == nil && uid != artifactUID:
			return finding{CopyStatus: CopyStatus{State: CopyBlocked}, artifactUID: artifactUID}
		case err == nil:
			if !sameContainers(names, found.Containers) {
				return finding{CopyStatus: CopyStatus{State: CopyBlocked}, artifactUID: artifactUID}
			}
		case apierrors.IsNotFound(err) && target.artifactUID != "":
			// The content is gone. The names on disk are the only record.
		default:
			return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: err}
		}
	}
	return found
}

// copyIdentity reads the content of a selected copy for the UID of its
// directory and for its containers.
func (c *Controller) copyIdentity(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) (string, []string, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content); err != nil {
		// A slow content read ends the batch just like a slow broker call.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(readCtx.Err(), context.DeadlineExceeded) {
			return "", nil, errInspectionTimeout
		}
		return "", nil, err
	}
	if string(content.UID) != s.ContentUID {
		return "", nil, errCacheInvalidCopy
	}
	return cacheContentIdentity(content)
}

// cacheContentIdentity returns the UID of the directory of a content, and its
// containers. For an imported content the UID is the one in its artifact handle.
func cacheContentIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, []string, error) {
	uid, importedContainer, err := localcopy.ArtifactIdentity(content)
	if err != nil || len(uid) > snapshotv1alpha1.NodeCacheMaxArtifactUIDLength {
		return "", nil, errCacheInvalidCopy
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", nil, errCacheInvalidCopy
	}
	var containers []string
	if content.IsImported() {
		containers = []string{importedContainer}
	} else {
		containers = content.Spec.Source.PodRef.Containers
	}
	if len(containers) == 0 {
		return "", nil, errCacheInvalidCopy
	}
	seen := make(map[string]bool, len(containers))
	for _, name := range containers {
		if artifact.ValidatePathElement("container", name) != nil || seen[name] {
			return "", nil, errCacheInvalidCopy
		}
		seen[name] = true
	}
	return uid, containers, nil
}

// Only a missing-container check can run beside a fill. It cannot add bytes.
func (c *Controller) pendingChecks(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []inspection {
	var targets []inspection
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		if !c.retryDue(row.ContentUID, now) {
			continue
		}
		selected := cacheSelection(next, row.ContentUID)
		target := inspection{uid: row.ContentUID, from: row.State, artifactUID: cacheRowArtifactUID(row)}
		switch {
		case c.fill == nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling:
			target.purpose = resolveFill
			target.withdrawn = c.withdrawn != nil && c.withdrawn.fillingRow(next) == row
		case c.fill == nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && selected == nil:
			target.purpose = recoverWithdrawnCopy
		case row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil:
			target.container, target.report = c.view.nextMiss(row.ContentUID)
			if target.report == nil || c.fill != nil && c.fill.snapshot.ArtifactUID == target.artifactUID {
				continue
			}
			target.purpose = verifyMissingContainer
		default:
			continue
		}
		target.snapshot = selected.DeepCopy()
		targets = append(targets, target)
	}
	return targets
}

// Stage checks the granted directory when space is available. Other copies
// get one chance to contribute their size before the fill starts.
func (c *Controller) needsDiscovery(next *snapshotv1alpha1.SnapshotNodeCache, s, grant *snapshotv1alpha1.NodeCacheSnapshot,
	free uint64, now time.Time,
) bool {
	if s.ArtifactUID == "" || cacheRow(next, s.ContentUID) != nil || !c.retryDue(s.ContentUID, now) {
		return false
	}
	_, retry := c.retries[s.ContentUID]
	return grant == nil || free == 0 || s.ContentUID != grant.ContentUID && !retry
}

func (c *Controller) discoveryChecks(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot,
	free uint64, now time.Time,
) []inspection {
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return nil
	}
	var checks []inspection
	for i := range next.Spec.Snapshots {
		s := &next.Spec.Snapshots[i]
		if c.needsDiscovery(next, s, grant, free, now) {
			checks = append(checks, newDiscoveryInspection(s))
		}
	}
	return checks
}

func newDiscoveryInspection(s *snapshotv1alpha1.NodeCacheSnapshot) inspection {
	return inspection{purpose: discoverCopy, uid: s.ContentUID, snapshot: s.DeepCopy()}
}

// Report existing copies first so they get any remaining status rows.
func (result *outcome) checkedCopies(yield func(inspection, finding) bool) {
	for _, present := range []bool{true, false} {
		for i, found := range result.findings {
			target := result.op.targets[i]
			if found.State.unresolved() || (found.State == CopyPresent) != present {
				continue
			}
			if target.purpose == verifyMissingContainer && found.State != CopyAbsent {
				continue
			}
			if !yield(target, found) {
				return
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
		return selected == nil
	}
	if target.snapshot == nil || selected == nil {
		// An interrupted fill can publish even after its selection is gone.
		return target.purpose == resolveFill
	}
	return target.snapshot.ArtifactUID == selected.ArtifactUID && target.snapshot.ContentName == selected.ContentName
}

// A different content may have published the directory while this retry waited.
func sharedRetry(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot) bool {
	row := cacheRow(next, grant.ContentUID)
	if row == nil || row.Attempts == 0 {
		return false
	}
	for i := range next.Status.Snapshots {
		owner := &next.Status.Snapshots[i]
		if (owner.State == snapshotv1alpha1.NodeCacheCopyReady || owner.State == snapshotv1alpha1.NodeCacheCopyRemoving) && cacheRowArtifactUID(owner) == grant.ArtifactUID {
			return true
		}
	}
	return false
}

func (c *Controller) onCopyChecked(next *snapshotv1alpha1.SnapshotNodeCache, target inspection, found finding, now time.Time) {
	row, selected := cacheRow(next, target.uid), cacheSelection(next, target.uid)
	if !target.matches(row, selected) {
		return
	}
	switch target.purpose {
	case resolveFill:
		target.recoverFill(next, row, selected, found, now)
	case checkSharedRetry:
		if !cacheGrantMatches(next, *target.snapshot) {
			return
		}
		if found.State == CopyPresent {
			setRow(next, readyRow(*row, found.artifactUID, found.Size))
		} else if free, err := cacheFreeBytes(next, c.maxSize); err == nil && free == 0 {
			setRow(next, *refusedRow(*selected, row))
		}
	case verifyMissingContainer:
		markCopyMissing(row)
	case recoverWithdrawnCopy:
		recoverMissingCopy(next, row, found)
	case discoverCopy:
		recordDiscoveredCopy(next, selected, found)
	}
}

func recordDiscoveredCopy(next *snapshotv1alpha1.SnapshotNodeCache, selected *snapshotv1alpha1.NodeCacheSnapshot, found finding) {
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return
	}
	if found.State == CopyPresent {
		row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: selected.ContentUID}
		setRow(next, readyRow(row, found.artifactUID, found.Size))
		return
	}
	// Remember which directory was checked so a later grant can use that result.
	pending := cachePending(*selected, nil)
	pending.ArtifactUID = selected.ArtifactUID
	setRow(next, *pending)
}

// A deselected copy reported missing can still have files that PageBroker must remove.
func recoverMissingCopy(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus, found finding) {
	switch found.State {
	case CopyPresent:
		setRow(next, readyRow(*row, found.artifactUID, found.Size))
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
