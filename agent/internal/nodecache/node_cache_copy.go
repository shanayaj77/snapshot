// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"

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
	artifactUID := target.snapshot.ArtifactUID
	if artifactUID == "" {
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errCacheInvalidCopy}
	}
	found := c.inspectCopy(ctx, target.uid)
	if found.State != CopyPresent {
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

func (c *Controller) needsDiscovery(next *snapshotv1alpha1.SnapshotNodeCache, s *snapshotv1alpha1.NodeCacheSnapshot) bool {
	return s.ArtifactUID != "" && cacheRow(next, s.ContentUID) == nil && !c.failures[s.ContentUID].deferred
}

func (c *Controller) discoveryChecks(next *snapshotv1alpha1.SnapshotNodeCache) []inspection {
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return nil
	}
	var targets []inspection
	for i := range next.Spec.Snapshots {
		selected := &next.Spec.Snapshots[i]
		if c.needsDiscovery(next, selected) {
			targets = append(targets, inspection{uid: selected.ContentUID, snapshot: selected.DeepCopy()})
		}
	}
	return targets
}

func (c *Controller) planCopies(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork) {
	if targets := c.discoveryChecks(next); len(targets) > 0 {
		work.local = &operation{kind: opInspect, targets: targets}
	}
}

// Report existing copies first so they get any remaining status rows.
func (c *Controller) onCopiesChecked(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome) {
	for _, present := range []bool{true, false} {
		for i, found := range result.findings {
			if !found.State.unresolved() && (found.State == CopyPresent) == present {
				result.op.targets[i].onCopyChecked(next, found)
			}
		}
	}
}

// A result can outlive the status row or the selected directory it describes.
func (target inspection) matches(row *snapshotv1alpha1.NodeCacheSnapshotStatus, selected *snapshotv1alpha1.NodeCacheSnapshot) bool {
	return row == nil && selected != nil && sameSelection(target.snapshot, selected)
}

func (target inspection) onCopyChecked(next *snapshotv1alpha1.SnapshotNodeCache, found finding) {
	row, selected := cacheRow(next, target.uid), cacheSelection(next, target.uid)
	if !target.matches(row, selected) {
		return
	}
	recordDiscoveredCopy(next, selected, found)
}

func recordDiscoveredCopy(next *snapshotv1alpha1.SnapshotNodeCache, selected *snapshotv1alpha1.NodeCacheSnapshot, found finding) {
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return
	}
	if found.State == CopyPresent {
		row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: selected.ContentUID}
		setRow(next, readyRow(row, selected.ArtifactUID, found.Size))
		return
	}
	// Remember which source was checked so a later grant can use that result.
	pending := cachePending(*selected, nil)
	pending.ArtifactUID = selected.ArtifactUID
	setRow(next, *pending)
}
