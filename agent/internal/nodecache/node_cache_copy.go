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
	artifactUID string
	err         error
}

// inspectCopy asks about the physical directory. An error never proves absence.
func (c *Controller) inspectCopy(ctx context.Context, uid string) finding {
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
	found := c.inspectCopy(ctx, artifactUID)
	if found.State != CopyPresent {
		return found
	}
	uid, err := c.copyIdentity(ctx, *target.snapshot)
	switch {
	case errors.Is(err, errCacheInvalidCopy), err == nil && uid != artifactUID:
		return finding{CopyStatus: CopyStatus{State: CopyBlocked}, artifactUID: artifactUID}
	case err != nil:
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: err}
	}
	return found
}

// A status row and a selection must still refer to the same physical artifact.
func (c *Controller) copyIdentity(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) (string, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content); err != nil {
		// A slow content read ends the batch just like a slow broker call.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(readCtx.Err(), context.DeadlineExceeded) {
			return "", errInspectionTimeout
		}
		return "", err
	}
	if string(content.UID) != s.ContentUID {
		return "", errCacheInvalidCopy
	}
	uid, _, err := cacheContentIdentity(content)
	return uid, err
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

func (c *Controller) needsDiscovery(next *snapshotv1alpha1.SnapshotNodeCache, s *snapshotv1alpha1.NodeCacheSnapshot, now time.Time) bool {
	return s.ArtifactUID != "" && cacheRow(next, s.ContentUID) == nil && c.due(s.ContentUID, now)
}

func (c *Controller) onSnapshotSelected(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, s *snapshotv1alpha1.NodeCacheSnapshot, now time.Time) {
	if len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots || !c.needsDiscovery(next, s, now) {
		return
	}
	if work.local == nil {
		work.local = &operation{kind: opInspect}
	}
	work.local.targets = append(work.local.targets, inspection{uid: s.ContentUID, snapshot: s.DeepCopy()})
}

// Report existing copies first so they get any remaining status rows.
func (result *outcome) checkedCopies(yield func(inspection, finding) bool) {
	for _, present := range []bool{true, false} {
		for i, found := range result.findings {
			target := result.op.targets[i]
			if found.State.unresolved() || (found.State == CopyPresent) != present {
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
	return row == nil && selected != nil &&
		target.snapshot.ArtifactUID == selected.ArtifactUID && target.snapshot.ContentName == selected.ContentName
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
		setRow(next, readyRow(row, found.artifactUID, found.Size))
		return
	}
	// Remember which directory was checked so a later grant can use that result.
	pending := cachePending(*selected, nil)
	pending.ArtifactUID = selected.ArtifactUID
	setRow(next, *pending)
}
