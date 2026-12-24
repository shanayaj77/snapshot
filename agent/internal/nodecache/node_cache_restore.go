// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreView is what the restore path reads. It holds the last node cache
// object that the controller accepted, and takes reports of missing copies.
type restoreView struct {
	object atomic.Pointer[snapshotv1alpha1.SnapshotNodeCache]
	notify func()

	mu      sync.Mutex
	pending map[missingPath]*missingReport
}

// RestoreAccess returns the view that restores read.
func (c *Controller) RestoreAccess() localcopy.Access { return c.view }

// Lookup says whether a restore can use the copy of a content. A restore uses
// a copy only while it is selected and Ready.
func (v *restoreView) Lookup(contentUID string) localcopy.Decision {
	decision := localcopy.Decision{ContentUID: contentUID}
	obj := v.object.Load()
	if obj == nil {
		return decision
	}
	decision.CacheUID = obj.UID
	decision.ResourceVersion = obj.ResourceVersion
	selected := cacheSelection(obj, contentUID)
	if selected != nil {
		decision.ContentName = selected.ContentName
	}
	if row := cacheRow(obj, contentUID); row != nil {
		decision.ArtifactUID = cacheRowArtifactUID(row)
		decision.Ready = row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil &&
			decision.ArtifactUID == selected.ArtifactUID
		decision.Removing = selected == nil || row.State == snapshotv1alpha1.NodeCacheCopyRemoving
	}
	return decision
}

// A heartbeat changes the object version even when the same copy stays Ready.
func sameReadyCopy(observed, current localcopy.Decision) bool {
	observed.ResourceVersion = current.ResourceVersion
	return observed.Ready && observed == current
}

type missingPath struct {
	uid, container string
}

type missingReport struct {
	observed   localcopy.Decision
	needsProbe bool
}

// Coalesce concurrent reports without losing the name of a missing container.
func (v *restoreView) ReportMissing(observed localcopy.Decision, container string) {
	v.mu.Lock()
	if container == "" || !sameReadyCopy(observed, v.Lookup(observed.ContentUID)) {
		v.mu.Unlock()
		return
	}
	path := missingPath{uid: observed.ContentUID, container: container}
	// Replacing the report keeps a newer miss safe from an older probe.
	previous := v.pending[path]
	v.pending[path] = &missingReport{observed: observed, needsProbe: previous != nil && previous.needsProbe}
	v.mu.Unlock()
	v.notify()
}

// Copy the keys under the lock. The handler reads the latest report for each key.
func (v *restoreView) pendingPaths() []missingPath {
	v.mu.Lock()
	paths := slices.Collect(maps.Keys(v.pending))
	v.mu.Unlock()
	slices.SortFunc(paths, func(a, b missingPath) int {
		return cmp.Or(cmp.Compare(a.uid, b.uid), cmp.Compare(a.container, b.container))
	})
	return paths
}

// Only a fresh report can skip a probe. A failed write requires a probe on retry.
func (c *Controller) onCopyMissing(next *snapshotv1alpha1.SnapshotNodeCache, path missingPath) {
	c.view.mu.Lock()
	defer c.view.mu.Unlock()
	report := c.view.pending[path]
	if report == nil {
		return
	}
	current := c.view.Lookup(path.uid)
	if !sameReadyCopy(report.observed, current) {
		delete(c.view.pending, path)
		return
	}
	if report.needsProbe {
		return
	}
	report.needsProbe = true
	if current.ResourceVersion == "" || report.observed.ResourceVersion != current.ResourceVersion {
		return
	}
	if !c.cleaned || c.directoryBusy(current.ArtifactUID) {
		return
	}
	row := cacheRow(next, path.uid)
	if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyReady {
		return
	}
	markCopyMissing(row)
}

// A different content can publish or remove the same directory.
func (c *Controller) directoryBusy(uid string) bool {
	if c.fill != nil && c.fill.snapshot.ArtifactUID == uid {
		return true
	}
	// A finished operation can still be waiting for its status write.
	for _, row := range c.view.object.Load().Status.Snapshots {
		if (row.State == snapshotv1alpha1.NodeCacheCopyFilling || row.State == snapshotv1alpha1.NodeCacheCopyRemoving) && cacheRowArtifactUID(&row) == uid {
			return true
		}
	}
	return c.local != nil && c.local.kind == opRemove && cacheRowArtifactUID(&c.local.row) == uid
}

// Pick one container per copy. Reports received after the pass started
// wait for the next wake so the controller can validate them first.
func (v *restoreView) nextMiss(uid string) (string, *missingReport) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for path, report := range v.pending {
		if path.uid == uid && report.needsProbe {
			return path.container, report
		}
	}
	return "", nil
}

// Recheck only the reported container when the original observation may be stale.
func (c *Controller) inspectMissing(ctx context.Context, target inspection) finding {
	probeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	state, err := c.broker.Probe(probeCtx, target.artifactUID, target.container)
	switch {
	case probeCtx.Err() == context.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded):
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errInspectionTimeout}
	case err != nil:
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: err}
	case state == CopyAbsent || state == CopyPresent || state == CopyRemoving:
		return finding{CopyStatus: CopyStatus{State: state}}
	default:
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errCacheUnavailable}
	}
}

// A probe can only dismiss the report it started with.
func (v *restoreView) resolveMiss(target inspection) {
	v.mu.Lock()
	defer v.mu.Unlock()
	path := missingPath{uid: target.uid, container: target.container}
	if v.pending[path] == target.report {
		delete(v.pending, path)
	}
}
