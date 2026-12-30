// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	errCacheShutdown    = errors.New("cache controller stopped")
	errCacheUnavailable = errors.New("copy transfer unavailable")
	errCacheAccounting  = errors.New("node cache byte accounting is invalid")
	errCacheInvalidCopy = localcopy.ErrInvalidCopy
)

func cacheSelection(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshot {
	if obj == nil {
		return nil
	}
	for i := range obj.Spec.Snapshots {
		if obj.Spec.Snapshots[i].ContentUID == uid {
			return &obj.Spec.Snapshots[i]
		}
	}
	return nil
}

// Policy and display name changes do not change the requested copy.
func sameSelection(a, b *snapshotv1alpha1.NodeCacheSnapshot) bool {
	return a.ContentUID == b.ContentUID && a.ContentName == b.ContentName && a.ArtifactUID == b.ArtifactUID
}

func cacheRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	for i := range obj.Status.Snapshots {
		if obj.Status.Snapshots[i].ContentUID == uid {
			return &obj.Status.Snapshots[i]
		}
	}
	return nil
}

func setRow(obj *snapshotv1alpha1.SnapshotNodeCache, row snapshotv1alpha1.NodeCacheSnapshotStatus) {
	if existing := cacheRow(obj, row.ContentUID); existing != nil {
		*existing = row
		return
	}
	obj.Status.Snapshots = append(obj.Status.Snapshots, row)
}

func dropRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	obj.Status.Snapshots = slices.DeleteFunc(obj.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
		return row.ContentUID == uid
	})
}

// Only a check before the first attempt records a directory on a Pending row.
func checkedPending(row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && row.Attempts == 0 && row.ArtifactUID != ""
}

// cachePending returns a Pending row that keeps the retry history of previous.
func cachePending(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := &snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: s.ContentUID, Namespace: s.Namespace, Name: s.Name, State: snapshotv1alpha1.NodeCacheCopyPending}
	if previous != nil {
		row.Attempts = previous.Attempts
		row.LastFailureTime = previous.LastFailureTime.DeepCopy()
		row.Message = previous.Message
	}
	return row
}

func readyRow(previous snapshotv1alpha1.NodeCacheSnapshotStatus, artifactUID string, size uint64) snapshotv1alpha1.NodeCacheSnapshotStatus {
	return snapshotv1alpha1.NodeCacheSnapshotStatus{
		ContentUID: previous.ContentUID, Namespace: previous.Namespace, Name: previous.Name,
		State: snapshotv1alpha1.NodeCacheCopyReady, ArtifactUID: artifactUID,
		Size: resource.NewQuantity(int64(size), resource.BinarySI),
	}
}

// cacheRowHoldsDirectory reports the rows that keep the UID of their directory.
func cacheRowHoldsDirectory(row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	return row.State == snapshotv1alpha1.NodeCacheCopyReady ||
		row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
		row.State == snapshotv1alpha1.NodeCacheCopyRemoving ||
		row.Reason == snapshotv1alpha1.NodeCacheCopyMissing
}

// cacheRowArtifactUID names the directory of a row. A copy of content that
// was not imported is in the directory of its content UID.
func cacheRowArtifactUID(row *snapshotv1alpha1.NodeCacheSnapshotStatus) string {
	if row.ArtifactUID != "" {
		return row.ArtifactUID
	}
	return row.ContentUID
}

// cacheUsed adds the sizes of the copies that occupy the disk.
func cacheUsed(obj *snapshotv1alpha1.SnapshotNodeCache) (resource.Quantity, error) {
	used := resource.MustParse("0")
	for _, row := range obj.Status.Snapshots {
		if row.State != snapshotv1alpha1.NodeCacheCopyReady && row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			continue
		}
		if row.Size == nil {
			return used, errCacheAccounting
		}
		if _, err := cacheWholeBytes(*row.Size); err != nil {
			return used, err
		}
		used.Add(*row.Size)
	}
	return used, nil
}

func cacheWholeBytes(q resource.Quantity) (uint64, error) {
	value, err := types.WholeBytes(q)
	if err != nil {
		return 0, errCacheAccounting
	}
	return value, nil
}

func (c *Controller) normalize(before, next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) error {
	if _, err := cacheWholeBytes(c.maxSize); err != nil {
		return err
	}
	used, err := cacheUsed(next)
	if err != nil {
		return err
	}
	stamp := metav1.NewTime(now).Rfc3339Copy()
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		if old := cacheRow(before, row.ContentUID); old != nil && old.State == row.State {
			row.LastTransitionTime = old.LastTransitionTime.DeepCopy()
		} else {
			row.LastTransitionTime = &stamp
		}
		if row.State != snapshotv1alpha1.NodeCacheCopyFailed {
			row.Reason = ""
		}
		// Pending can name the directory checked before the first attempt.
		if cacheRowHoldsDirectory(row) {
			row.ArtifactUID = cacheRowArtifactUID(row)
		} else if !checkedPending(row) {
			row.ArtifactUID = ""
		}
		if selected := cacheSelection(next, row.ContentUID); selected != nil {
			row.Namespace, row.Name = selected.Namespace, selected.Name
		}
	}
	sort.Slice(next.Status.Snapshots, func(i, j int) bool {
		return next.Status.Snapshots[i].ContentUID < next.Status.Snapshots[j].ContentUID
	})
	maxSize := c.maxSize.DeepCopy()
	next.Status.Used, next.Status.MaxSize = &used, &maxSize
	return nil
}

// Patch only a changed status. The response replaces next.
func (c *Controller) write(ctx context.Context, obj, next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) (bool, error) {
	if err := c.normalize(obj, next, now); err != nil {
		return false, err
	}
	changed := !apiequality.Semantic.DeepEqual(obj.Status, next.Status)
	if len(obj.Spec.Snapshots) == 0 && len(next.Status.Snapshots) == 0 && obj.Status.UpdatedAt == nil {
		// An object that lists nothing needs no status.
		changed = false
	}
	if !changed {
		return false, nil
	}
	stamp := metav1.NewTime(now)
	next.Status.UpdatedAt = &stamp
	writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	patch := client.MergeFromWithOptions(obj, client.MergeFromWithOptimisticLock{})
	return true, c.client.Status().Patch(writeCtx, next, patch)
}
