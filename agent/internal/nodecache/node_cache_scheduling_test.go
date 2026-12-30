// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeCacheMixedSelectionOnlyInspectsNewCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		added := obj.Spec.Snapshots[0]
		obj.Spec.Snapshots = nil
		// Start with a full table. Deselection must make room for the new copy.
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots {
			uid := fmt.Sprintf("old-%03d", i)
			entry := added
			entry.ContentUID, entry.ArtifactUID, entry.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, entry)
			row := *cachePending(entry, nil)
			if i == 0 {
				row = readyRow(row, uid, 10)
			}
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Empty(t, h.broker.inspected())

		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{live.Spec.Snapshots[0], added}
		})
		live := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
		require.Len(t, live.Status.Snapshots, 2)
		kept := cacheRow(live, "old-000")
		require.NotNil(t, kept)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, kept.State)
		h.controller.wakeController()
		synctest.Wait()
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheRechecksCopyAfterFailedDeselectionPatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		old := obj.Spec.Snapshots[0]
		old.ContentUID, old.ContentName, old.ArtifactUID = "old", "old", "old"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, old)
		obj.Status.Snapshots = append(obj.Status.Snapshots, *cachePending(old, nil))
		var rejected atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				next := result.(*snapshotv1alpha1.SnapshotNodeCache)
				if cacheRow(next, "old") == nil && cacheHasState(snapshotv1alpha1.NodeCacheCopyPending)(next) && !rejected.Swap(true) {
					return errors.New("status conflict")
				}
				return cl.SubResource(sub).Patch(ctx, result, p, opts...)
			},
		})
		h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
			if len(h.broker.inspected()) == 1 {
				// The inspection result wakes the controller with both changes.
				next := obj.DeepCopy()
				next.Spec.Snapshots = next.Spec.Snapshots[:1]
				if err := h.client.Patch(ctx, next, client.MergeFrom(obj)); err != nil {
					return CopyStatus{}, err
				}
			}
			return h.broker.fixture(uid)
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		require.True(t, rejected.Load())

		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.tick(time.Second)
		synctest.Wait()
		live := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Nil(t, cacheRow(live, "old"))
		require.Equal(t, []string{"content-uid", "content-uid"}, h.broker.inspected())
	})
}

func TestNodeCacheStatusPassUsesAcceptedRead(t *testing.T) {
	for _, failure := range []string{"none", "conflict", "lost reply"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				var h *cacheHarness
				var gets, patches atomic.Int64
				var extraRead atomic.Bool
				h = newCacheHarness(t, obj, content, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
						if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
							gets.Add(1)
						}
						return cl.Get(ctx, key, result, opts...)
					},
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
						n := patches.Add(1)
						// The accounting patch is the first operation after the initial owner GET.
						if n != gets.Load() {
							extraRead.Store(true)
						}
						if n == 1 && failure == "conflict" {
							return errors.New("conflict")
						}
						err := cl.SubResource(sub).Patch(ctx, result, p, opts...)
						if n == 1 && failure == "lost reply" {
							return errors.New("response lost")
						}
						return err
					},
				})
				// Keep startup from producing an independent worker-result read.
				release := make(chan struct{})
				h.broker.clean = func(context.Context) error { <-release; return nil }
				defer close(release)
				h.start()
				select {
				case <-h.patches:
				case <-time.After(10 * time.Second):
					t.Fatal("initial patch missing")
				}
				synctest.Wait()
				require.EqualValues(t, 1, gets.Load())
				require.EqualValues(t, 1, patches.Load())
				if failure != "none" {
					require.Empty(t, cacheOperations(h.broker), "cleanup must wait for a confirmed status write")
				}
				h.clock.Step(time.Second)
				synctest.Wait()
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				require.False(t, extraRead.Load(), "one fresh GET authorizes one status patch")
				if failure == "conflict" {
					require.EqualValues(t, 2, patches.Load())
				} else {
					require.EqualValues(t, 1, patches.Load())
				}
			})
		})
	}
}

func TestNodeCacheFullRowTableDoesNotReadForACopyItCannotInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots - 1 {
			obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				ContentUID: fmt.Sprintf("old-%03d", i), State: snapshotv1alpha1.NodeCacheCopyReady,
				Size: resource.NewQuantity(1, resource.BinarySI),
			})
		}
		var reads, inspections, stopAt atomic.Int64
		var h *cacheHarness
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if _, ok := o.(*snapshotv1alpha1.PodSnapshotContent); ok {
				inspections.Add(1)
				return apierrors.NewServiceUnavailable("content read unavailable")
			}
			if _, ok := o.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				// Stop a read loop so that the assertion below reports it.
				if n := reads.Add(1); n == stopAt.Load() {
					h.cancel()
				}
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Positive(t, inspections.Load(), "the selected copy has an inconclusive inspection")

		setRows := func(edit func(*snapshotv1alpha1.SnapshotNodeCache)) {
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
			edit(live)
			require.NoError(t, h.client.Status().Update(h.queryContext, live))
			h.controller.wakeController()
			synctest.Wait()
		}
		setRows(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Status.Snapshots = append(live.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				ContentUID: "old-499", State: snapshotv1alpha1.NodeCacheCopyReady,
				Size: resource.NewQuantity(1, resource.BinarySI),
			})
		})

		readsBefore, inspectionsBefore := reads.Load(), inspections.Load()
		stopAt.Store(readsBefore + 8)
		for range 12 {
			h.clock.Step(time.Minute)
			synctest.Wait()
		}
		t.Logf("full table: %d cache reads, %d content reads", reads.Load()-readsBefore, inspections.Load()-inspectionsBefore)
		require.Equal(t, readsBefore, reads.Load(), "a full row table must not cause API reads")
		require.Equal(t, inspectionsBefore, inspections.Load())

		setRows(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Status.Snapshots = live.Status.Snapshots[:len(live.Status.Snapshots)-1]
		})
		t.Logf("after freeing a row: %d content reads", inspections.Load()-inspectionsBefore)
		require.Equal(t, inspectionsBefore+1, inspections.Load(), "the inspection retries when a row is free")
	})
}

func TestCacheLastStatusEntryGoesToExistingCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		absent := obj.Spec.Snapshots[0]
		absent.ContentUID, absent.ArtifactUID, absent.ContentName = "absent", "absent", "absent"
		obj.Spec.Snapshots = append([]snapshotv1alpha1.NodeCacheSnapshot{absent}, obj.Spec.Snapshots...)
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots - 2 {
			uid := fmt.Sprintf("old-%03d", i)
			entry := obj.Spec.Snapshots[0]
			entry.ContentUID, entry.ArtifactUID, entry.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, entry)
			obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(entry, nil), uid, 1))
		}
		obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
			ContentUID: "removing", State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(1, resource.BinarySI),
		})
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, []string{"absent", "content-uid"}, h.broker.inspected())
		for len(h.patches) > 0 {
			patch := <-h.patches
			if len(patch.Status.Snapshots) == snapshotv1alpha1.NodeCacheMaxSnapshots {
				require.Nil(t, cacheRow(patch, "absent"))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(patch))
				require.Greater(t, patch.Status.Used.Value(), int64(snapshotv1alpha1.NodeCacheMaxSnapshots-1))
				return
			}
		}
		t.Fatal("no status update used the last entry")
	})
}

func TestCacheDiscoveryWaitsForCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		old := obj.Spec.Snapshots[0]
		old.ContentUID, old.ArtifactUID, old.ContentName = "old", "old", "old"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, old)
		obj.Status.Snapshots = append(obj.Status.Snapshots, *cachePending(old, nil))
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		h.broker.clean = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}
		h.start()
		h.call("clean")
		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Spec.Snapshots = live.Spec.Snapshots[:1]
		})
		synctest.Wait()
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		err := h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current)
		before := h.broker.inspected()
		calls := cacheOperations(h.broker)
		close(release)
		synctest.Wait()
		require.NoError(t, err)
		require.Empty(t, current.Status.Snapshots, "deselection still applies during cleanup")
		require.Empty(t, before)
		require.Equal(t, []string{"clean"}, calls)
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	})
}

func TestCacheInspectionTimeoutKeepsCompletedResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for _, uid := range []string{"absent", "timeout", "last"} {
			s := obj.Spec.Snapshots[0]
			s.ContentUID, s.ArtifactUID, s.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			switch uid {
			case "content-uid":
				return CopyStatus{State: CopyPresent, Size: 71}, nil
			case "timeout":
				return CopyStatus{}, context.DeadlineExceeded
			default:
				return CopyStatus{State: CopyAbsent}, nil
			}
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(current))
		ready := cacheRow(current, "content-uid")
		require.NotNil(t, ready.Size)
		require.EqualValues(t, 71, ready.Size.Value())
		for _, uid := range []string{"absent", "last"} {
			row := cacheRow(current, uid)
			require.NotNil(t, row)
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		}
		require.Nil(t, cacheRow(current, "timeout"))
		require.Equal(t, []string{"content-uid", "absent", "timeout", "last"}, h.broker.inspected())
		h.tick(time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"content-uid", "absent", "timeout", "last", "timeout"}, h.broker.inspected())
	})
}

func TestCacheSlowCopiesDoNotKeepALaterCopyFromItsCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		healthy := obj.Spec.Snapshots[0]
		obj.Spec.Snapshots = nil
		for _, uid := range []string{"first", "second"} {
			s := healthy
			s.ContentUID, s.ArtifactUID, s.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		}
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, healthy)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if uid == healthy.ContentUID {
				return CopyStatus{State: CopyPresent, Size: 71}, nil
			}
			// The first check becomes due again before the last copy is reached.
			if len(h.broker.inspected()) == 2 {
				h.clock.Step(time.Minute)
			}
			return CopyStatus{}, context.DeadlineExceeded
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(current))
		require.Len(t, current.Status.Snapshots, 1)
		require.GreaterOrEqual(t, len(h.broker.inspected()), 3)
		require.Equal(t, []string{"first", "second", healthy.ContentUID}, h.broker.inspected()[:3])
	})
}

func TestCacheSlowContentReadEndsTheInspectionBatch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		endsBatch bool
	}{
		{"deadline", context.DeadlineExceeded, true},
		{"read error", errors.New("transient read failure"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				for _, uid := range []string{"slow", "last"} {
					s := obj.Spec.Snapshots[0]
					s.ContentUID, s.ArtifactUID, s.ContentName = uid, uid, uid
					obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
						if key.Name == "slow" {
							return tc.err
						}
						return cl.Get(ctx, key, dst, opts...)
					},
				})
				release := make(chan struct{})
				h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
					if uid == "last" {
						select {
						case <-release:
						case <-ctx.Done():
							return CopyStatus{}, ctx.Err()
						}
						return CopyStatus{State: CopyAbsent}, nil
					}
					return CopyStatus{State: CopyPresent, Size: 71}, nil
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				// A new batch can start immediately. Observe the previous write while the last check waits.
				current := &snapshotv1alpha1.SnapshotNodeCache{}
				err := h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current)
				calls := h.broker.inspected()
				close(release)
				require.NoError(t, err)
				require.Equal(t, []string{"content-uid", "slow", "last"}, calls)
				require.Equal(t, tc.endsBatch, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(current))
				require.Nil(t, cacheRow(current, "slow"))
				synctest.Wait()
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
				require.NotNil(t, cacheRow(current, "last"))
				require.Equal(t, calls, h.broker.inspected())
				h.tick(time.Minute)
				synctest.Wait()
				require.Equal(t, append(calls, "slow"), h.broker.inspected())
			})
		})
	}
}

func TestCacheReplacementCancelsObsoleteInspection(t *testing.T) {
	for _, recreate := range []bool{false, true} {
		t.Run(fmt.Sprintf("recreate=%t", recreate), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, _ := cacheFixture(false)
				first := obj.Spec.Snapshots[0]
				first.ContentUID, first.ArtifactUID, first.ContentName = "first", "first", "first"
				obsolete := first
				obsolete.ContentUID, obsolete.ArtifactUID = "obsolete", "obsolete"
				obj.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{first, obsolete}
				h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
				release := make(chan struct{})
				defer close(release)
				cancelled := make(chan error, 1)
				h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
					if uid == "first" {
						select {
						case <-release:
						case <-ctx.Done():
							cancelled <- context.Cause(ctx)
						}
					}
					// The old call can still report a definitive result after cancellation.
					return CopyStatus{State: CopyAbsent}, nil
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				require.Equal(t, []string{"first"}, h.broker.inspected())
				require.NoError(t, h.client.Delete(h.queryContext, obj))
				if recreate {
					replacement := obj.DeepCopy()
					replacement.UID, replacement.ResourceVersion = "replacement", ""
					replacement.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
					next := first
					next.ContentUID, next.ArtifactUID = "new", "new"
					replacement.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{next}
					require.NoError(t, h.client.Create(h.queryContext, replacement))
				}
				h.controller.wakeController()
				synctest.Wait()
				select {
				case err := <-cancelled:
					require.ErrorIs(t, err, errCacheReplaced)
				default:
					t.Fatal("obsolete inspection was not cancelled")
				}
				if recreate {
					require.Equal(t, []string{"first", "new"}, h.broker.inspected())
					live := h.status(func(live *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(live, "new") != nil })
					require.Len(t, live.Status.Snapshots, 1)
				} else {
					require.Equal(t, []string{"first"}, h.broker.inspected())
				}
			})
		})
	}
}

func TestCacheReplacementKeepsNodeCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		defer close(release)
		finished := make(chan error, 1)
		h.broker.clean = func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				finished <- ctx.Err()
				return ctx.Err()
			case <-release:
				finished <- nil
				return nil
			}
		}
		h.start()
		h.call("clean")
		require.NoError(t, h.client.Delete(h.queryContext, obj))
		replacement := obj.DeepCopy()
		replacement.UID, replacement.ResourceVersion = "replacement", ""
		require.NoError(t, h.client.Create(h.queryContext, replacement))
		h.controller.wakeController()
		synctest.Wait()
		require.Empty(t, finished)
		require.Empty(t, h.broker.inspected())
		release <- struct{}{}
		h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
		require.NoError(t, <-finished)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}
