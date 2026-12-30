// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestNodeCacheCleanupRetriesEachMinuteWithoutHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		var cleans atomic.Int64
		h.broker.clean = func(context.Context) error { cleans.Add(1); return errors.New("cleanup unavailable") }
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		for i := range 2 {
			attempt := int64(i + 1)
			require.Equal(t, attempt, cleans.Load())
			for len(h.progress) > 0 {
				<-h.progress
			}
			h.clock.Step(time.Minute - time.Second)
			synctest.Wait()
			require.Equal(t, attempt, cleans.Load(), "cleanup retried before one minute")
			require.Empty(t, h.progress, "store polling must respect cleanup backoff")
			require.Empty(t, h.patches)
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		require.Equal(t, int64(3), cleans.Load())
		require.NotContains(t, cacheOperations(h.broker), "stage")
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Empty(t, live.Status.Snapshots)
	})
}

func TestNodeCacheLocalRetryContinuesWithoutWaitingHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ArtifactUID, other.ContentName = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.Attempts = 1
		obj.Status.Snapshots = append(obj.Status.Snapshots, *row)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var checks int
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if uid == "other" {
				checks++
				return CopyStatus{}, errCacheUnavailable
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
			h.clock.Step(20 * time.Second)
			return 0, errCacheDiskFull
		}
		h.start()
		h.call("abort")
		synctest.Wait()
		failed := readNodeCache(t, h)
		require.EqualValues(t, 2, cacheRow(failed, "content-uid").Attempts)
		require.Equal(t, 1, checks)

		// Retry discovery at 60s. The completed fill needs no heartbeat.
		h.clock.Step(40 * time.Second)
		synctest.Wait()
		require.Equal(t, 2, checks)
		require.Equal(t, failed.Status.UpdatedAt, readNodeCache(t, h).Status.UpdatedAt)
		h.clock.Step(20 * time.Second)
		synctest.Wait()
		live := readNodeCache(t, h)
		require.Equal(t, failed.Status.UpdatedAt, live.Status.UpdatedAt)
		require.Equal(t, 2, checks)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheUnsyncedGrantWithdrawalBeforeReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		for range 15 {
			h.clock.Step(5 * time.Second)
			synctest.Wait()
		}
		require.Empty(t, h.patches)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		h.broker.storeUnavailable = false
		h.clock.Step(2 * time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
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

func TestNodeCacheAttemptProbeRejectsWithdrawalAndReplacement(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace-%t", replace), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				var first atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && !first.Swap(true) {
						close(entered)
						<-release
					}
					return cl.Get(ctx, key, result, opts...)
				}})
				h.start()
				h.call("clean")
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("attempt probe did not start")
				}
				if replace {
					require.NoError(t, h.client.Delete(h.queryContext, obj))
					replacement := obj.DeepCopy()
					replacement.UID = "new-cache"
					replacement.ResourceVersion = ""
					replacement.Spec.Snapshots = nil
					replacement.Spec.Source = nil
					require.NoError(t, h.client.Create(h.queryContext, replacement))
					h.controller.wakeController()
				} else {
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil; o.Spec.Source = nil })
				}
				synctest.Wait()
				once.Do(func() { close(release) })
				synctest.Wait()
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.Empty(t, live.Status.Snapshots)
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestNodeCacheTerminalPermissionFailureBecomesIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.Attempts = 2
		stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
		row.LastFailureTime = &stamp
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
		var h *cacheHarness
		var gets atomic.Int64
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				gets.Add(1)
			}
			return cl.Get(ctx, key, result, opts...)
		}})
		denyCacheInspection(t, h, "manifest")
		h.start()
		h.call("clean")
		failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
		require.EqualValues(t, 3, cacheRow(failed, "content-uid").Attempts)
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		before := gets.Load()
		for range 10 {
			h.clock.Step(time.Minute)
			synctest.Wait()
		}
		require.Equal(t, before, gets.Load())
		require.Empty(t, h.patches)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheFullRowTableDoesNotReadForACopyItCannotInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots - 1 {
			uid := fmt.Sprintf("old-%03d", i)
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{
				Namespace: "work", Name: uid, ContentUID: uid, ArtifactUID: uid, ContentName: uid, Policies: []string{"policy"},
			})
			obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				Namespace: "work", Name: uid, ContentUID: uid, ArtifactUID: uid,
				State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI),
			})
		}
		var reads, inspections, stopAt, deletes atomic.Int64
		var allowContent atomic.Bool
		release := make(chan struct{}, 1)
		defer close(release)
		var h *cacheHarness
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if _, ok := o.(*snapshotv1alpha1.PodSnapshotContent); ok {
				inspections.Add(1)
				if !allowContent.Load() {
					return apierrors.NewServiceUnavailable("content read unavailable")
				}
			}
			if _, ok := o.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				// Stop a read loop so that the assertion below reports it.
				if n := reads.Add(1); n == stopAt.Load() {
					h.cancel()
				}
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		h.broker.delete = func(ctx context.Context, _ string) error {
			deletes.Add(1)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}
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
		allowContent.Store(true)
		setRows(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Status.Snapshots = append(live.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				ContentUID: "old-499", Name: "old-499", Namespace: "work", ArtifactUID: "old-499",
				State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(1, resource.BinarySI),
			})
		})
		require.EqualValues(t, 1, deletes.Load())
		readsBefore, inspectionsBefore := reads.Load(), inspections.Load()
		stopAt.Store(readsBefore + 8)
		for range 12 {
			h.clock.Step(time.Minute)
			synctest.Wait()
		}
		t.Logf("full table: %d cache reads, %d content reads", reads.Load()-readsBefore, inspections.Load()-inspectionsBefore)
		require.Equal(t, readsBefore, reads.Load(), "a full row table must not cause API reads")
		require.Equal(t, inspectionsBefore, inspections.Load())

		release <- struct{}{}
		synctest.Wait()
		h.clock.Step(time.Minute)
		synctest.Wait()
		t.Logf("after freeing a row: %d content reads", inspections.Load()-inspectionsBefore)
		require.Equal(t, inspectionsBefore+1, inspections.Load(), "retry once when a row is free")
	})
}

func TestNodeCacheInspectionTimeoutDoesNotBlockOtherTargets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for i := 1; i < snapshotv1alpha1.NodeCacheMaxSnapshots; i++ {
			s := *obj.Spec.Snapshots[0].DeepCopy()
			s.ContentUID = fmt.Sprintf("other-%d", i)
			s.ArtifactUID = s.ContentUID
			s.ContentName = s.ContentUID
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var attempts, others atomic.Int32
		h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
			if uid != "content-uid" {
				others.Add(1)
				return CopyStatus{State: CopyAbsent}, nil
			}
			switch attempts.Add(1) {
			case 1:
				return CopyStatus{}, context.DeadlineExceeded
			case 2:
				return CopyStatus{}, errCacheUnavailable
			default:
				return CopyStatus{State: CopyAbsent}, nil
			}
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, int32(1), attempts.Load())
		require.Equal(t, int32(snapshotv1alpha1.NodeCacheMaxSnapshots-1), others.Load())
		h.tick(time.Minute)
		synctest.Wait()
		require.Equal(t, int32(2), attempts.Load())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		require.Equal(t, int32(2), attempts.Load())
		h.tick(time.Minute)
		h.call("stage")
		h.call("commit")
		r := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Zero(t, cacheRow(r, "content-uid").Attempts)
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
			ContentUID: "removing", ArtifactUID: "removing", State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(1, resource.BinarySI),
		})
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.delete = func(context.Context, string) error { return errCacheCopyInUse }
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
		require.NotNil(t, cacheRow(current, "old"), "deselection must wait for cleanup")
		require.Empty(t, before)
		require.Equal(t, []string{"clean"}, calls)
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		live := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
		require.Nil(t, cacheRow(live, "old"))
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

func TestCacheRemovalUsesConfirmedRow(t *testing.T) {
	for _, reply := range []string{"confirmed", "gone"} {
		t.Run(reply, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				old := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "old"}
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{readyRow(old, "old", 10)}
				var proposed atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						next := o.(*snapshotv1alpha1.SnapshotNodeCache)
						row := cacheRow(next, "old")
						if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving {
							proposed.Store(true)
							// Model the accepted row changing between planning and launch.
							if reply == "gone" {
								dropRow(next, "old")
							} else {
								stamp := metav1.NewTime(time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC))
								row.LastTransitionTime = &stamp
							}
						}
						return cl.SubResource(sub).Patch(ctx, o, patch, opts...)
					},
				})
				release := make(chan struct{})
				h.broker.clean = func(ctx context.Context) error {
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				h.broker.delete = func(context.Context, string) error { return nil }
				h.start()
				h.call("clean")
				synctest.Wait()
				before := readNodeCache(t, h)
				close(release)
				synctest.Wait()
				require.NotNil(t, cacheRow(before, "old"))
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(before, "old").State)
				require.True(t, proposed.Load())
				final := readNodeCache(t, h)
				require.Nil(t, cacheRow(final, "old"))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(final))
				want := []string{"clean", "stage", "commit"}
				if reply == "confirmed" {
					want = append(want, "delete")
				}
				require.ElementsMatch(t, want, cacheOperations(h.broker))
			})
		})
	}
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

func holdCacheDelete(h *cacheHarness) chan struct{} {
	release := make(chan struct{})
	h.broker.delete = func(ctx context.Context, _ string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return release
}

func TestCacheFillOverlapsUnrelatedRemoval(t *testing.T) {
	for _, tc := range []struct {
		name         string
		grantAtStart bool
	}{
		{"planned removal", true},
		{"running removal", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(tc.grantAtStart)
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
					ContentUID: "old", ArtifactUID: "other",
					State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(10, resource.BinarySI),
				}}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				release := holdCacheDelete(h)
				h.start()
				h.call("clean")
				synctest.Wait()
				before := cacheOperations(h.broker)
				if !tc.grantAtStart {
					h.edit(func(cache *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(cache, 0) })
					synctest.Wait()
				}
				during := cacheOperations(h.broker)
				close(release)
				synctest.Wait()
				if !tc.grantAtStart {
					require.Equal(t, []string{"clean", "delete"}, before)
				}
				require.ElementsMatch(t, []string{"clean", "delete", "stage", "commit"}, during)
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(readNodeCache(t, h)))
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
