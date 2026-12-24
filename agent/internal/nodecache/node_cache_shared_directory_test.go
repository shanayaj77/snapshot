// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheUncertainDeleteBeforeRenameAllowsReplacementAdoption(t *testing.T) {
	obj, content := cacheReadyFixture()
	selected := obj.Spec.Snapshots[0]
	obj.Spec.Snapshots = nil
	witnesses := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
			witnesses <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	var deletes atomic.Int32
	h.broker.delete = func(context.Context, string, string) error {
		if deletes.Add(1) == 1 {
			return errors.New("delete outcome unknown")
		}
		return errCacheCopyInUse
	}
	h.start()
	h.call("delete")
	addNamedInspectionWitness(t, h, "barrier-unknown-result")
	waitMissingCheckBarrier(t, witnesses, "barrier-unknown-result")
	h.retryCall("delete")
	addNamedInspectionWitness(t, h, "barrier-busy-result")
	waitMissingCheckBarrier(t, witnesses, "barrier-busy-result")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
	require.NoError(t, h.client.Delete(context.Background(), current))
	current.ResourceVersion = ""
	current.UID = "replacement"
	current.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
	current.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
	require.NoError(t, h.client.Create(context.Background(), current))
	h.controller.wakeController()
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "replacement" })
	addNamedInspectionWitness(t, h, "barrier-sticky")
	waitMissingCheckBarrier(t, witnesses, "barrier-sticky")
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(o, "content-uid")
		return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady
	})
	copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	assert.NotNil(t, copy)
	assert.Empty(t, miss)

	h.stop()
	// retryCall advances the fake clock while waiting for delivery. Another
	// authorized busy retry can be due before it observes the second call.
	operations := cacheOperations(h.broker)
	require.GreaterOrEqual(t, len(operations), 3)
	assert.Equal(t, "clean", operations[0])
	for _, operation := range operations[1:] {
		assert.Equal(t, "delete", operation)
	}
}

func TestCacheRemovalKeepsASelectedSharedDirectory(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprint(restart), func(t *testing.T) {
			obj, _ := cacheReadyFixture()
			obj.Status.Snapshots[0].ArtifactUID = "directory-uid"
			other := snapshotv1alpha1.NodeCacheSnapshot{ContentUID: "other-uid", ArtifactUID: "directory-uid", ContentName: "other", Namespace: "work", Name: "other", Policies: []string{"policy"}}
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
			obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: other.ContentUID, ArtifactUID: "directory-uid", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(10, resource.BinarySI)})
			if restart {
				first := newCacheHarness(t, obj, nil, interceptor.Funcs{})
				first.start()
				obj = first.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
					return o.Status.Used != nil && o.Status.Used.Value() == 20
				})
				first.stop()
			}
			obj.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
			h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
			h.start()
			live := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			assert.Equal(t, int64(10), live.Status.Used.Value())
			row := cacheRow(live, other.ContentUID)
			require.NotNil(t, row)
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
			assert.Equal(t, "directory-uid", row.ArtifactUID)
			h.event(eventCopyRemoved)
			h.stop()
			for _, call := range h.broker.recorded() {
				assert.NotEqual(t, "delete", call.operation)
			}
			decision := h.controller.RestoreAccess().Lookup(other.ContentUID)
			assert.False(t, decision.Removing)
			assert.True(t, decision.Ready)
		})
	}
}

func TestCacheRemovalChecksSelectedDirectoryWithoutReadyRow(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, missingRow := range []bool{false, true} {
			for _, shared := range []bool{false, true} {
				t.Run(fmt.Sprintf("restart=%t/missing-row=%t/shared=%t", restart, missingRow, shared), func(t *testing.T) {
					obj, otherContent := cacheReadyFixture()
					otherContent.Name = "other"
					otherContent.UID = "other-uid"
					other := snapshotv1alpha1.NodeCacheSnapshot{ContentUID: "other-uid", ArtifactUID: "other-uid", ContentName: "other", Namespace: "work", Name: "other", Policies: []string{"policy"}}
					obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
					directoryUID := "directory-uid"
					if shared {
						directoryUID = other.ContentUID
					}
					obj.Status.Snapshots[0].ArtifactUID = directoryUID
					if !missingRow {
						obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: other.ContentUID, State: snapshotv1alpha1.NodeCacheCopyPending})
					}
					if restart {
						first := newCacheHarness(t, obj, otherContent, interceptor.Funcs{})
						first.start()
						obj = first.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
						first.stop()
					}
					obj.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
					h := newCacheHarness(t, obj, otherContent, interceptor.Funcs{})
					h.broker.delete = func(context.Context, string, string) error { return nil }
					h.start()
					if !shared {
						assert.Equal(t, directoryUID, h.call("delete").uid)
					}
					h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
					h.event(eventCopyRemoved)
					h.stop()
					if shared {
						for _, call := range h.broker.recorded() {
							assert.NotEqual(t, "delete", call.operation)
						}
					}
				})
			}
		}
	}
}

func TestCacheRemovalRetryKeepsNewSharedOwner(t *testing.T) {
	for _, failure := range []error{errCacheCopyInUse, errors.New("transport failed before rename")} {
		t.Run(failure.Error(), func(t *testing.T) {
			obj, _ := cacheReadyFixture()
			obj.Spec.Snapshots = nil
			obj.Status.Snapshots[0].ArtifactUID = "directory-uid"
			h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
			writeManagedCopy(t, h.broker.basePath, "directory-uid", "directory-uid", "main")
			h.broker.delete = func(context.Context, string, string) error { return failure }
			h.start()
			h.call("delete")
			other := snapshotv1alpha1.NodeCacheSnapshot{ContentUID: "other-uid", ArtifactUID: "directory-uid", ContentName: "other", Namespace: "work", Name: "other", Policies: []string{"policy"}}
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
			})
			require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				if err := h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, live); err != nil {
					return err
				}
				live.Status.Snapshots = append(live.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: other.ContentUID, ArtifactUID: "directory-uid", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(10, resource.BinarySI)})
				return h.client.Status().Update(context.Background(), live)
			}))
			live := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				if cacheRow(o, "content-uid") == nil {
					return true
				}
				h.tick(time.Second)
				return false
			})
			assert.Equal(t, int64(10), live.Status.Used.Value())
			h.stop()
			deletes := 0
			for _, call := range h.broker.recorded() {
				if call.operation == "delete" {
					deletes++
				}
			}
			assert.Equal(t, 1, deletes)
			_, err := localcopy.Read(h.broker.basePath, "directory-uid", "main")
			require.NoError(t, err)
		})
	}
}

func TestCacheRemovalSharedRetryWaitsForDetachedCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, _ := cacheReadyFixture()
		obj.Spec.Snapshots = nil
		obj.Status.Snapshots[0].ArtifactUID = "directory-uid"
		h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "directory-uid", "directory-uid", "main")
		detached := filepath.Join(h.broker.basePath, ".delete", "directory-uid")
		created := make(chan struct{})
		var once sync.Once
		h.broker.delete = func(context.Context, string, string) error {
			if err := os.MkdirAll(detached, 0o700); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(detached, "remaining"), []byte("bytes"), 0o600); err != nil {
				return err
			}
			once.Do(func() { close(created) })
			return errors.New("cleanup reply lost")
		}
		h.start()
		h.call("delete")
		select {
		case <-created:
		case <-time.After(10 * time.Second):
			t.Fatal("detached tree was not created")
		}
		other := snapshotv1alpha1.NodeCacheSnapshot{ContentUID: "other-uid", ArtifactUID: "directory-uid", ContentName: "other", Namespace: "work", Name: "other", Policies: []string{"policy"}}
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
		})
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			if err := h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, live); err != nil {
				return err
			}
			live.Status.Snapshots = append(live.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: other.ContentUID, ArtifactUID: "directory-uid", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(10, resource.BinarySI)})
			return h.client.Status().Update(context.Background(), live)
		}))
		synctest.Wait()
		h.clock.Step(cacheHeartbeat)
		synctest.Wait()
		charged := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, charged))
		require.NotNil(t, charged.Status.Used)
		require.EqualValues(t, 20, charged.Status.Used.Value())
		require.NotNil(t, cacheRow(charged, "content-uid"))
		// Only managed recovery removes the already detached tree. A retry must not
		// authorize another Delete against the still-shared published directory.
		require.NoError(t, os.RemoveAll(detached))
		h.clock.Step(cacheHeartbeat)
		synctest.Wait()
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, live))
		require.Nil(t, cacheRow(live, "content-uid"))
		assert.Equal(t, int64(10), live.Status.Used.Value())
		h.stop()
		deletes := 0
		for _, call := range h.broker.recorded() {
			if call.operation == "delete" {
				deletes++
			}
		}
		assert.Equal(t, 1, deletes)
		_, err := localcopy.Read(h.broker.basePath, "directory-uid", "main")
		require.NoError(t, err)
	})
}

func TestCacheSharedTransferDoesNotReleaseSpaceBeforeVerification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Status.Snapshots[0].ContentUID = "old"
		obj.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var available atomic.Bool
		h.broker.probe = func(context.Context, string, string) (CopyState, error) { return CopyPresent, nil }
		h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
			if !available.Load() {
				return CopyStatus{}, errCacheUnavailable
			}
			return CopyStatus{State: CopyPresent, Size: 10, Containers: []string{"main"}}, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		during := readNodeCache(t, h)
		other := content.DeepCopy()
		other.Name, other.UID, other.ResourceVersion = "other", "other", ""
		require.NoError(t, h.client.Create(h.queryContext, other))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			s := o.Spec.Snapshots[0]
			s.ContentUID, s.ArtifactUID, s.ContentName = "other", "other", "other"
			o.Spec.Snapshots = append(o.Spec.Snapshots, s)
			grantCacheCopy(o, 1)
		})
		synctest.Wait()
		stage := h.call("stage")
		require.EqualValues(t, (1<<20)-10, stage.request.FreeBytes)
		require.EqualValues(t, 10, during.Status.Used.Value())
		available.Store(true)
		h.tick(cacheProbeRetryInterval)
		synctest.Wait()
		after := readNodeCache(t, h)
		require.Nil(t, cacheRow(after, "old"))
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(after))
		require.EqualValues(t, 20, after.Status.Used.Value())
		require.NotContains(t, cacheOperations(h.broker), "delete")
	})
}

func TestCacheSharedTransferReplacesRemovingRowInOneWrite(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(fmt.Sprintf("full=%t", full), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				obj.Status.Snapshots[0].ContentUID = "old"
				obj.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
				if full {
					for i := 1; i < snapshotv1alpha1.NodeCacheMaxSnapshots; i++ {
						s := obj.Spec.Snapshots[0]
						s.ContentUID = fmt.Sprintf("other-%d", i)
						s.ContentName, s.ArtifactUID = s.ContentUID, s.ContentUID
						obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
						obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(s, nil), s.ArtifactUID, 1))
					}
				} else {
					pending := cachePending(obj.Spec.Snapshots[0], nil)
					pending.Attempts = 1
					obj.Status.Snapshots = append(obj.Status.Snapshots, *pending)
				}
				var rejected, unaccounted atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, dst client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
						next := dst.(*snapshotv1alpha1.SnapshotNodeCache)
						if cacheRow(next, "old") == nil {
							if !cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(next) {
								unaccounted.Store(true)
							}
							if !rejected.Swap(true) {
								return context.DeadlineExceeded
							}
						}
						return cl.SubResource(sub).Patch(ctx, dst, p, opts...)
					},
				})
				writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				h.start()
				h.call("clean")
				synctest.Wait()
				require.True(t, rejected.Load())
				require.NotNil(t, cacheRow(readNodeCache(t, h), "old"))
				restarted := restartCacheHarness(t, h)
				restarted.start()
				restarted.call("clean")
				synctest.Wait()
				after := readNodeCache(t, restarted)
				require.False(t, unaccounted.Load())
				require.Nil(t, cacheRow(after, "old"))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(after))
				require.LessOrEqual(t, len(after.Status.Snapshots), snapshotv1alpha1.NodeCacheMaxSnapshots)
				require.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
			})
		})
	}
}

func TestCacheIncompleteImportProtectsSharedDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots[0].ArtifactUID = ""
		obj.Spec.Snapshots[0].ContentUID = "import-uid"
		obj.Spec.Snapshots[0].ContentName = "imported"
		content.Name, content.UID = "imported", "import-uid"
		content.Spec.Source = nil
		content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		row := obj.Status.Snapshots[0]
		row.ArtifactUID = "content-uid"
		row.ContentUID = "import-uid"
		row.Name = "imported"
		obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		live := readNodeCache(t, h)
		require.NotNil(t, cacheRow(live, "import-uid"))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].ArtifactUID = "content-uid" })
		synctest.Wait()
		h.tick(time.Minute)
		synctest.Wait()
		live = readNodeCache(t, h)
		require.Nil(t, cacheRow(live, "content-uid"))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(live, "import-uid").State)
		for _, call := range h.broker.recorded() {
			if call.operation == "delete" {
				t.Errorf("Delete(%s) shares selected Ready directory", call.uid)
			}
		}
	})
}

func TestCacheNewOwnerAfterRemovingProtectsDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ContentName, other.Name, other.ArtifactUID = "import-uid", "imported", "imported", "content-uid"
		content.Name, content.UID = "imported", "import-uid"
		content.Spec.Source = nil
		content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		obj.Spec.Snapshots = nil
		var added atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if err := cl.SubResource(sub).Patch(ctx, o, p, opts...); err != nil {
					return err
				}
				after := o.(*snapshotv1alpha1.SnapshotNodeCache).DeepCopy()
				if row := cacheRow(after, "content-uid"); row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving && !added.Swap(true) {
					after.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
					return cl.Update(ctx, after)
				}
				return nil
			},
		})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.True(t, added.Load())
		require.NotContains(t, cacheOperations(h.broker), "delete")
	})
}
