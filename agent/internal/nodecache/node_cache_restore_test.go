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
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func (h *cacheHarness) restoreMiss(want string) {
	h.t.Helper()
	if want == "this node holds no copy" {
		waitCacheDecision(h.t, h, func(d localcopy.Decision) bool { return d.CacheUID != "" })
	}
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		_, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
		if miss == want {
			return
		}
		h.controller.wakeController()
		select {
		case <-h.progress:
		case <-h.patches:
		case <-deadline.C:
			h.t.Fatalf("restore miss = %q, want %q", miss, want)
			return
		}
	}
}

func TestCacheRestoreReportsMissingDirectoryWithoutProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		restore := func() *localcopy.Copy {
			copy, _ := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
			synctest.Wait()
			return copy
		}
		require.NotNil(t, restore())
		require.NoError(t, os.Remove(filepath.Join(path, "manifest.yaml")))
		require.Nil(t, restore())
		require.Empty(t, h.broker.probes)
		require.NoError(t, os.RemoveAll(path))
		require.Nil(t, restore())
		require.Empty(t, h.broker.probes)
		require.Empty(t, h.broker.inspected())
		h.event("CopyMissing")
	})
}

func TestCacheRemovalMissingReadyCopyReportsOnce(t *testing.T) {
	obj, content := cacheReadyFixture()
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			_, _ = localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
		})
	}
	wg.Wait()
	missing := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	row := cacheRow(missing, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, row.Reason)
	assert.Nil(t, row.Size)
	assert.Zero(t, missing.Status.Used.Value())
	h.event("CopyMissing")
	h.tick(10 * time.Minute)
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, current))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(current, "content-uid").Reason)
}

func TestCacheRemovalManifestAndUnsafeLinkAreNotMissing(t *testing.T) {
	for _, kind := range []string{"no manifest", "dangling symlink", "untracked"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheReadyFixture()
			if kind == "untracked" {
				obj.Status.Snapshots = nil
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			path := writeManagedCopy(t, h.broker.basePath, "content-uid", "", "main")
			if kind == "dangling symlink" {
				require.NoError(t, os.Remove(path))
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), path))
			}
			h.start()
			h.call("clean")
			_, _ = localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
			h.tick(time.Minute)
			current := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
			row := cacheRow(current, "content-uid")
			if row != nil {
				assert.NotEqual(t, snapshotv1alpha1.NodeCacheCopyMissing, row.Reason)
			}
		})
	}
}

func TestCacheRemovalUnsyncedHookSelectsStoreAndNilHookKeepsManualHit(t *testing.T) {
	obj, content := cacheReadyFixture()
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	testutil.WriteNodeCacheCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	access := h.controller.RestoreAccess()
	cached, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", access)
	assert.Nil(t, cached)
	assert.Equal(t, "this node holds no copy", miss)
	access = nil
	cached, miss = localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", access)
	require.NotNil(t, cached)
	assert.Empty(t, miss)
}

func TestCacheRemovalRechecksMissAfterCopyReappears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		var block atomic.Bool
		entered := make(chan struct{}, 1)
		reads := make(chan string, 8)
		release := make(chan struct{})
		var once sync.Once
		defer once.Do(func() { close(release) })
		var h *cacheHarness
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext && block.Load() {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-release
			}
			if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
				reads <- key.Name
			}
			return cl.Get(ctx, key, result, opts...)
		}})
		h.start()
		h.call("clean")
		synctest.Wait()
		block.Store(true)
		_, _ = localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
		select {
		case <-entered:
		case <-time.After(10 * time.Second):
			t.Fatal("miss did not wake owner")
		}
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		addNamedInspectionWitness(t, h, "barrier-reappeared")
		block.Store(false)
		once.Do(func() { close(release) })
		waitMissingCheckBarrier(t, reads, "barrier-reappeared")
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(current, "content-uid").State)
		assert.Equal(t, int64(10), current.Status.Used.Value())
		for {
			select {
			case event := <-h.events:
				assert.NotEqual(t, "CopyMissing", event.Reason)
			default:
				return
			}
		}
	})
}

func TestCacheDeferredMissDoesNotBlockDueMiss(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement-%t", replace), func(t *testing.T) {
			obj, content := cacheReadyFixture()
			other := *obj.Spec.Snapshots[0].DeepCopy()
			other.ContentUID = "second"
			other.ArtifactUID = "second"
			other.ContentName = "second"
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
			row := *obj.Status.Snapshots[0].DeepCopy()
			row.ContentUID = "second"
			row.ArtifactUID = "second"
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
			witnesses := make(chan string, 8)
			entered := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			var block atomic.Bool
			var h *cacheHarness
			h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
					witnesses <- key.Name
				}

				if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext && block.CompareAndSwap(true, false) {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			var denied atomic.Bool
			h.broker.probe = func(_ context.Context, uid, container string) (CopyState, error) {
				if uid == "content-uid" && denied.Load() {
					return CopyUnknown, errInspectionDenied
				}
				return CopyAbsent, nil
			}
			h.start()
			h.call("clean")
			waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.Ready })
			block.Store(true)
			h.controller.wakeController()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				unblock()
				t.Fatal("owner read did not block")
			}
			_, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
			assert.Equal(t, "this node holds no copy", miss)
			denied.Store(true)
			// Change the version before the controller reads the report.
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].Name = "another-alias" })
			unblock()
			addNamedInspectionWitness(t, h, "barrier-deferred")
			waitMissingCheckBarrier(t, witnesses, "barrier-deferred")
			if replace {
				current := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
				require.NoError(t, h.client.Delete(context.Background(), current))
				current.ResourceVersion = ""
				current.UID = "replacement"
				require.NoError(t, h.client.Create(context.Background(), current))
				h.controller.wakeController()
				waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "replacement" })
			}
			_, miss = localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "second", "second", "main", h.controller.RestoreAccess())
			assert.Equal(t, "this node holds no copy", miss)
			changed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				r := cacheRow(o, "second")
				return r != nil && r.Reason == snapshotv1alpha1.NodeCacheCopyMissing
			})
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(changed, "content-uid").State)
			assert.Equal(t, int64(10), changed.Status.Used.Value())
			denied.Store(false)
			h.tick(5 * time.Second)
			if replace {
				addNamedInspectionWitness(t, h, "barrier-stale")
				waitMissingCheckBarrier(t, witnesses, "barrier-stale")
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored))
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(stored, "content-uid").State)
			} else {
				h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
					r := cacheRow(o, "content-uid")
					return r != nil && r.Reason == snapshotv1alpha1.NodeCacheCopyMissing
				})
			}
			h.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		})
	}
}

func TestCacheMissingPatchFailureRechecksReappearingCopy(t *testing.T) {
	obj, content := cacheReadyFixture()
	failed := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	reads := make(chan string, 8)
	var first atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
				reads <- key.Name
			}
			return cl.Get(ctx, key, result, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
			if row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && !first.Swap(true) {
				close(failed)
				select {
				case <-release:
					return errors.New("write failed before apply")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
		},
	})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("Missing patch was not attempted")
	}
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	addNamedInspectionWitness(t, h, "barrier-one")
	once.Do(func() { close(release) })
	waitMissingCheckBarrier(t, reads, "barrier-one")
	h.tick(5 * time.Second)
	addNamedInspectionWitness(t, h, "barrier-two")
	waitMissingCheckBarrier(t, reads, "barrier-two")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(current, "content-uid").State)
	assert.Equal(t, int64(10), current.Status.Used.Value())
	for {
		select {
		case event := <-h.events:
			assert.NotEqual(t, "CopyMissing", event.Reason)
		default:
			return
		}
	}
}

func TestCacheMissingAppliedPatchLostReplyEmitsOnce(t *testing.T) {
	obj, content := cacheReadyFixture()
	var lost atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		err := cl.SubResource(sub).Patch(ctx, result, patch, opts...)
		if err != nil {
			return err
		}
		if row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && !lost.Swap(true) {
			return errors.New("reply lost after apply")
		}
		return nil
	}})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	// The controller reports the change on the read that follows the lost reply.
	h.tick(time.Second)
	h.event("CopyMissing")
	h.stop()
	events, err := h.controller.events.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, events.Items, 1)
	assert.Equal(t, "CopyMissing", events.Items[0].Reason)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheRemovalDanglingContainerLinkIsNotMissing(t *testing.T) {
	obj, content := cacheReadyFixture()
	reads := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
			reads <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	path := writeManagedCopy(t, h.broker.basePath, "content-uid", "", "main")
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), path))
	h.start()
	h.call("clean")
	_, _ = localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	addNamedInspectionWitness(t, h, "barrier-link")
	waitMissingCheckBarrier(t, reads, "barrier-link")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(current, "content-uid").State)
	assert.Equal(t, int64(10), current.Status.Used.Value())
}

func TestCacheMissingUsesAcceptedObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		var h *cacheHarness
		var gets, getsAtMissing atomic.Int64
		h = newCacheHarness(t, obj, content, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
					gets.Add(1)
				}
				return cl.Get(ctx, key, result, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing {
					getsAtMissing.Store(gets.Load())
				}
				return cl.SubResource(sub).Patch(ctx, result, p, opts...)
			},
		})
		h.start()
		h.call("clean")
		synctest.Wait()
		before := gets.Load()
		access := h.controller.RestoreAccess()
		access.ReportMissing(access.Lookup("content-uid"), "main")
		synctest.Wait()
		require.EqualValues(t, 1, getsAtMissing.Load()-before, "the report needs only the normal wake-up read")
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, "content-uid").Reason)
		require.Equal(t, "content-uid", cacheRow(live, "content-uid").ArtifactUID)
		require.True(t, live.Status.Used.IsZero())
		h.event("CopyMissing")
		require.Empty(t, h.events)
	})
}

func TestCacheRestoreDirectoryIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, selected, request string
		ready, local            bool
	}{
		{"matching directory", "original", "original", true, true},
		{"request matches stale row", "other", "original", false, false},
		{"incomplete selection", "", "original", false, false},
		{"different request", "original", "other", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				content.Spec.Source = nil
				content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/original/containers/main"
				obj.Spec.Snapshots[0].ArtifactUID = tc.selected
				obj.Status.Snapshots[0].ArtifactUID = "original"
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				// Either request could read a valid copy if the identity check were missing.
				path := writeManagedCopy(t, h.broker.basePath, "original", "original", "main")
				writeManagedCopy(t, h.broker.basePath, "other", "other", "main")
				h.start()
				h.call("clean")
				synctest.Wait()
				decision := waitCacheDecision(t, h, func(d localcopy.Decision) bool {
					return d.CacheUID == obj.UID && d.ArtifactUID == "original"
				})
				require.Equal(t, tc.ready, decision.Ready)
				copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", tc.request, "main", h.controller.RestoreAccess())
				if tc.local {
					require.Empty(t, miss)
					require.NotNil(t, copy)
					require.Equal(t, path, copy.Path)
				} else {
					require.Nil(t, copy)
					require.NotEmpty(t, miss)
				}
				synctest.Wait()
				row := cacheRow(readNodeCache(t, h), "content-uid")
				require.NotNil(t, row)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestCacheMissingPatchRetry(t *testing.T) {
	for _, reappears := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			obj, content := cacheReadyFixture()
			var tries atomic.Int32
			h := newCacheHarness(t, obj, content, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
					row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
					if row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && tries.Add(1) == 1 {
						return errors.New("transient patch error")
					}
					return cl.SubResource(sub).Patch(ctx, o, p, opts...)
				},
			})
			h.start()
			h.call("clean")
			synctest.Wait()
			h.restoreMiss("this node holds no copy")
			synctest.Wait()
			require.EqualValues(t, 1, tries.Load())
			if reappears {
				writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
			}
			for range 3 {
				h.tick(time.Minute)
				synctest.Wait()
			}
			row := cacheRow(readNodeCache(t, h), "content-uid")
			if reappears {
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
				require.Empty(t, h.events)
				return
			}
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, row.Reason)
			h.event(eventCopyMissing)
			require.Empty(t, h.events)
		})
	}
}

func TestCacheRestoreDuringFillAndRemoval(t *testing.T) {
	obj, content := cacheFixture(true)
	ready, _ := cacheReadyFixture()
	for _, uid := range []string{"b", "c"} {
		s := ready.Spec.Snapshots[0]
		s.ContentName = uid
		s.ContentUID = uid
		s.ArtifactUID = uid
		s.Name = uid
		r := *ready.Status.Snapshots[0].DeepCopy()
		r.ArtifactUID = uid
		r.ContentUID = uid
		r.Name = uid
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		obj.Status.Snapshots = append(obj.Status.Snapshots, r)
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "b", "b", "main")
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	stage := make(chan struct{})
	deleting := make(chan string, 1)
	h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
		close(stage)
		select {
		case <-release:
			return 10, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.broker.delete = func(ctx context.Context, id, uid string) error {
		deleting <- uid
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.start()
	select {
	case <-stage:
	case <-time.After(5 * time.Second):
		t.Fatal("stage not started")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = o.Spec.Snapshots[:2] })
	select {
	case name := <-deleting:
		require.Equal(t, "c", name)
	case <-time.After(4 * time.Second):
		t.Fatal("delete did not start during fill")
	}
	access := h.controller.RestoreAccess()
	copy, reason := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "b", "b", "main", access)
	require.NotNil(t, copy, reason)
	partial, reason := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", access)
	require.Nil(t, partial)
	require.NotEmpty(t, reason)
	unblock()
	h.call("commit")
}

func TestCacheMissBurstOnlyAffectsReportedCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		for _, uid := range []string{"other", "untouched"} {
			selection := obj.Spec.Snapshots[0]
			selection.ContentUID, selection.ContentName, selection.ArtifactUID = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, selection)
			row := obj.Status.Snapshots[0]
			row.ContentUID, row.ArtifactUID = uid, uid
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		}
		release := make(chan struct{})
		var hold atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if hold.Swap(false) {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		// Keep the parent directory. Only the two requested containers are absent.
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "present")
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		hold.Store(true)
		h.controller.wakeController()
		synctest.Wait()
		// Report the second copy first while the controller read is blocked.
		_, _ = localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "other", "other", "main", access)
		var restores sync.WaitGroup
		for range 32 {
			restores.Go(func() {
				_, _ = localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", access)
			})
		}
		restores.Wait()
		_, _ = localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "second", access)
		close(release)
		synctest.Wait()
		live := readNodeCache(t, h)
		require.Empty(t, h.broker.probes)
		require.Empty(t, h.broker.inspected())
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, "content-uid").Reason)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, "other").Reason)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(live, "untouched").State)
		require.EqualValues(t, 10, live.Status.Used.Value())
		h.event(eventCopyMissing)
		h.event(eventCopyMissing)
		require.Empty(t, h.events)
	})
}

func TestCacheMissAfterVersionChangeChecksNamedContainers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "present")
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		old := access.Lookup("content-uid")
		// A heartbeat changes the version while a restore holds its original decision.
		live := readNodeCache(t, h)
		stamp := metav1.NewTime(h.clock.Now().Add(time.Minute))
		live.Status.UpdatedAt = &stamp
		require.NoError(t, h.client.Status().Update(h.queryContext, live))
		h.controller.wakeController()
		synctest.Wait()
		access.ReportMissing(old, "present")
		synctest.Wait()
		require.True(t, access.Lookup("content-uid").Ready)
		require.Equal(t, []fakeCacheCall{{uid: "content-uid", container: "present"}}, h.broker.probes)
		access.ReportMissing(old, "missing")
		synctest.Wait()
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(readNodeCache(t, h), "content-uid").Reason)
		require.Len(t, h.broker.probes, 2)
		require.Equal(t, "missing", h.broker.probes[1].container)
		h.event(eventCopyMissing)
		require.Empty(t, h.events)
	})
}

func TestCacheReplacementIgnoresMissingReportFromPreviousObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var probes atomic.Int32
		h.broker.probe = func(context.Context, string, string) (CopyState, error) {
			probes.Add(1)
			return CopyAbsent, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		old := access.Lookup("content-uid")
		require.True(t, old.Ready)
		replacement := readNodeCache(t, h)
		require.NoError(t, h.client.Delete(h.queryContext, replacement))
		replacement.UID = "replacement"
		replacement.ResourceVersion = ""
		require.NoError(t, h.client.Create(h.queryContext, replacement))
		h.controller.wakeController()
		synctest.Wait()
		require.EqualValues(t, "replacement", access.Lookup("content-uid").CacheUID)
		access.ReportMissing(old, "main")
		synctest.Wait()
		require.Zero(t, probes.Load())
		require.True(t, access.Lookup("content-uid").Ready)
	})
}

func TestCacheDelayedMissAfterSameUIDReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.delete = func(context.Context, string, string) error { return nil }
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		old := access.Lookup("content-uid")
		require.True(t, old.Ready)
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
		h.call("delete")
		synctest.Wait()
		require.False(t, access.Lookup("content-uid").Ready)
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = obj.Spec.Snapshots })
		synctest.Wait()
		require.True(t, access.Lookup("content-uid").Ready)
		before := readNodeCache(t, h)
		access.ReportMissing(old, "main")
		synctest.Wait()
		after := readNodeCache(t, h)
		require.True(t, access.Lookup("content-uid").Ready)
		require.True(t, before.Status.Used.Equal(*after.Status.Used))
		require.Equal(t, []fakeCacheCall{{uid: "content-uid", container: "main"}}, h.broker.probes)
	})
}

func TestCacheMissWaitsForSharedDirectoryFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		alias, _ := cacheReadyFixture()
		alias.Spec.Snapshots[0].ContentUID = "alias"
		alias.Spec.Snapshots[0].ContentName = "alias"
		alias.Status.Snapshots[0].ContentUID = "alias"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, alias.Spec.Snapshots[0])
		obj.Status = alias.Status
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
			select {
			case <-release:
				return 10, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		h.start()
		h.call("stage")
		access := h.controller.RestoreAccess()
		_, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "alias", "content-uid", "main", access)
		synctest.Wait()
		during := access.Lookup("alias")
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		close(release)
		h.call("commit")
		synctest.Wait()
		require.Equal(t, "this node holds no copy", miss)
		require.True(t, during.Ready)
		require.True(t, access.Lookup("alias").Ready)
		require.Equal(t, []fakeCacheCall{{uid: "content-uid", container: "main"}}, h.broker.probes)
	})
}

func TestCacheNewMissSurvivesOlderProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		var first atomic.Bool
		h.broker.probe = func(ctx context.Context, uid, container string) (CopyState, error) {
			if first.Swap(true) {
				return CopyAbsent, nil
			}
			select {
			case <-release:
				return CopyPresent, nil
			case <-ctx.Done():
				return CopyUnknown, ctx.Err()
			}
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		old := access.Lookup("content-uid")
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].Name = "another-alias" })
		synctest.Wait()
		access.ReportMissing(old, "main")
		synctest.Wait()
		_, _ = localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", access)
		synctest.Wait()
		close(release)
		synctest.Wait()
		require.Len(t, h.broker.probes, 2)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(readNodeCache(t, h), "content-uid").Reason)
		h.event(eventCopyMissing)
		require.Empty(t, h.events)
	})
}

func TestCacheMissingWriteFailureRechecksAllReportedContainers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		var hold atomic.Bool
		release := make(chan struct{})
		var failed atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				if hold.Swap(false) {
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return cl.Get(ctx, key, o, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
				if row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && !failed.Swap(true) {
					return errors.New("status write failed")
				}
				return cl.SubResource(sub).Patch(ctx, o, p, opts...)
			},
		})
		h.broker.probe = func(context.Context, string, string) (CopyState, error) { return CopyPresent, nil }
		h.start()
		h.call("clean")
		synctest.Wait()
		hold.Store(true)
		h.controller.wakeController()
		synctest.Wait()
		access := h.controller.RestoreAccess()
		d := access.Lookup("content-uid")
		access.ReportMissing(d, "main")
		access.ReportMissing(d, "other")
		close(release)
		synctest.Wait()
		h.tick(time.Second)
		synctest.Wait()
		require.True(t, failed.Load())
		require.True(t, access.Lookup("content-uid").Ready)
		require.ElementsMatch(t, []fakeCacheCall{{uid: "content-uid", container: "main"}, {uid: "content-uid", container: "other"}}, h.broker.probes)
		require.Empty(t, h.events)
	})
}
