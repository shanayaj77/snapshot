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

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheDiscoveryRetriesWhileStoreSyncs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		other := obj.Spec.Snapshots[0]
		other.ContentName, other.ContentUID, other.ArtifactUID = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		var reads int
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
			if _, ok := dst.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == other.ContentName {
				reads++
				if reads == 1 {
					return errors.New("temporary content read failure")
				}
			}
			return cl.Get(ctx, key, dst, opts...)
		}})
		local := content.DeepCopy()
		local.Name, local.UID, local.ResourceVersion = other.ContentName, ktypes.UID(other.ContentUID), ""
		require.NoError(t, h.client.Create(h.queryContext, local))
		writeManagedCopy(t, h.broker.basePath, other.ArtifactUID, other.ArtifactUID, "main")
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, 1, reads)
		h.clock.Step(time.Minute - time.Second)
		synctest.Wait()
		require.Equal(t, 1, reads)
		h.clock.Step(time.Second)
		synctest.Wait()
		require.Equal(t, 2, reads)
		live := readNodeCache(t, h)
		ready := cacheRow(live, other.ContentUID)
		require.NotNil(t, ready)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, ready.State)
		require.Positive(t, ready.Size.Value())
		require.Zero(t, cacheRow(live, "content-uid").Attempts)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))

		h.broker.storeUnavailable = false
		h.clock.Step(time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestCacheInspectionFailureDoesNotStarveGrantedUID(t *testing.T) {
	for _, kind := range []string{"dangling root", "transient metadata"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				bad := *obj.Spec.Snapshots[0].DeepCopy()
				bad.ContentUID = "bad"
				bad.ArtifactUID = "bad"
				bad.ContentName = "bad"

				obj.Spec.Snapshots = append([]snapshotv1alpha1.NodeCacheSnapshot{bad}, obj.Spec.Snapshots...)
				var allow atomic.Bool
				var badReads, cacheReads atomic.Int32
				runaway := make(chan struct{}, 1)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && cacheReads.Add(1) == 100 {
						runaway <- struct{}{}
					}
					if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == "bad" {
						badReads.Add(1)
						if !allow.Load() {
							return errors.New("metadata temporarily unavailable")
						}
					}
					return cl.Get(ctx, key, result, opts...)
				}})
				if kind == "dangling root" {
					root := filepath.Join(h.broker.basePath, "artifacts", "bad")
					require.NoError(t, os.MkdirAll(filepath.Dir(root), 0o700))
					require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "missing"), root))
				} else {
					writeManagedCopy(t, h.broker.basePath, "bad", "bad", "main")
					other := content.DeepCopy()
					other.Name = "bad"
					other.UID = "bad"
					other.ResourceVersion = ""
					require.NoError(t, h.client.Create(context.Background(), other))
				}
				staged := make(chan FillRequest, 1)
				h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { staged <- r; return 10, nil }
				h.start()
				select {
				case request := <-staged:
					assert.Equal(t, "content-uid", request.ArtifactUID)
				case <-runaway:
					t.Fatal("inspection loop starved the granted copy with frozen time")
				case <-time.After(10 * time.Second):
					t.Fatal("granted copy did not reach Stage")
				}
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				synctest.Wait()
				assert.Equal(t, int64(10), ready.Status.Used.Value())
				assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
				if kind == "transient metadata" {
					assert.Equal(t, int32(1), badReads.Load())
					allow.Store(true)
					h.clock.Step(time.Minute)
					synctest.Wait()
					adopted := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
						r := cacheRow(o, "bad")
						return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
					})
					assert.Greater(t, adopted.Status.Used.Value(), int64(10))
					assert.Equal(t, int32(2), badReads.Load())
				}
			})
		})
	}
}

func TestCacheSlowInspectionsDoNotStarveGrantedUID(t *testing.T) {
	obj, content := cacheFixture(false)
	var bad []snapshotv1alpha1.NodeCacheSnapshot
	for _, uid := range []string{"slow-one", "slow-two"} {
		s := *obj.Spec.Snapshots[0].DeepCopy()
		s.ContentUID = uid
		s.ArtifactUID = uid
		s.ContentName = uid
		bad = append(bad, s)
	}
	obj.Spec.Snapshots = append(bad, obj.Spec.Snapshots...)
	firstRead := make(chan struct{})
	grantSet := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(grantSet) })
	runaway := make(chan struct{}, 1)
	staged := make(chan FillRequest, 1)
	var allow atomic.Bool
	var count atomic.Int32
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "slow-") && !allow.Load() {
			n := count.Add(1)
			if n == 1 {
				close(firstRead)
				select {
				case <-grantSet:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if n == 12 {
				runaway <- struct{}{}
			}
			h.clock.Step(5 * time.Second)
			return context.DeadlineExceeded
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	for _, uid := range []string{"slow-one", "slow-two"} {
		other := content.DeepCopy()
		other.Name = uid
		other.UID = ktypes.UID(uid)
		other.ResourceVersion = ""
		require.NoError(t, h.client.Create(context.Background(), other))
		writeManagedCopy(t, h.broker.basePath, uid, uid, "main")
	}
	h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) {
		allow.Store(true)
		staged <- r
		return 10, nil
	}
	h.start()
	select {
	case <-firstRead:
	case <-time.After(10 * time.Second):
		t.Fatal("first optional inspection did not start")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		grantCacheCopy(o, 2)
	})
	release.Do(func() { close(grantSet) })
	select {
	case r := <-staged:
		assert.Equal(t, "content-uid", r.ArtifactUID)
	case <-runaway:
		t.Fatal("slow inspection retries starved the grant")
	case <-time.After(10 * time.Second):
		t.Fatal("grant did not reach Stage")
	}
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.tick(time.Minute)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		for _, uid := range []string{"content-uid", "slow-one", "slow-two"} {
			r := cacheRow(o, uid)
			if r == nil || r.State != snapshotv1alpha1.NodeCacheCopyReady {
				return false
			}
		}
		return true
	})
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

func addNamedInspectionWitness(t *testing.T, h *cacheHarness, name string) {
	t.Helper()
	_, content := cacheFixture(false)
	// Trigger the metadata read without adding a Ready row to the accounting.
	content.Name = name
	content.UID = ktypes.UID(name + "-content")
	require.NoError(t, h.client.Create(context.Background(), content))
	writeManagedCopy(t, h.broker.basePath, name, name, "witness")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = append(o.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: name, ContentName: name, ContentUID: name, ArtifactUID: name, Policies: []string{"policy"}})
	})
}

func TestCacheDiscoveryRetriesInconclusiveIdentity(t *testing.T) {
	obj, content := cacheFixture(false)
	var readable atomic.Bool
	var reads atomic.Int32
	first := make(chan struct{}, 1)
	witness := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			if key.Name == "content" {
				reads.Add(1)
				if !readable.Load() {
					select {
					case first <- struct{}{}:
					default:
					}
					return context.DeadlineExceeded
				}
			}
			if strings.HasPrefix(key.Name, "own-witness-") {
				witness <- key.Name
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	h.start()
	select {
	case <-first:
	case <-time.After(10 * time.Second):
		t.Fatal("discovery did not start")
	}
	addNamedInspectionWitness(t, h, "own-witness-one")
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("inconclusive discovery prevented unrelated first inspection")
	}
	assert.Equal(t, int32(1), reads.Load())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	h.tick(time.Minute - time.Nanosecond)
	addNamedInspectionWitness(t, h, "own-witness-two")
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("inspection before retry boundary did not finish")
	}
	assert.Equal(t, int32(1), reads.Load())
	readable.Store(true)
	h.tick(time.Nanosecond)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, int32(2), reads.Load())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheGrantReusesDiscoveryAcrossStoreRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var attempts int
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
			attempts++
			if attempts == 1 {
				return 0, errCacheStorageRead
			}
			return 10, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		h.tick(time.Minute)
		h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		h.tick(5 * time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "abort", "stage", "commit"}, cacheOperations(h.broker))
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
	})
}

func TestCacheStaleGrantProbeRechecksPlacedCopy(t *testing.T) {
	for _, kind := range []string{"managed", "manual", "mismatched manifest", "detached"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
					if kind == "detached" {
						return 0, errCacheUnavailable
					}
					return 0, errCacheCopyExists
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				require.Equal(t, []string{"content-uid"}, h.broker.inspected())
				uid := "content-uid"
				if kind == "mismatched manifest" {
					uid = "other"
				}
				path := writeManagedCopy(t, h.broker.basePath, "content-uid", uid, "main")
				if kind == "manual" {
					require.NoError(t, os.Remove(filepath.Join(path, "..", "..", ".snapshot-managed")))
				}
				if kind == "detached" {
					require.NoError(t, os.MkdirAll(filepath.Join(h.broker.basePath, ".delete", "content-uid"), 0700))
				}
				h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
				synctest.Wait()
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				row := cacheRow(live, "content-uid")
				require.NotNil(t, row)
				require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
				require.DirExists(t, path)
				switch kind {
				case "managed", "mismatched manifest":
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
					require.Positive(t, live.Status.Used.Value())
				default:
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
					require.EqualValues(t, 1, row.Attempts)
				}
			})
		})
	}
}

func TestCacheDiscoveryFollowsSelectionIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].ArtifactUID = "other" })
		synctest.Wait()
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
		synctest.Wait()
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = obj.Spec.Snapshots })
		h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Equal(t, []string{"content-uid", "content-uid", "content-uid"}, h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}

func TestCachePublicationLeavesOtherImportPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		alias := obj.Spec.Snapshots[0]
		alias.ContentUID, alias.ContentName = "alias-uid", "alias"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, alias)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		imported := content.DeepCopy()
		imported.Name, imported.UID = alias.ContentName, ktypes.UID(alias.ContentUID)
		imported.ResourceVersion = ""
		imported.Spec.Source = nil
		imported.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		require.NoError(t, h.client.Create(h.queryContext, imported))

		release := make(chan struct{})
		var once sync.Once
		defer once.Do(func() { close(release) })
		h.broker.commit = func(ctx context.Context, _ string) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		h.start()
		h.call("commit")
		require.Equal(t, []string{"content-uid", "alias-uid"}, h.broker.inspected())
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		once.Do(func() { close(release) })
		synctest.Wait()
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		row := cacheRow(live, alias.ContentUID)
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestCacheRecreatedObjectRecoversAtCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		replacement := obj.DeepCopy()
		replacement.UID = "replacement"
		replacement.ResourceVersion = ""
		replacement.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{readyRow(snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "full"}, "full", 1<<20)}
		extra := obj.Spec.Snapshots[0]
		extra.ContentUID, extra.ArtifactUID, extra.ContentName = "full", "full", "full"
		replacement.Spec.Snapshots = append(replacement.Spec.Snapshots, extra)
		require.NoError(t, h.client.Delete(h.queryContext, obj))
		require.NoError(t, h.client.Create(h.queryContext, replacement))
		h.controller.wakeController()
		synctest.Wait()
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(current))
		require.Greater(t, current.Status.Used.Value(), int64(1<<20))
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}

func TestCacheAbsentCopyDoesNotReadContent(t *testing.T) {
	for _, contentGone := range []bool{false, true} {
		t.Run(map[bool]string{false: "content-present", true: "content-gone"}[contentGone], func(t *testing.T) {
			obj, content := cacheFixture(true)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = "content-uid"
			row.Attempts = 2
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			if contentGone {
				content = nil
			}
			var contentReads atomic.Int32
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
					contentReads.Add(1)
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			// The parent exists, but the copy being inspected does not.
			writeManagedCopy(t, h.broker.basePath, "other-uid", "other-uid", "main")
			h.start()
			h.call("clean")
			// A conclusively absent interrupted copy spends its final attempt.
			// An API error instead leaves the probe waiting to retry.
			status := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			h.stop()
			assert.Zero(t, contentReads.Load())
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, cacheRow(status, "content-uid").Reason)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		})
	}
}

func TestCacheInspectionDistinguishesVanishedRootFromMissingChild(t *testing.T) {
	for _, absent := range []bool{false, true} {
		t.Run(fmt.Sprintf("absent-%t", absent), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
				if absent {
					return CopyStatus{State: CopyAbsent}, nil
				}
				return CopyStatus{}, errCacheInvalidCopy
			}
			if !absent {
				h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheCopyExists }
			}
			h.start()
			if absent {
				h.call("stage")
				h.call("commit")
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
			} else {
				cachePermissionFailure(t, h, 1)
				assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
			}
		})
	}
}

func TestCacheGrantedDiscoveryAtCapacity(t *testing.T) {
	for _, end := range []string{"managed", "absent", "denied"} {
		t.Run(end, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				full := obj.Spec.Snapshots[0]
				full.ContentUID, full.ArtifactUID, full.ContentName = "full", "full", "full"
				obj.Spec.Snapshots = append(obj.Spec.Snapshots, full)
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{readyRow(snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "full"}, "full", 1<<20)}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				var restore func()
				switch end {
				case "managed":
					writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				case "denied":
					restore = denyCacheInspection(t, h, "manifest")
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				if restore != nil {
					before := readNodeCache(t, h)
					h.clock.Step(6 * time.Minute)
					synctest.Wait()
					after := readNodeCache(t, h)
					require.Nil(t, cacheRow(after, "content-uid"))
					require.Equal(t, before.Status.UpdatedAt, after.Status.UpdatedAt)
					restore()
					h.clock.Step(time.Minute)
					synctest.Wait()
				}
				live := readNodeCache(t, h)
				row := cacheRow(live, "content-uid")
				require.NotNil(t, row)
				require.Zero(t, row.Attempts)
				if end == "absent" {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
				} else {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
					require.Greater(t, live.Status.Used.Value(), int64(1<<20))
				}
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestCachePendingDiscoverySurvivesRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		status := readNodeCache(t, h)
		row := cacheRow(status, "content-uid")
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.Equal(t, "content-uid", row.ArtifactUID)
		require.Zero(t, row.Attempts)
		require.Nil(t, row.LastFailureTime)
		require.NotNil(t, row.LastTransitionTime)
		require.True(t, status.Status.Used.IsZero())
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())

		restarted := restartCacheHarness(t, h)
		restarted.start()
		restarted.call("clean")
		synctest.Wait()
		restarted.tick(10 * time.Minute)
		synctest.Wait()
		require.Equal(t, status.Status, readNodeCache(t, restarted).Status)
		require.Empty(t, restarted.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
		restarted.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		restarted.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Empty(t, restarted.broker.inspected())
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(restarted.broker))
	})
}
