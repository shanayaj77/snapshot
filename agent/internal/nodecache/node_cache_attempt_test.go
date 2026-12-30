// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"strings"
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

func addNamedInspectionWitness(t *testing.T, h *cacheHarness, name string) {
	t.Helper()
	_, content := cacheFixture(false)
	content.Name = name
	content.UID = ktypes.UID(name)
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

// The broker reports the same denial at the manifest, container or ancestor.
func denyCacheInspection(t *testing.T, h *cacheHarness, _ string) func() {
	t.Helper()
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	var restored atomic.Bool
	h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
		if uid == "content-uid" && !restored.Load() {
			return CopyStatus{}, errInspectionDenied
		}
		return h.broker.fixture(uid)
	}
	return func() { restored.Store(true) }
}
