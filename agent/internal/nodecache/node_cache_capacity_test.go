// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheDecimalQuantityProvidesExactAllowance(t *testing.T) {
	for _, limit := range []string{"1.5Gi", "1536Mi"} {
		for _, used := range []int64{0, 10} {
			t.Run(fmt.Sprintf("%s/used-%d", limit, used), func(t *testing.T) {
				obj, content := cacheFixture(true)
				if used > 0 {
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(used, resource.BinarySI)}}
				}
				refused := make(chan struct{}, 1)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
					if row := cacheRow(obj.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit {
						select {
						case refused <- struct{}{}:
						default:
						}
					}
					return err
				}})
				h.controller.maxSize = resource.MustParse(limit)
				staged := make(chan FillRequest, 1)
				h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { staged <- r; return 10, nil }
				h.start()
				select {
				case request := <-staged:
					assert.Equal(t, uint64(1610612736-used), request.FreeBytes)
				case <-refused:
					t.Fatal("exact decimal bytes were rejected as SizeLimit")
				case <-time.After(10 * time.Second):
					t.Fatal("Stage did not run")
				}
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			})
		}
	}
}

func TestCacheInvalidByteAccountingDoesNotRefuseCapacity(t *testing.T) {
	for _, tc := range []struct{ name, limit, size string }{
		{"fractional limit", "0.1", ""}, {"overflow limit", "9223372036854775808", ""},
		{"negative limit", "-1", ""}, {"fractional Ready", "1Mi", "0.1"}, {"overflow Ready", "1Mi", "9223372036854775808"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj, content := cacheFixture(true)
			if tc.size != "" {
				q := resource.MustParse(tc.size)
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &q}}
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = resource.MustParse(tc.limit)
			h.start()
			for range 3 {
				h.controller.wakeController()
				select {
				case <-h.progress:
				case <-time.After(10 * time.Second):
					t.Fatal("accounting read did not finish")
				}
			}
			h.stop()
			for _, call := range h.broker.recorded() {
				assert.NotEqual(t, "stage", call.operation)
			}
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, live))
			assert.Nil(t, cacheRow(live, "content-uid"), "invalid accounting must not become a SizeLimit refusal")
			if tc.size == "" {
				assert.Nil(t, live.Status.MaxSize, "invalid limit must not be published")
			} else {
				assert.Nil(t, live.Status.Used, "invalid Ready size must not enter accounting")
			}
		})
	}
}

func TestCacheAggregateUsedStaysExactAboveSupportedSingleCopySize(t *testing.T) {
	obj, content := cacheFixture(true)
	size := resource.MustParse("9223372036854775807")
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
		{ContentUID: "old-one", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
		{ContentUID: "old-two", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	row := cacheRow(refused, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
	assert.Zero(t, row.Attempts)
	expected := resource.MustParse("18446744073709551614")
	assert.Zero(t, refused.Status.Used.Cmp(expected))
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
	}
}

func TestCacheCommitAllowanceIncludesConcurrentAdoption(t *testing.T) {
	obj, content := cacheFixture(true)
	other := *obj.Spec.Snapshots[0].DeepCopy()
	other.ContentUID = "adopted"
	other.ArtifactUID = "adopted"
	other.ContentName = "adopted"

	obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	otherContent := content.DeepCopy()
	otherContent.Name = "adopted"
	otherContent.UID = "adopted"
	otherContent.ResourceVersion = ""
	require.NoError(t, h.client.Create(context.Background(), otherContent))
	writeManagedCopy(t, h.broker.basePath, "adopted", "adopted", "main")
	entered := make(chan uint64, 1)
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
		entered <- r.FreeBytes
		select {
		case <-release:
			return r.FreeBytes, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.start()
	var offered uint64
	select {
	case offered = <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Stage did not start")
	}
	live := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "adopted")
		return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
	})
	require.Positive(t, live.Status.Used.Value())
	require.EqualValues(t, live.Status.MaxSize.Value()-live.Status.Used.Value(), offered)
	once.Do(func() { close(release) })
	final := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	require.Equal(t, final.Status.MaxSize.Value(), final.Status.Used.Value())
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

func TestCacheRejectsOneByteOverAllowance(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { return r.FreeBytes + 1, nil }
	h.start()
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(refused, "content-uid").Reason)
	assert.Zero(t, cacheRow(refused, "content-uid").Attempts)
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
}

func TestCacheRetryAtCapacityChecksSharedDirectory(t *testing.T) {
	for _, tc := range []struct {
		name            string
		shared, present bool
	}{
		{"shared", true, true}, {"absent", true, false}, {"unrelated", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				alias := obj.Spec.Snapshots[0]
				alias.ContentUID, alias.ContentName = "alias", "alias"
				if !tc.shared {
					alias.ArtifactUID = "other"
				}
				obj.Spec.Snapshots = append(obj.Spec.Snapshots, alias)
				pending := cachePending(obj.Spec.Snapshots[0], nil)
				pending.Attempts = 1
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending, readyRow(*cachePending(alias, nil), alias.ArtifactUID, 1<<20)}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				if tc.present {
					h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
						if len(h.broker.inspected()) == 1 {
							return CopyStatus{}, errCacheUnavailable
						}
						return CopyStatus{State: CopyPresent, Size: 20, Containers: []string{"main"}}, nil
					}
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				if tc.present {
					require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyPending)(readNodeCache(t, h)))
					h.tick(cacheProbeRetryInterval)
					synctest.Wait()
					require.EqualValues(t, (1<<20)+20, readNodeCache(t, h).Status.Used.Value())
				}
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				row := cacheRow(readNodeCache(t, h), "content-uid")
				if tc.present {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
				} else {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
					require.EqualValues(t, 1, row.Attempts)
				}
				if !tc.shared {
					require.Empty(t, h.broker.inspected())
				}
			})
		})
	}
}

func TestCacheRetryAtCapacityAllowsDiscoveryDuringBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		grant := obj.Spec.Snapshots[0]
		alias := grant
		alias.ContentUID, alias.ContentName = "alias", "alias"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, alias)
		pending := cachePending(grant, nil)
		pending.Attempts = 1
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
			*pending, readyRow(*cachePending(alias, nil), alias.ArtifactUID, 1<<20),
		}
		addSelection := func(cache *snapshotv1alpha1.SnapshotNodeCache, uid string) {
			s := grant
			s.ContentUID, s.ContentName, s.ArtifactUID = uid, uid, uid
			cache.Spec.Snapshots = append(cache.Spec.Snapshots, s)
		}
		addSelection(obj, "first")
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if uid == grant.ArtifactUID {
				return CopyStatus{}, errCacheUnavailable
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		want := []string{grant.ArtifactUID, "first"}
		require.Equal(t, want, h.broker.inspected())

		h.edit(func(cache *snapshotv1alpha1.SnapshotNodeCache) { addSelection(cache, "second") })
		h.tick(cacheProbeRetryInterval - time.Nanosecond)
		synctest.Wait()
		want = append(want, "second")
		require.Equal(t, want, h.broker.inspected())

		h.tick(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, append(want, grant.ArtifactUID), h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		row := cacheRow(readNodeCache(t, h), grant.ContentUID)
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.EqualValues(t, 1, row.Attempts)
	})
}

func TestNodeCacheSizeRefusalDoesNotSpendAttempt(t *testing.T) {
	for _, size := range []uint64{1 << 20, (1 << 20) + 1} {
		t.Run(resource.NewQuantity(int64(size), resource.DecimalSI).String(), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return size, nil }
			h.start()
			h.call("stage")
			if size == 1<<20 {
				h.call("commit")
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				return
			}
			h.call("abort")
			failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			row := cacheRow(failed, "content-uid")
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
			assert.Zero(t, row.Attempts)
		})
	}
}

func TestNodeCacheCapacityTurnoverKeepsOwnedRows(t *testing.T) {
	obj, content := cacheFixture(false)
	for i := range snapshotv1alpha1.NodeCacheMaxSnapshots {
		obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: fmt.Sprintf("old-%03d", i), State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)})
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	assert.Len(t, status.Status.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
	assert.Equal(t, int64(500), status.Status.Used.Value())
}
