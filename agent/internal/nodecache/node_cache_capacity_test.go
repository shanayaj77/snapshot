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
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				if tc.size != "" {
					q := resource.MustParse(tc.size)
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &q}}
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.controller.maxSize = resource.MustParse(tc.limit)
				h.start()
				// Wait for watch startup and the whole reconciliation, including any worker.
				<-h.progress
				synctest.Wait()
				require.NotContains(t, cacheOperations(h.broker), "stage")
				live := readNodeCache(t, h)
				assert.Nil(t, cacheRow(live, "content-uid"), "invalid accounting must not become a SizeLimit refusal")
				if tc.size == "" {
					assert.Nil(t, live.Status.MaxSize, "invalid limit must not be published")
				} else {
					assert.Nil(t, live.Status.Used, "invalid Ready size must not enter accounting")
				}
			})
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

func TestCacheCommitAllowanceShrinksDuringStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ContentName, other.ArtifactUID = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(other, nil), other.ArtifactUID, 10))
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
			select {
			case <-release:
				return r.FreeBytes, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		h.start()
		h.call("stage")
		synctest.Wait()

		// Correct the other copy's size while Stage still holds the original allowance.
		live := readNodeCache(t, h)
		cacheRow(live, "other").Size = resource.NewQuantity(11, resource.BinarySI)
		require.NoError(t, h.client.Status().Update(h.queryContext, live))
		h.controller.wakeController()
		synctest.Wait()
		unblock()
		synctest.Wait()

		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
		require.Zero(t, row.Attempts)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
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

func TestCacheRetryAtCapacityChecksLocalDirectory(t *testing.T) {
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
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending, readyRow(*cachePending(alias, nil), alias.ArtifactUID, 1<<20)}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				if tc.present {
					h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
						if len(h.broker.inspected()) == 1 {
							return CopyStatus{}, errCacheUnavailable
						}
						return CopyStatus{State: CopyPresent, Size: 20}, nil
					}
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				if tc.present {
					require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyPending)(readNodeCache(t, h)))
					h.tick(time.Minute)
					synctest.Wait()
					require.EqualValues(t, (1<<20)+20, readNodeCache(t, h).Status.Used.Value())
				}
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				row := cacheRow(readNodeCache(t, h), "content-uid")
				if tc.present {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
					require.Zero(t, row.Attempts)
				} else {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
					require.Zero(t, row.Attempts)
				}
				wantChecks := []string{"content-uid"}
				if tc.present {
					wantChecks = append(wantChecks, "content-uid")
				}
				require.Equal(t, wantChecks, h.broker.inspected())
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
		h.tick(time.Minute - time.Nanosecond)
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

func TestCachePendingDiscoveryAtCapacityUsesCurrentGrantAndSpace(t *testing.T) {
	for _, scenario := range []string{"full table", "grant withdrawn", "space released"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				grant := obj.Spec.Snapshots[0]
				pending := cachePending(grant, nil)
				pending.Attempts = 1
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending}
				// Use selected Ready rows so removal never supplies the result.
				rows := 1
				if scenario == "full table" {
					rows = snapshotv1alpha1.NodeCacheMaxSnapshots - 1
				}
				for i := range rows {
					owner := grant
					owner.ContentName = fmt.Sprintf("existing-%03d", i)
					owner.ContentUID, owner.ArtifactUID = owner.ContentName, owner.ContentName
					obj.Spec.Snapshots = append(obj.Spec.Snapshots, owner)
					size := uint64(0)
					if i == 0 {
						size = 1 << 20
					}
					obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(owner, nil), owner.ArtifactUID, size))
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				releaseInspect, releaseStage := make(chan struct{}), make(chan struct{})
				h.broker.inspect = func(ctx context.Context, _ string) (CopyStatus, error) {
					select {
					case <-ctx.Done():
						return CopyStatus{}, ctx.Err()
					case <-releaseInspect:
					}
					if scenario == "space released" {
						return CopyStatus{State: CopyAbsent}, nil
					}
					return CopyStatus{State: CopyPresent, Size: 23}, nil
				}
				h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
					select {
					case <-ctx.Done():
						return 0, ctx.Err()
					case <-releaseStage:
						return 10, nil
					}
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				inspections := h.broker.inspected()
				before := cacheOperations(h.broker)
				if scenario == "grant withdrawn" {
					h.edit(withdrawCacheGrant)
					synctest.Wait()
				}
				var resizeErr error
				if scenario == "space released" {
					live := readNodeCache(t, h)
					cacheRow(live, "existing-000").Size = resource.NewQuantity(0, resource.BinarySI)
					resizeErr = h.client.Status().Update(h.queryContext, live)
					h.tick(0)
					synctest.Wait()
				}
				close(releaseInspect)
				synctest.Wait()
				row := cacheRow(readNodeCache(t, h), grant.ContentUID)
				during := cacheOperations(h.broker)
				close(releaseStage)
				synctest.Wait()
				require.NoError(t, resizeErr)
				require.Equal(t, []string{grant.ArtifactUID}, inspections)
				require.Equal(t, []string{"clean"}, before)
				require.NotNil(t, row)
				switch scenario {
				case "full table":
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
					require.EqualValues(t, 23, row.Size.Value())
					require.Len(t, readNodeCache(t, h).Status.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
					require.Equal(t, []string{"clean"}, during)
				case "grant withdrawn":
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
					require.EqualValues(t, 1, row.Attempts)
					require.Equal(t, []string{"clean"}, during)
				case "space released":
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, row.State)
					require.EqualValues(t, 1, row.Attempts)
					require.Equal(t, []string{"clean", "stage"}, during)
					require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(readNodeCache(t, h)))
				}
			})
		})
	}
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

func TestCacheRetryAtCapacityAfterCancelledFirstFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.controller.maxSize = resource.MustParse("10")
		var stages int
		var published bool
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
			stages++
			if stages == 1 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 10, nil
		}
		h.broker.commit = func(context.Context, string) error {
			published = true
			return nil
		}
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if published && uid == "imported-uid" {
				return CopyStatus{State: CopyPresent, Size: 10}, nil
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.start()
		h.call("stage")
		h.edit(withdrawCacheGrant)
		h.call("abort")
		pending := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
		require.Zero(t, cacheRow(pending, "content-uid").Attempts)

		imported := content.DeepCopy()
		imported.Name, imported.UID, imported.ResourceVersion = "imported", "imported-uid", ""
		imported.Spec.Source = nil
		imported.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		require.NoError(t, h.client.Create(h.queryContext, imported))
		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			alias := live.Spec.Snapshots[0]
			alias.Name, alias.ContentName, alias.ContentUID = "imported", "imported", "imported-uid"
			live.Spec.Snapshots = append(live.Spec.Snapshots, alias)
			grantCacheCopy(live, 1)
		})
		atCapacity := h.status(func(live *snapshotv1alpha1.SnapshotNodeCache) bool {
			row := cacheRow(live, "imported-uid")
			return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady
		})
		require.EqualValues(t, 10, atCapacity.Status.Used.Value())

		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(live, 0) })
		refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(refused, "content-uid").Reason)
		require.Zero(t, cacheRow(refused, "content-uid").Attempts)
		require.EqualValues(t, 10, refused.Status.Used.Value())
		require.Equal(t, []string{"content-uid", "imported-uid", "content-uid"}, h.broker.inspected())
		require.Equal(t, []string{"clean", "stage", "abort", "stage", "commit"}, cacheOperations(h.broker))
	})
}
