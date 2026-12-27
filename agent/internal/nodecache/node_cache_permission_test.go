// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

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

func cachePermissionHarness(t *testing.T, obj *snapshotv1alpha1.SnapshotNodeCache, content *snapshotv1alpha1.PodSnapshotContent) (*cacheHarness, <-chan string) {
	t.Helper()
	witness := make(chan string, 16)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "permission-witness-") {
			witness <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	return h, witness
}

func waitCachePermissionInspection(t *testing.T, h *cacheHarness, witness <-chan string, name string) {
	t.Helper()
	// This follow-up can enter only after the preceding inspection released the
	// shared slot and the owner settled any resulting status transition.
	name = "permission-witness-" + name
	addNamedInspectionWitness(t, h, name)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case got := <-witness:
			if got == name {
				return
			}
		case <-deadline.C:
			t.Fatal("follow-up inspection did not start")
		}
	}
}

func cachePermissionFailure(t *testing.T, h *cacheHarness, attempt int32) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	t.Helper()
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == attempt && r.LastFailureTime != nil
	})
	row := cacheRow(failed, "content-uid")
	assert.Nil(t, row.Size)
	require.NotNil(t, failed.Status.Used)
	assert.True(t, failed.Status.Used.IsZero())
	assert.Equal(t, errCacheInvalidCopy.Error(), row.Message)
	if attempt < snapshotv1alpha1.NodeCacheMaxAttempts {
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	} else {
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, row.Reason)
	}
	select {
	case event := <-h.events:
		assert.Equal(t, "CopyFailed", event.Reason)
		assert.Equal(t, "Warning", event.Type)
		assert.Contains(t, event.Message, fmt.Sprintf("attempt %d", attempt))
		assert.Contains(t, event.Message, errCacheInvalidCopy.Error())
		assert.NotContains(t, event.Message, h.broker.basePath)
	case <-time.After(10 * time.Second):
		t.Fatal("persisted failure did not emit CopyFailed")
	}
	return row.DeepCopy()
}

func TestCachePermissionDenialExhaustsAuthorizedRetries(t *testing.T) {
	for _, kind := range []string{"manifest", "container"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			h, witness := cachePermissionHarness(t, obj, content)
			restore := denyCacheInspection(t, h, kind)
			h.start()
			expected := []string{"clean"}
			for attempt := int32(1); attempt <= 3; attempt++ {
				expected = append(expected, "stage", "abort")
				row := cachePermissionFailure(t, h, attempt)
				assert.Equal(t, expected, cacheOperations(h.broker))
				if attempt == 3 {
					break
				}
				delay := time.Minute
				if attempt == 2 {
					delay = 5 * time.Minute
				}
				deadline := row.LastFailureTime.Add(delay)
				h.tick(deadline.Sub(h.clock.Now()) - time.Nanosecond)
				waitCachePermissionInspection(t, h, witness, fmt.Sprintf("before-%d", attempt+1))
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
				assert.True(t, cacheRowsEqual(row, cacheRow(stored, "content-uid")))
				assert.Equal(t, expected, cacheOperations(h.broker))
				assert.Empty(t, h.events)
				h.tick(time.Nanosecond)
			}
			restarted := restartCacheHarness(t, h)
			restarted.start()
			restarted.call("clean")
			restarted.tick(24 * time.Hour)
			waitCachePermissionInspection(t, restarted, witness, "exhausted")
			restarted.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
			assert.Empty(t, restarted.events)
			assert.Empty(t, h.events)
			restore()
			path, err := nsmount.ResolveArtifactPath(h.broker.basePath, "content-uid", "main")
			require.NoError(t, err)
			manifest, err := types.ReadManifest(path)
			require.NoError(t, err)
			assert.Equal(t, "content-uid", manifest.Artifact.ContentUID)
		})
	}
}

func TestCachePermissionRecoveryRechecksDueAttempt(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart-%t", restart), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h, witness := cachePermissionHarness(t, obj, content)
			restore := denyCacheInspection(t, h, "manifest")
			h.start()
			row := cachePermissionFailure(t, h, 1)
			active := h
			if restart {
				active = restartCacheHarness(t, h)
				active.start()
				active.call("clean")
			}
			deadline := row.LastFailureTime.Add(time.Minute)
			active.tick(deadline.Sub(active.clock.Now()) - time.Nanosecond)
			waitCachePermissionInspection(t, active, witness, "backoff")
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, active.client.Get(active.queryContext, client.ObjectKey{Name: "node-a"}, stored))
			assert.True(t, cacheRowsEqual(row, cacheRow(stored, "content-uid")))
			restore()
			active.tick(time.Nanosecond)
			ready := active.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Positive(t, ready.Status.Used.Value())
			assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
			assert.Nil(t, cacheRow(ready, "content-uid").LastFailureTime)
			active.event(eventCopyReady)
			active.stop()
			if restart {
				assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
				assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(active.broker))
			} else {
				assert.Equal(t, []string{"clean", "stage", "abort", "stage", "abort"}, cacheOperations(h.broker))
			}
			assert.Empty(t, active.events)
		})
	}
}

func TestCachePermissionDenialRetainsUnfundedAndInterruptedCopies(t *testing.T) {
	for _, mode := range []string{"unfunded", "grant-after-optional-denial", "interrupted"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(mode == "interrupted")
				if mode == "interrupted" {
					row := cachePending(obj.Spec.Snapshots[0], nil)
					row.State = snapshotv1alpha1.NodeCacheCopyFilling
					row.ArtifactUID = "content-uid"
					row.Attempts = 2
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				restore := denyCacheInspection(t, h, "container")
				h.start()
				h.call("clean")
				synctest.Wait()
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
				assert.Equal(t, obj.Status.Snapshots, stored.Status.Snapshots)
				assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				assert.Empty(t, h.events)
				restore()
				if mode == "grant-after-optional-denial" {
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
						grantCacheCopy(o, 0)
					})
				}
				h.tick(5 * time.Second)
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
				assert.Nil(t, cacheRow(ready, "content-uid").LastFailureTime)
				if mode != "unfunded" {
					h.event(eventCopyReady)
				}
				h.stop()
				expected := []string{"clean"}
				if mode == "grant-after-optional-denial" {
					expected = append(expected, "stage", "abort")
				}
				assert.Equal(t, expected, cacheOperations(h.broker))
				assert.Empty(t, h.events)
			})
		})
	}
}

func TestCachePermissionDenialAtContentAncestorSettlesAttempt(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	restore := denyCacheInspection(t, h, "ancestor")
	h.start()
	row := cachePermissionFailure(t, h, 1)
	restore()
	h.tick(row.LastFailureTime.Add(time.Minute).Sub(h.clock.Now()))
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.stop()
	assert.Equal(t, []string{"clean", "stage", "abort", "stage", "abort"}, cacheOperations(h.broker))
}

func TestCacheAPIPermissionDenialDoesNotSpendAttempt(t *testing.T) {
	obj, content := cacheFixture(true)
	synctest.Test(t, func(t *testing.T) {
		var readable atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
				if key.Name == "content" && !readable.Load() {
					return fmt.Errorf("API access denied: %w", os.ErrPermission)
				}

			}
			return cl.Get(ctx, key, result, opts...)
		}})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		stored := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
		row := cacheRow(stored, "content-uid")
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, row.State)
		require.Zero(t, row.Attempts)
		assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		assert.Empty(t, h.events)
		readable.Store(true)
		h.tick(5 * time.Second)
		h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		h.event(eventCopyReady)
		h.stop()
		assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		assert.Empty(t, h.events)
	})
}

func TestCachePermissionFailurePreservesWithdrawalFromFillRequest(t *testing.T) {
	obj, content := cacheFixture(true)
	h, witness := cachePermissionHarness(t, obj, content)
	withdrawn := make(chan error, 1)
	h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
		if uid != "content-uid" {
			return h.broker.fixture(uid)
		}
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		err := h.client.Get(ctx, client.ObjectKey{Name: "node-a"}, live)
		if err == nil {
			withdrawCacheGrant(live)
			err = h.client.Update(ctx, live)
		}
		select {
		case withdrawn <- err:
		default:
		}
		return CopyStatus{}, errInspectionDenied
	}
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheConflict }
	h.start()
	select {
	case err := <-withdrawn:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("inspection did not observe withdrawal")
	}
	waitCachePermissionInspection(t, h, witness, "withdrawn")
	h.stop()
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
	if row := cacheRow(stored, "content-uid"); row != nil {
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.Zero(t, row.Attempts)
	}
	assert.Nil(t, stored.Spec.Source)
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	assert.Empty(t, h.events)
}
