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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func TestNodeCacheDiscoveryChecksIdentityWithoutFillContainers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(*snapshotv1alpha1.PodSnapshotContent)
		manual    bool
		wantState snapshotv1alpha1.NodeCacheCopyState
	}{
		{"duplicate containers", func(c *snapshotv1alpha1.PodSnapshotContent) {
			c.Spec.Source.PodRef.Containers = []string{"main", "main"}
		}, false, snapshotv1alpha1.NodeCacheCopyReady},
		{"different content UID", func(c *snapshotv1alpha1.PodSnapshotContent) {
			c.UID = ktypes.UID("replacement")
		}, false, snapshotv1alpha1.NodeCacheCopyPending},
		{"different imported directory", func(c *snapshotv1alpha1.PodSnapshotContent) {
			c.Spec.Source = nil
			c.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/other/containers/main"
		}, false, snapshotv1alpha1.NodeCacheCopyPending},
		{"manual directory", nil, true, snapshotv1alpha1.NodeCacheCopyPending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				if tc.change != nil {
					tc.change(content)
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				if tc.manual {
					require.NoError(t, os.Remove(filepath.Join(path, "..", "..", ".snapshot-managed")))
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				status := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, status))
				require.Len(t, status.Status.Snapshots, 1)
				assert.Equal(t, tc.wantState, status.Status.Snapshots[0].State)
			})
		})
	}
}

func TestNodeCacheRecoversLocalCopyWithLongSourceUID(t *testing.T) {
	obj, content := cacheFixture(false)
	uid := strings.Repeat("a", 218)
	obj.Spec.Snapshots[0].ArtifactUID = uid
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/" + uid + "/containers/main"
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "content-uid", uid, "main")
	h.start()
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	require.Equal(t, uid, cacheRow(ready, "content-uid").ArtifactUID)
}

func TestNodeCacheWatchScopeAndNoHeartbeatWithoutGrant(t *testing.T) {
	obj, content := cacheFixture(false)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	watched := make(chan struct{}, 1)
	h.dynamic.PrependWatchReactor("snapshotnodecaches", func(clienttesting.Action) (bool, watch.Interface, error) {
		select {
		case watched <- struct{}{}:
		default:
		}
		return false, nil, nil
	})
	h.start()
	h.call("clean")
	first := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	assert.Zero(t, cacheRow(first, "content-uid").Attempts)
	select {
	case <-watched:
	case <-time.After(10 * time.Second):
		t.Fatal("expected a watch for the node cache")
	}
	var lists, watches int
	for _, action := range h.dynamic.Actions() {
		if action.GetResource() != snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches") {
			continue
		}
		if action.GetVerb() == "list" {
			lists++
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.ListAction).GetListRestrictions().Fields.String())
		}
		if action.GetVerb() == "watch" {
			watches++
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.WatchAction).GetWatchRestrictions().Fields.String())
		}
	}
	assert.Positive(t, lists)
	assert.Positive(t, watches)
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
	}
}

func TestNodeCacheRecoveryOverLimitAndUnsafeTrees(t *testing.T) {
	for _, kind := range []string{"complete", "mismatched manifest", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(false)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = resource.MustParse("1")
			uid := "content-uid"
			if kind == "mismatched manifest" {
				uid = "different"
			}
			path := writeManagedCopy(t, h.broker.basePath, "content-uid", uid, "main")
			require.NoError(t, os.WriteFile(filepath.Join(path, "payload"), []byte("payload"), 0o600))
			if kind == "symlink" {
				require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(path, "unsafe")))
			}
			h.start()
			h.call("clean")
			// Restore validates the manifest after recovery.
			if kind != "symlink" {
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Greater(t, ready.Status.Used.Value(), int64(1))
				assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
			} else {
				status := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
				assert.Zero(t, cacheRow(status, "content-uid").Attempts)
				assert.True(t, status.Status.Used.IsZero())
				assert.FileExists(t, filepath.Join(path, "payload"))
			}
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

func TestNodeCacheInspectionLogsPermissionError(t *testing.T) {
	obj, content := cacheFixture(false)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	entries := make(chan string, 1)
	logger := funcr.New(func(_, args string) {
		if strings.Contains(args, "probe/content-uid") {
			select {
			case entries <- args:
			default:
			}
		}
	}, funcr.Options{})
	h.parent = log.IntoContext(context.Background(), logger)
	denyCacheInspection(t, h, "ancestor")
	h.start()
	h.call("clean")
	select {
	case entry := <-entries:
		assert.Contains(t, entry, "permission denied")
	case <-time.After(10 * time.Second):
		t.Fatal("inspection failure was not logged")
	}
}

func TestNodeCacheReselectionRetriesAndLogsFailedProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		var failures atomic.Int32
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if key.Name == "content" {
				return errors.New("probe unavailable")
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		h.parent = log.IntoContext(context.Background(), funcr.New(func(_, args string) {
			if strings.Contains(args, "probe unavailable") {
				failures.Add(1)
			}
		}, funcr.Options{}))
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.EqualValues(t, 1, failures.Load())
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
		synctest.Wait()
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = obj.Spec.Snapshots })
		synctest.Wait()
		require.EqualValues(t, 2, failures.Load())
	})
}

func TestNodeCacheLogsChangedInspectionErrorsAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var entries []string
		logger := funcr.New(func(_, line string) {
			if strings.Contains(line, "probe/content-uid") {
				entries = append(entries, line)
			}
		}, funcr.Options{})
		h.parent = log.IntoContext(context.Background(), logger)
		failure := errInspectionDenied
		h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
			return CopyStatus{State: CopyAbsent}, failure
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		for _, err := range []error{errInspectionDenied, errCacheUnavailable, nil} {
			failure = err
			h.tick(time.Minute)
			synctest.Wait()
		}
		require.Len(t, h.broker.inspected(), 4)
		require.Len(t, entries, 3)
		require.Contains(t, entries[0], errInspectionDenied.Error())
		require.Contains(t, entries[1], errCacheUnavailable.Error())
		require.Contains(t, entries[2], "Node cache operation recovered")
	})
}
