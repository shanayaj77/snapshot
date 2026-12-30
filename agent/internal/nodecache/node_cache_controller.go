// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"maps"
	"sync/atomic"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// cacheReadTimeout bounds one API read or status write.
	cacheReadTimeout = 5 * time.Second
	// cacheBrokerCallTimeout bounds a PageBroker call other than a fill.
	cacheBrokerCallTimeout = 5 * time.Second
	// cacheShutdownTimeout is how long Run waits for running operations to stop.
	cacheShutdownTimeout = 5 * time.Second
	// cacheRetryInterval is the delay after a failed API read or status write.
	cacheRetryInterval = time.Second
	// Failed local work shares one retry time across the node.
	cacheLocalRetryInterval = time.Minute
	// cacheCleanKey names startup cleanup where the other keys are content UIDs.
	cacheCleanKey = "/clean"
)

type localFailure struct {
	lastError string
	deferred  bool
}

// Run owns the state for one node.
// Status records progress across restarts. Workers only report results.
type Controller struct {
	node    string
	maxSize resource.Quantity
	clock   clock.WithTicker
	client  client.Client
	dynamic dynamic.Interface
	broker  Broker

	// wake reports a change of the object.
	wake chan struct{}
	// done carries the results of the running operations.
	done chan outcome
	// current holds the last observed node cache object.
	current atomic.Pointer[snapshotv1alpha1.SnapshotNodeCache]

	// cacheUID is the node cache object that the fields below belong to.
	cacheUID ktypes.UID
	// cleaned is true when PageBroker holds no fill of an earlier run.
	cleaned bool
	// local is the running cleanup or inspection.
	local *operation
	// finished holds completion actions for the next pass.
	finished []action
	// Local failures share a retry time. Retain errors to log changes and recovery.
	failures map[string]localFailure
	retryAt  time.Time
	// API reads and writes retry independently of local work.
	readError, writeError string
}

// Config holds the settings of the node cache controller.
type Config struct {
	NodeName string
	MaxSize  resource.Quantity
}

// New returns a controller that does nothing until Run.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, broker Broker) *Controller {
	c := &Controller{
		node:     cfg.NodeName,
		maxSize:  cfg.MaxSize.DeepCopy(),
		clock:    clk,
		client:   live,
		dynamic:  dynamicClient,
		broker:   broker,
		wake:     make(chan struct{}, 1),
		done:     make(chan outcome, 2),
		failures: make(map[string]localFailure),
	}
	return c
}

// One wake covers all changes before the next read.
func (c *Controller) wakeController() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Controller) onNodeCacheChange(obj any) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err == nil && key == c.node {
		c.wakeController()
	}
}

// Run watches this node's cache. Several changes can share one wake.
// Each reconciliation reads the latest object to decide what to do.
func (c *Controller) Run(ctx context.Context) error {
	stopWatch, err := c.startWatch(ctx)
	if err != nil {
		return err
	}
	defer stopWatch()
	for {
		wait := c.reconcile(ctx)
		var timer clock.Timer
		var deadline <-chan time.Time
		if wait > 0 {
			timer = c.clock.NewTimer(wait)
			deadline = timer.C()
		}
		select {
		case <-ctx.Done(): // Stop after releasing the timer.
		case <-c.wake: // The node cache changed.
		case result := <-c.done: // A worker finished.
			c.onOperationCompleted(ctx, result)
		case <-deadline: // A retry is due.
		}
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			c.stop()
			return nil
		}
	}
}

func (c *Controller) startWatch(ctx context.Context) (func(), error) {
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(c.dynamic, 0, metav1.NamespaceAll, func(opts *metav1.ListOptions) {
		opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", c.node).String()
	})
	informer := factory.ForResource(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")).Informer()
	_, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    c.onNodeCacheChange,
		UpdateFunc: func(_, obj any) { c.onNodeCacheChange(obj) },
		DeleteFunc: c.onNodeCacheChange,
	})
	if err != nil {
		return nil, err
	}
	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		factory.Shutdown()
		return nil, ctx.Err()
	}
	return factory.Shutdown, nil
}

// stop gives the running operation a short time to end.
func (c *Controller) stop() {
	limit := time.After(cacheShutdownTimeout)
	if op := c.local; op != nil {
		op.cancel(errCacheShutdown)
		select {
		case <-c.done:
		case <-limit:
		}
	}
}

// Read once per wake. Reuse each successful status response for the next pass.
func (c *Controller) reconcile(ctx context.Context) time.Duration {
	// The read below serves every wake-up that arrived before it.
	select {
	case <-c.wake:
	default:
	}
	obj, err := c.read(ctx)
	report(ctx, "read", err, &c.readError)
	if err != nil {
		return cacheRetryInterval
	}
	c.updateCacheView(obj)
	for obj != nil && ctx.Err() == nil {
		now := c.clock.Now()
		next := obj.DeepCopy()
		var work plannedWork
		actions := c.evaluate(obj)
		for _, a := range actions {
			c.handleAction(ctx, next, &work, a)
		}

		// A failed patch must not start new work.
		changed, err := c.write(ctx, obj, next, now)
		report(ctx, "write", err, &c.writeError)
		c.finished = nil
		if err != nil {
			return cacheRetryInterval
		}
		if changed {
			c.updateCacheView(next)
		}
		if work.local != nil {
			c.startOperation(ctx, work.local)
		}
		if !changed {
			// Give untried copies a turn before repeating slow checks.
			if c.local == nil && !c.retryAt.IsZero() && !now.Before(c.retryAt) {
				c.retryAt = time.Time{}
				for key, failure := range c.failures {
					failure.deferred = false
					c.failures[key] = failure
				}
				continue
			}
			if len(c.failures) == 0 {
				c.retryAt = time.Time{}
			} else if c.local == nil {
				return c.retryAt.Sub(now)
			}
			return 0
		}
		// Reuse the accepted patch response for the next pass.
		obj = next
	}
	return 0
}

// A check of the previous directory also expires when the selection changes.
func snapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if selected := cacheSelection(next, row.ContentUID); selected != nil {
		return checkedPending(row) && row.ArtifactUID != selected.ArtifactUID
	}
	return !cacheRowHoldsDirectory(row)
}

func (c *Controller) onSnapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	dropRow(next, uid)
}

// read returns nil when the node has no node cache object.
func (c *Controller) read(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	obj := &snapshotv1alpha1.SnapshotNodeCache{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: c.node}, obj)
	if apierrors.IsNotFound(err) || err == nil && !obj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return obj, nil
}

// updateCacheView records the latest sizes and discards obsolete retry state.
func (c *Controller) updateCacheView(obj *snapshotv1alpha1.SnapshotNodeCache) {
	previous := c.current.Swap(obj)
	var uid ktypes.UID
	if obj != nil {
		uid = obj.UID
	}
	if uid != c.cacheUID {
		c.onNodeCacheReplaced(uid)
	}
	if obj == nil {
		return
	}
	c.forgetOldChecks(previous, obj)
}

// Cleanup still belongs to this node after a replacement or deletion.
func (c *Controller) onNodeCacheReplaced(uid ktypes.UID) {
	if c.local != nil && c.local.kind == opInspect {
		c.local.cancel(errCacheReplaced)
	}
	c.cacheUID, c.finished = uid, nil
	c.writeError = ""
	if !c.failures[cacheCleanKey].deferred {
		c.retryAt = time.Time{}
	}
	maps.DeleteFunc(c.failures, func(key string, _ localFailure) bool { return key != cacheCleanKey })
}

func (c *Controller) forgetOldChecks(previous, obj *snapshotv1alpha1.SnapshotNodeCache) {
	maps.DeleteFunc(c.failures, func(key string, _ localFailure) bool {
		if key == cacheCleanKey {
			return false
		}
		selected := cacheSelection(obj, key)
		// A full table blocks new rows until the next status change.
		if cacheRow(obj, key) == nil && (selected == nil || len(obj.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots) {
			return true
		}
		old := cacheSelection(previous, key)
		return old != nil && selected != nil && !sameSelection(old, selected)
	})
}
