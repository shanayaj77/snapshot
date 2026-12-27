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
	// Retry an inconclusive PageBroker inspection after this delay.
	cacheProbeRetryInterval = 5 * time.Second
	// cacheCleanRetryMax caps the delay between failed startup cleanups.
	cacheCleanRetryMax = time.Minute
	// cacheCleanKey names startup cleanup where the other keys are content UIDs.
	cacheCleanKey = "/clean"
)

type localRetry struct {
	lastError string
	failures  int
	notBefore time.Time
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
	// finished holds the results that the status does not show yet.
	finished []outcome
	// retries delay failed local work until the next retry.
	retries map[string]localRetry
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
		node:    cfg.NodeName,
		maxSize: cfg.MaxSize.DeepCopy(),
		clock:   clk,
		client:  live,
		dynamic: dynamicClient,
		broker:  broker,
		wake:    make(chan struct{}, 1),
		done:    make(chan outcome, 2),
		retries: make(map[string]localRetry),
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
	for ctx.Err() == nil {
		// A status write returns the object that the next pass starts from.
		written, wait := c.reconcileNodeCache(ctx, obj)
		if written == nil {
			return wait
		}
		obj = written
	}
	return 0
}

func (c *Controller) reconcileNodeCache(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.SnapshotNodeCache, time.Duration) {
	if obj == nil {
		return nil, 0
	}
	now := c.clock.Now()
	next := obj.DeepCopy()
	var work plannedWork
	for _, a := range c.evaluate(obj, now) {
		c.handleAction(ctx, next, &work, a, now)
	}
	return c.writeAndStart(ctx, obj, next, work, now)
}

// Start new work only after status confirms the plan.
func (c *Controller) writeAndStart(ctx context.Context, obj, next *snapshotv1alpha1.SnapshotNodeCache,
	work plannedWork, now time.Time,
) (*snapshotv1alpha1.SnapshotNodeCache, time.Duration) {
	changed, err := c.write(ctx, obj, next, now)
	report(ctx, "write", err, &c.writeError)
	if err != nil {
		c.finished = nil
		return nil, cacheRetryInterval
	}
	c.finished = nil
	if changed {
		c.updateCacheView(next)
	}
	if work.local != nil {
		c.startOperation(ctx, work.local)
	}
	if changed {
		return next, 0
	}
	return nil, c.nextWakeDelay(obj, now)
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
	previous := c.current.Load()
	c.current.Store(obj)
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
	c.cacheUID, c.finished = uid, nil
	c.writeError = ""
	maps.DeleteFunc(c.retries, func(key string, _ localRetry) bool { return key != cacheCleanKey })
}

func (c *Controller) forgetOldChecks(previous, obj *snapshotv1alpha1.SnapshotNodeCache) {
	maps.DeleteFunc(c.retries, func(key string, _ localRetry) bool {
		return key != cacheCleanKey && cacheRow(obj, key) == nil &&
			(cacheSelection(obj, key) == nil || selectionChanged(previous, obj, key))
	})
}

func selectionChanged(previous, current *snapshotv1alpha1.SnapshotNodeCache, uid string) bool {
	if previous == nil {
		return false
	}
	a, b := cacheSelection(previous, uid), cacheSelection(current, uid)
	return a != nil && b != nil && (a.ArtifactUID != b.ArtifactUID || a.ContentName != b.ContentName)
}

// nextWakeDelay returns the time to the earliest deadline, or zero if none is due.
func (c *Controller) nextWakeDelay(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time) time.Duration {
	var next time.Time
	by := func(at time.Time) {
		if at.After(now) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	for uid, retry := range c.retries {
		if uid != cacheCleanKey && len(obj.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots && cacheRow(obj, uid) == nil {
			continue
		}
		by(retry.notBefore)
	}
	if next.IsZero() {
		return 0
	}
	return next.Sub(now)
}
