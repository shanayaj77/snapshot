// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"maps"
	"slices"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// cacheHeartbeat bounds silence during a fill, recovery or retry delay.
	cacheHeartbeat = time.Minute
	// cacheContactWindow is how long a fill continues without a read of the node cache object.
	cacheContactWindow = 5 * time.Minute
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
	// cacheRemovalRetryMaxSteps caps the delay between failed removals, in
	// steps of cacheRetryInterval.
	cacheRemovalRetryMaxSteps = 30
	// cacheFirstRetryDelay and cacheLaterRetryDelay are the waits after the
	// first and the second failed fill.
	cacheFirstRetryDelay = time.Minute
	cacheLaterRetryDelay = 5 * time.Minute
	// cacheCleanKey names startup cleanup where the other keys are content UIDs.
	cacheCleanKey = "/clean"
)

type localRetry struct {
	kind      opKind
	lastError string
	failures  int
	notBefore time.Time
}

// Run owns the state for one node. One fill can run alongside a local operation.
// Status records progress across restarts. Workers only report results.
type Controller struct {
	node           string
	maxSize        resource.Quantity
	attemptTimeout time.Duration
	clock          clock.WithTicker
	client         client.Client
	dynamic        dynamic.Interface
	events         kubernetes.Interface
	eventQueue     chan corev1.Event
	broker         Broker

	// wake reports a change of the object or a missing copy.
	wake chan struct{}
	// done carries the results of the running operations.
	done chan outcome
	// view is what restores read.
	view *restoreView

	// cacheUID is the node cache object that the fields below belong to.
	cacheUID ktypes.UID
	// lastRead is the last successful read of the object.
	lastRead time.Time
	// cleaned is true when PageBroker holds no fill of an earlier run.
	cleaned bool
	// fill and local are the running fill and the running short operation.
	fill, local *operation
	// finished holds the results that the status does not show yet.
	finished []outcome
	// unconfirmed is a fill whose Filling row was written without a reply.
	unconfirmed *operation
	// A withdrawn fill can still publish. Remember it until inspection settles the row.
	withdrawn *operation
	// retries delay failed local work separately from fill attempts.
	retries map[string]localRetry
	// lastRemoved makes removals take turns.
	lastRemoved string
	// After a timeout, give a due removal a turn before another inspection retry.
	inspectionTimedOut bool
	// API reads and writes retry independently of local work.
	readError, writeError string
}

// Config holds the settings of the node cache controller.
type Config struct {
	NodeName       string
	MaxSize        resource.Quantity
	AttemptTimeout time.Duration
}

// New returns a controller that does nothing until Run.
func New(cfg Config, clk clock.WithTicker, live client.Client, dynamicClient dynamic.Interface, eventClient kubernetes.Interface, broker Broker) *Controller {
	c := &Controller{
		node:           cfg.NodeName,
		maxSize:        cfg.MaxSize.DeepCopy(),
		attemptTimeout: cfg.AttemptTimeout,
		clock:          clk,
		client:         live,
		dynamic:        dynamicClient,
		events:         eventClient,
		broker:         broker,
		wake:           make(chan struct{}, 1),
		done:           make(chan outcome, 2),
		retries:        make(map[string]localRetry),
	}
	c.view = &restoreView{notify: c.wakeController, pending: make(map[missingPath]*missingReport)}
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
	if c.events != nil {
		c.eventQueue = make(chan corev1.Event, snapshotv1alpha1.NodeCacheMaxSnapshots)
		go c.sendEvents(ctx)
	}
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
		case <-deadline: // A retry or heartbeat is due.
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

// stop gives the running operations a short time to end. The next start counts
// an interrupted fill once.
func (c *Controller) stop() {
	limit := time.After(cacheShutdownTimeout)
	for _, op := range []*operation{c.fill, c.local} {
		if op == nil {
			continue
		}
		op.cancel(errCacheShutdown)
		select {
		case <-c.done:
		case <-limit:
			return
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
	c.lastRead = c.clock.Now()
	if c.fill != nil {
		if c.fill.contactRemaining(c.lastRead) <= 0 {
			c.fill.cancel(errCacheWithdrawn)
		} else {
			c.fill.contact.Store(c.lastRead.UnixNano())
		}
	}
	c.updateCacheView(ctx, obj)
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
		c.keepResultsForRetry(work.fill)
		return nil, cacheRetryInterval
	}
	c.finished = nil
	if changed {
		c.updateCacheView(ctx, next)
	}
	c.startPlannedWork(ctx, next, work.local, work.fill)
	if changed {
		return next, 0
	}
	return nil, c.nextWakeDelay(obj, now, work.waitForStore)
}

// Repeat inspections on retry. A lost reply may mean Kubernetes already recorded Filling.
func (c *Controller) keepResultsForRetry(fill *operation) {
	c.finished = slices.DeleteFunc(c.finished, func(result outcome) bool {
		return result.op.kind == opInspect || result.op.kind == opFill && c.superseded(result.op)
	})
	c.unconfirmed = fill
}

// Workers can start once the status confirms the plan.
func (c *Controller) startPlannedWork(ctx context.Context, next *snapshotv1alpha1.SnapshotNodeCache, local, fill *operation) {
	if local != nil && local.kind == opRemove {
		// Use the confirmed row, including the transition time assigned during the write.
		row := cacheRow(next, local.row.ContentUID)
		if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			local = nil
		} else {
			local.row = *row.DeepCopy()
		}
	}
	if local != nil {
		c.startOperation(ctx, local)
	}
	if fill != nil {
		c.startOperation(ctx, fill)
	}
}

// A new publication can satisfy other selections that share this directory.
// Recheck them without resetting the retry history of failed attempts.
func recheckSharedCopies(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	obj.Status.Snapshots = slices.DeleteFunc(obj.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
		return checkedPending(&row) && row.ArtifactUID == uid
	})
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

// Publish the latest object to restores and discard state for copies that are gone.
func (c *Controller) updateCacheView(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) {
	previous := c.view.object.Load()
	c.view.object.Store(obj)
	var uid ktypes.UID
	if obj != nil {
		uid = obj.UID
	}
	if c.withdrawn != nil && (uid != c.cacheUID || obj == nil || c.withdrawn.fillingRow(obj) == nil) {
		c.withdrawn = nil
	}
	if uid != c.cacheUID {
		c.onNodeCacheReplaced(uid)
	} else if previous != nil && obj != nil {
		c.emitTransitions(ctx, previous, obj)
	}
	if obj == nil {
		c.view.mu.Lock()
		clear(c.view.pending)
		c.view.mu.Unlock()
		return
	}
	c.forgetOldChecks(previous, obj)
}

// A replacement or deletion cancels the old grant. Cleanup still belongs to this node.
func (c *Controller) onNodeCacheReplaced(uid ktypes.UID) {
	if c.fill != nil {
		c.onFillWithdrawn()
	}
	c.cacheUID, c.finished, c.unconfirmed = uid, nil, nil
	c.lastRemoved = ""
	c.inspectionTimedOut = false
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
func (c *Controller) nextWakeDelay(obj *snapshotv1alpha1.SnapshotNodeCache, now time.Time, waitForStore bool) time.Duration {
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
	if grant := cacheGrant(obj); grant != nil {
		row := cacheRow(obj, grant.ContentUID)
		// Only an unrelated removal can run alongside a new fill.
		if waitForStore && canFillAlongside(grant, c.local, nil) {
			by(now.Add(cacheProbeRetryInterval))
		}
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending {
			by(cacheRetryAt(row))
		}
		if c.heartbeatAllowed(obj) {
			last := now
			if obj.Status.UpdatedAt != nil {
				last = obj.Status.UpdatedAt.Time
			}
			by(last.Add(cacheHeartbeat))
		}
	}
	if next.IsZero() {
		return 0
	}
	return next.Sub(now)
}
