// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Broker cleans up earlier fills and checks managed copies.
type Broker interface {
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context) error
	// Inspect reports ownership and size for one directory.
	Inspect(context.Context, string) (CopyStatus, error)
}

var errCacheReplaced = errors.New("node cache object replaced or deleted")

type opKind int

const (
	opClean opKind = iota
	opInspect
)

// operation is the one piece of disk or PageBroker work that runs now.
type operation struct {
	kind     opKind
	cacheUID ktypes.UID
	cancel   context.CancelCauseFunc

	// Inspection.
	targets []inspection
}

// inspection names one copy to look at.
type inspection struct {
	uid string
	// snapshot is set while the copy is selected. Its content names the
	// directory and the containers.
	snapshot *snapshotv1alpha1.NodeCacheSnapshot
}

// outcome is what an operation reports to Run.
type outcome struct {
	op *operation
	// err is the failure of a cleanup.
	err error
	// findings matches the prefix of targets reached before a timeout or cancellation.
	findings []finding
	// at is when the operation ended.
	at time.Time
}

func (c *Controller) startOperation(ctx context.Context, op *operation) {
	opCtx, cancel := context.WithCancelCause(ctx)
	op.cancel = cancel
	op.cacheUID = c.cacheUID
	c.local = op
	go func() {
		defer cancel(nil)
		result := c.runOperation(opCtx, op)
		result.op, result.at = op, c.clock.Now()
		c.done <- result
	}()
}

func (c *Controller) runOperation(ctx context.Context, op *operation) outcome {
	switch op.kind {
	case opClean:
		cleanCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
		defer cancel()
		return outcome{err: c.broker.Clean(cleanCtx)}
	default:
		findings := make([]finding, 0, len(op.targets))
		for _, target := range op.targets {
			if ctx.Err() != nil {
				break
			}
			found := c.inspect(ctx, target)
			findings = append(findings, found)
			// Release the local worker after one timeout, even for a full table.
			if errors.Is(found.err, errInspectionTimeout) {
				break
			}
		}
		return outcome{findings: findings}
	}
}

// Release the worker now. The next pass applies its result to the latest object.
func (c *Controller) onOperationCompleted(ctx context.Context, result outcome) {
	op := result.op
	c.local = nil
	// Cleanup covers the node even when the cache object changed.
	if op.kind == opClean {
		c.cleaned = result.err == nil
		c.recordLocalResult(ctx, opClean, cacheCleanKey, result.err, result.at)
		return
	}
	if op.cacheUID != c.cacheUID {
		return
	}
	c.settleInspections(ctx, result)
	c.finished = append(c.finished, action{kind: actionCopiesChecked, result: &result})
}

// Only defer checks the worker actually reached.
func (c *Controller) settleInspections(ctx context.Context, result outcome) {
	for i, found := range result.findings {
		target := result.op.targets[i]
		var err error
		if found.State.unresolved() {
			// A late error must not defer a replacement copy.
			obj := c.current.Load()
			if obj == nil || !target.matches(cacheRow(obj, target.uid), cacheSelection(obj, target.uid)) {
				continue
			}
			err = cmp.Or(found.err, errCacheUnavailable)
		}
		c.recordLocalResult(ctx, opInspect, target.uid, err, result.at)
	}
}

func operationLabel(kind opKind, key string) string {
	if kind == opClean {
		return cacheCleanKey
	}
	return "probe/" + key
}

func (c *Controller) recordLocalResult(ctx context.Context, kind opKind, key string, err error, at time.Time) {
	failure := c.failures[key]
	report(ctx, operationLabel(kind, key), err, &failure.lastError)
	if err == nil {
		delete(c.failures, key)
		return
	}
	failure.deferred = true
	c.failures[key] = failure
	if c.retryAt.IsZero() {
		c.retryAt = at.Add(cacheLocalRetryInterval)
	}
}

// report logs a failure once, and its recovery once.
func report(ctx context.Context, operation string, err error, lastError *string) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	if *lastError == message {
		return
	}
	*lastError = message
	if err != nil {
		log.FromContext(ctx).Error(err, "Node cache operation failed", "operation", operation)
		return
	}
	log.FromContext(ctx).Info("Node cache operation recovered", "operation", operation)
}
