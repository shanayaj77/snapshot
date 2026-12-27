// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The directory UID must fit status.snapshots[].artifactUID.
const cacheArtifactUIDMaxLength = 36

// Broker cleans up earlier fills and checks managed copies.
type Broker interface {
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context, string) error
	// Inspect checks one directory and validates the managed manifests.
	Inspect(context.Context, string) (CopyStatus, error)
}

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
	if op.kind == opInspect {
		// Try fresh checks first so repeated timeouts cannot starve later copies.
		slices.SortStableFunc(op.targets, func(a, b inspection) int {
			return c.retries[a.uid].notBefore.Compare(c.retries[b.uid].notBefore)
		})
	}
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
		return outcome{err: c.broker.Clean(cleanCtx, uuid.NewString())}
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
	if op.kind == opClean {
		c.onCleanupFinished(ctx, result)
		return
	}
	if op.cacheUID != c.cacheUID {
		return
	}
	c.settleInspections(ctx, result)
	c.finished = append(c.finished, result)
}

// Cleanup covers the node even if the cache object changed while it ran.
func (c *Controller) onCleanupFinished(ctx context.Context, result outcome) {
	c.cleaned = result.err == nil
	c.settle(ctx, opClean, cacheCleanKey, result.err, result.at)
}

// Only update retry times for targets that the worker reached.
func (c *Controller) settleInspections(ctx context.Context, result outcome) {
	for i, found := range result.findings {
		target := result.op.targets[i]
		var err error
		if found.State.unresolved() {
			err = cmp.Or(found.err, errCacheUnavailable)
		}
		c.settle(ctx, opInspect, target.uid, err, result.at)
	}
}

// cacheRetryDelay returns the wait after local work failed.
func cacheRetryDelay(kind opKind, failures int) time.Duration {
	switch kind {
	case opClean:
		// PageBroker is not ready. The delay doubles up to one minute.
		return min(cacheProbeRetryInterval<<min(failures-1, 4), cacheCleanRetryMax)
	default:
		return cacheProbeRetryInterval
	}
}

func operationLabel(kind opKind, key string) string {
	if kind == opClean {
		return cacheCleanKey
	}
	return "probe/" + key
}

// settle logs the result of local work. After a failure at the given time, it
// delays the next try.
func (c *Controller) settle(ctx context.Context, kind opKind, key string, err error, at time.Time) {
	retry := c.retries[key]
	report(ctx, operationLabel(kind, key), err, &retry.lastError)
	if err == nil {
		delete(c.retries, key)
		return
	}
	retry.failures++
	retry.notBefore = at.Add(cacheRetryDelay(kind, retry.failures))
	c.retries[key] = retry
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

func (c *Controller) due(key string, now time.Time) bool {
	return !now.Before(c.retries[key].notBefore)
}
