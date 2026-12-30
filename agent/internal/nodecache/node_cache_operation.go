// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"sync/atomic"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// FillRequest names what PageBroker copies into the node cache.
type FillRequest struct {
	TransactionID, ContentUID, ArtifactUID string
	Binding                                *snapshotv1alpha1.CheckpointStorageBinding
	Sources                                []snapshotv1alpha1.PublishedContainerArtifact
	FreeBytes                              uint64
	Lifetime                               time.Duration
}

// Broker owns staging and publication. Abort also succeeds for an unknown transaction.
type Broker interface {
	// StoreReady reports that the snapshot stores are known.
	StoreReady() bool
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context) error
	// Inspect reports ownership and size for one directory.
	Inspect(context.Context, string) (CopyStatus, error)
	// Delete removes a published copy. It fails while a restore reads it.
	Delete(context.Context, string) error
	// Stage downloads a copy to a private directory and returns its size.
	Stage(context.Context, FillRequest) (uint64, error)
	// Commit publishes a staged copy in one step.
	Commit(context.Context, string) error
	Abort(context.Context, string) error
}

var errCacheReplaced = errors.New("node cache object replaced or deleted")

type opKind int

const (
	opClean opKind = iota
	opInspect
	opFill
	opRemove
)

// operation is the one piece of disk or PageBroker work that runs now.
type operation struct {
	kind     opKind
	cacheUID ktypes.UID
	cancel   context.CancelCauseFunc

	// Inspection.
	targets []inspection

	// Fill.
	startedAt          time.Time
	contact            atomic.Int64
	snapshot           snapshotv1alpha1.NodeCacheSnapshot
	transactionID      string
	free               uint64
	destinationChecked bool

	// Removal uses the confirmed Removing row.
	row snapshotv1alpha1.NodeCacheSnapshotStatus
}

type inspectionPurpose int

const (
	discoverCopy inspectionPurpose = iota
	resolveFill
	recoverWithdrawnCopy
)

// inspection names one copy to look at.
type inspection struct {
	commitFailure *commitFailure
	withdrawnRow  *snapshotv1alpha1.NodeCacheSnapshotStatus
	uid           string
	purpose       inspectionPurpose
	// snapshot is set while the copy is selected. Its content names the
	// source and the containers.
	snapshot    *snapshotv1alpha1.NodeCacheSnapshot
	artifactUID string
	// from is the state of the row when the inspection was planned. The
	// finding is recorded only while the row still shows it.
	from snapshotv1alpha1.NodeCacheCopyState
}

type fillOutcome int

const (
	// fillUncertain means the worker could not determine whether a copy was published.
	fillUncertain fillOutcome = iota
	fillPublished
	fillFailed
	fillCancelled
)

// outcome is what an operation reports to Run.
type outcome struct {
	op *operation
	// err is the failure of a cleanup, a removal or a fill.
	err error
	// findings matches the prefix of targets reached before a timeout or cancellation.
	findings []finding

	size uint64
	fill fillOutcome
	// Cleanup must confirm that a previous transfer has stopped before the next fill.
	abortFailed bool
	// at is when the operation ended.
	at time.Time
}

func (c *Controller) startOperation(ctx context.Context, op *operation) {
	opCtx, cancel := context.WithCancelCause(ctx)
	op.cancel = cancel
	op.cacheUID = c.cacheUID
	if op.kind == opFill {
		op.startedAt = c.clock.Now()
		op.contact.Store(c.lastRead.UnixNano())
		c.commitFailure = nil
		c.fill = op
	} else {
		c.local = op
	}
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
	case opInspect:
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
	case opFill:
		return c.runFill(ctx, op)
	default:
		return c.deleteCopy(ctx, op)
	}
}

// Release the worker now. The next pass applies its result to the latest object.
func (c *Controller) onOperationCompleted(ctx context.Context, result outcome) {
	op := result.op
	if op.kind == opFill {
		c.fill = nil
		if result.abortFailed {
			// Clean before the next fill, even if the cache object changed.
			c.drainUID = op.snapshot.ContentUID
		}
	} else {
		c.local = nil
	}
	// Cleanup covers the node even when the cache object changed.
	if op.kind == opClean {
		if result.err == nil {
			c.cleaned = true
			c.drainUID = ""
		}
		c.recordLocalResult(ctx, opClean, cacheCleanKey, result.err, result.at, nil)
		return
	}
	if op.cacheUID != c.cacheUID {
		return
	}
	switch op.kind {
	case opFill:
		// Leave uncertain results in Filling until inspection settles them.
		if result.fill == fillUncertain {
			if result.err != nil {
				c.commitFailure = &commitFailure{op.snapshot.ContentUID, op.snapshot.ArtifactUID, result.err, result.at}
			}
			return
		}
		c.finished = append(c.finished, action{kind: actionFillFinished, result: &result})
	case opRemove:
		c.recordLocalResult(ctx, opRemove, op.row.ContentUID, result.err, result.at, nil)
		if result.err == nil {
			c.finished = append(c.finished, action{kind: actionRemovalFinished, result: &result})
		}
	case opInspect:
		c.settleInspections(ctx, result)
		c.finished = append(c.finished, action{kind: actionCopiesChecked, result: &result})
	}
}

// Only defer checks the worker actually reached.
func (c *Controller) settleInspections(ctx context.Context, result outcome) {
	for i, found := range result.findings {
		target := result.op.targets[i]
		var err error
		if found.State.unresolved() {
			// A late error must not defer a replacement copy.
			obj := c.view.object.Load()
			if obj == nil || !target.matches(cacheRow(obj, target.uid), cacheSelection(obj, target.uid)) {
				continue
			}
			err = cmp.Or(found.err, errCacheUnavailable)
		}
		c.recordLocalResult(ctx, opInspect, target.uid, err, result.at, &target)
	}
}

func operationLabel(kind opKind, key string) string {
	if kind == opRemove {
		return "delete/" + key
	}
	if kind == opClean {
		return cacheCleanKey
	}
	return "probe/" + key
}

func (c *Controller) recordLocalResult(ctx context.Context, kind opKind, key string, err error, at time.Time, target *inspection) {
	failure := c.failures[key]
	if failure.kind != kind {
		failure = localFailure{kind: kind}
	}
	report(ctx, operationLabel(kind, key), err, &failure.lastError)
	if err == nil {
		delete(c.failures, key)
		return
	}
	failure.deferred = true
	if target != nil {
		failure.purpose = target.purpose
	}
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

func (c *Controller) deferredInspection(uid string, purpose inspectionPurpose) bool {
	failure := c.failures[uid]
	return uid == c.drainUID || failure.deferred && failure.kind == opInspect && failure.purpose == purpose
}
