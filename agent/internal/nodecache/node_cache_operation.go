// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The directory UID must fit status.snapshots[].artifactUID.
const cacheArtifactUIDMaxLength = 36

// FillRequest names what PageBroker copies into the node cache.
type FillRequest struct {
	TransactionID, ArtifactUID string
	Binding                    *snapshotv1alpha1.CheckpointStorageBinding
	Publications               []snapshotv1alpha1.PublishedContainerArtifact
	Containers                 []string
	FreeBytes                  uint64
	Lifetime                   time.Duration
}

// Broker owns staging and publication. Abort also succeeds for an unknown transaction.
type Broker interface {
	// StoreReady reports that the snapshot stores are known.
	StoreReady() bool
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context, string) error
	// Inspect checks one directory and validates the managed manifests.
	Inspect(context.Context, string) (CopyStatus, error)
	// Probe checks the presence of a directory or a named container.
	Probe(context.Context, string, string) (CopyState, error)
	// Delete removes a published copy. It fails while a restore reads it.
	Delete(context.Context, string, string) error
	// Stage downloads a copy to a private directory and returns its size.
	Stage(context.Context, FillRequest) (uint64, error)
	// Commit publishes a staged copy in one step.
	Commit(context.Context, string) error
	Abort(context.Context, string) error
}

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
	verifyMissingContainer
	recoverWithdrawnCopy
	checkSharedRetry
)

// inspection names one copy to look at.
type inspection struct {
	uid       string
	purpose   inspectionPurpose
	withdrawn bool
	// snapshot is set while the copy is selected. Its content names the
	// directory and the containers.
	snapshot    *snapshotv1alpha1.NodeCacheSnapshot
	artifactUID string
	// from is the state of the row when the inspection was planned. The
	// finding is recorded only while the row still shows it.
	from      snapshotv1alpha1.NodeCacheCopyState
	container string
	report    *missingReport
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

	// A shared copy verified during removal can replace the old row in one write.
	replacement *snapshotv1alpha1.NodeCacheSnapshot
	size        uint64
	fill        fillOutcome
	// A failed abort requires cleanup before the next fill, regardless of outcome.
	abortFailed bool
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
	if op.kind == opRemove {
		c.inspectionTimedOut = false
	}
	if op.kind == opFill {
		op.contact.Store(c.lastRead.UnixNano())
		c.withdrawn = nil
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
		return outcome{err: c.broker.Clean(cleanCtx, uuid.NewString())}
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
			c.cleaned = false
		}
	} else {
		c.local = nil
	}
	if op.kind == opClean {
		c.onCleanupFinished(ctx, result)
		return
	}
	if op.cacheUID != c.cacheUID {
		return
	}
	switch op.kind {
	case opFill:
		if result.fill == fillUncertain && errors.Is(result.err, errCacheWithdrawn) {
			c.withdrawn = op
		}
	case opRemove:
		c.updateRetry(ctx, opRemove, op.row.ContentUID, result.err, result.at)
	case opInspect:
		n := len(result.findings)
		c.inspectionTimedOut = n > 0 && errors.Is(result.findings[n-1].err, errInspectionTimeout)
		c.settleInspections(ctx, result)
	}
	c.finished = append(c.finished, result)
}

// Cleanup covers the node even if the cache object changed while it ran.
func (c *Controller) onCleanupFinished(ctx context.Context, result outcome) {
	c.cleaned = result.err == nil
	c.updateRetry(ctx, opClean, cacheCleanKey, result.err, result.at)
}

// Only update retry times for targets that the worker reached.
func (c *Controller) settleInspections(ctx context.Context, result outcome) {
	for i, found := range result.findings {
		target := result.op.targets[i]
		var err error
		if found.State.unresolved() {
			err = cmp.Or(found.err, errCacheUnavailable)
		}
		c.updateRetry(ctx, opInspect, target.uid, err, result.at)
		if target.purpose == verifyMissingContainer && found.State == CopyPresent {
			c.view.resolveMiss(target)
		}
	}
}

// cacheRetryDelay returns the wait after local work failed.
func cacheRetryDelay(kind opKind, failures int) time.Duration {
	switch kind {
	case opRemove:
		// A restore can read a copy for a long time. The delay grows in
		// steps of one second.
		return time.Duration(min(failures, cacheRemovalRetryMaxSteps)) * cacheRetryInterval
	case opClean:
		// PageBroker is not ready. The delay doubles up to one minute.
		return min(cacheProbeRetryInterval<<min(failures-1, 4), cacheCleanRetryMax)
	default:
		return cacheProbeRetryInterval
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

// updateRetry logs the result of local work. After a failure at the given time, it
// delays the next try.
func (c *Controller) updateRetry(ctx context.Context, kind opKind, key string, err error, at time.Time) {
	retry := c.retries[key]
	// A probe and a removal can share a UID but report different failures.
	if retry.kind != kind {
		retry.kind, retry.lastError = kind, ""
	}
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

func (c *Controller) retryDue(key string, now time.Time) bool {
	return !now.Before(c.retries[key].notBefore)
}
