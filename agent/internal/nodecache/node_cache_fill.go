// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func (c *Controller) onFillWithdrawn() {
	c.fill.cancel(errCacheWithdrawn)
}

// A retained result must not overwrite a newer fill of the same content.
func (c *Controller) superseded(op *operation) bool {
	return c.fill != nil && c.fill != op && c.fill.snapshot.ContentUID == op.snapshot.ContentUID
}

// A late reply only applies to the same directory while it is still Filling.
func (op *operation) fillingRow(obj *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := cacheRow(obj, op.snapshot.ContentUID)
	if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyFilling || cacheRowArtifactUID(row) != op.snapshot.ArtifactUID {
		return nil
	}
	return row
}

// After a lost status reply, start the fill only if the object confirms it.
func (c *Controller) onFillStartUnconfirmed(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) {
	op := c.unconfirmed
	c.unconfirmed = nil
	if c.fill != nil || op.fillingRow(obj) == nil {
		return
	}
	if cacheGrantMatches(obj, op.snapshot) {
		c.startOperation(ctx, op)
		return
	}
	// The source was withdrawn before the fill started. This costs no attempt.
	result := outcome{op: op, fill: fillCancelled}
	c.onFillFinished(obj, &result)
	// Keep the cancellation if the next status write also fails.
	c.finished = append(c.finished, result)
}

// fillCandidate checks eligibility independently of store readiness.
func (c *Controller) fillCandidate(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) (*snapshotv1alpha1.NodeCacheSnapshot, uint64) {
	grant := cacheGrant(next)
	if grant == nil || grant.ArtifactUID == "" {
		return nil, 0
	}
	if c.fill != nil || !c.cleaned {
		return nil, 0
	}
	row := cacheRow(next, grant.ContentUID)
	if row != nil && (row.State != snapshotv1alpha1.NodeCacheCopyPending || now.Before(cacheRetryAt(row))) {
		return nil, 0
	}
	if row == nil && len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return nil, 0
	}
	for i := range next.Status.Snapshots {
		// One fill at a time. A Filling row waits for its result.
		if next.Status.Snapshots[i].State == snapshotv1alpha1.NodeCacheCopyFilling {
			return nil, 0
		}
	}
	free, err := cacheFreeBytes(next, c.maxSize)
	if err != nil || free == 0 && row == nil {
		// At capacity, discovery may still recover an existing copy.
		return nil, 0
	}
	return grant, free
}

// Only a removal in another directory can overlap a new fill.
func canFillAlongside(grant *snapshotv1alpha1.NodeCacheSnapshot, local *operation, removal *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if local != nil {
		if local.kind != opRemove {
			return false
		}
		removal = &local.row
	}
	return removal == nil || cacheRowArtifactUID(removal) != grant.ArtifactUID
}

// Record Filling before starting the worker.
func (c *Controller) onFillGranted(next *snapshotv1alpha1.SnapshotNodeCache, uid string, free uint64) *operation {
	grant := cacheGrant(next)
	if grant == nil || grant.ContentUID != uid {
		return nil
	}
	row := cacheRow(next, uid)
	if free == 0 {
		// A size refusal does not consume an attempt.
		setRow(next, *refusedRow(*grant, row))
		return nil
	}
	delete(c.retries, grant.ContentUID)
	checked := checkedPending(row) && row.ArtifactUID == grant.ArtifactUID
	started := cachePending(*grant, row)
	started.State = snapshotv1alpha1.NodeCacheCopyFilling
	started.ArtifactUID = grant.ArtifactUID
	setRow(next, *started)
	return &operation{
		kind: opFill, snapshot: *grant.DeepCopy(),
		free: free, transactionID: uuid.NewString(),
		destinationChecked: checked,
	}
}

func (c *Controller) onFillFinished(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome) {
	op := result.op
	if c.superseded(op) {
		return
	}
	row := op.fillingRow(next)
	if row == nil {
		return
	}
	switch {
	case result.fill == fillPublished:
		// A copy that is no longer selected is removed on the next pass.
		setRow(next, readyRow(*row, op.snapshot.ArtifactUID, result.size))
		recheckSharedCopies(next, op.snapshot.ArtifactUID)
	case cacheSelection(next, op.snapshot.ContentUID) == nil:
		dropRow(next, row.ContentUID)
	case result.fill == fillCancelled || !cacheGrantMatches(next, op.snapshot):
		// Cancellation costs no attempt.
		setRow(next, *cachePending(op.snapshot, row))
	case errors.Is(result.err, errCacheSizeLimit):
		if free, err := cacheFreeBytes(next, c.maxSize); err == nil && free > op.free {
			// A removal freed room during the fill. The copy can fit now.
			setRow(next, *cachePending(op.snapshot, row))
		} else {
			setRow(next, *refusedRow(op.snapshot, row))
		}
	default:
		setRow(next, *failedRow(op.snapshot, row, result.err, result.at))
	}
}

// A fill can publish before the agent loses its reply or sees a withdrawal.
func (target inspection) recoverFill(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus,
	selected *snapshotv1alpha1.NodeCacheSnapshot, found finding, now time.Time,
) {
	switch {
	case found.State == CopyPresent:
		setRow(next, readyRow(*row, found.artifactUID, found.Size))
		recheckSharedCopies(next, found.artifactUID)
	case selected == nil:
		dropRow(next, row.ContentUID)
	case target.withdrawn && found.State == CopyAbsent:
		setRow(next, *cachePending(*selected, row))
	case found.State == CopyBlocked:
		setRow(next, *failedRow(*selected, row, errCacheInvalidCopy, now))
	default:
		setRow(next, *failedRow(*selected, row, errCacheInterrupted, now))
	}
}

func (op *operation) contactRemaining(now time.Time) time.Duration {
	return cacheContactWindow - now.Sub(time.Unix(0, op.contact.Load()))
}

// A blocked API read must not extend the grant or the attempt deadline.
func (c *Controller) watchFill(ctx context.Context, op *operation, deadline time.Time) {
	for {
		wait, err := c.checkDeadline(ctx, op, deadline)
		if err != nil {
			return
		}
		timer := c.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

// runFill owns the attempt deadline, including source resolution and pending cleanup.
func (c *Controller) runFill(ctx context.Context, op *operation) outcome {
	logger := log.FromContext(ctx).WithValues("contentUID", op.snapshot.ContentUID, "transactionID", op.transactionID)
	logger.Info("Node cache fill started", "freeBytes", op.free)
	deadline := c.clock.Now().Add(c.attemptTimeout)
	if earlier, ok := ctx.Deadline(); ok && earlier.Before(deadline) {
		deadline = earlier
	}
	go c.watchFill(ctx, op, deadline)

	result := c.transferCopy(ctx, op, deadline)
	switch result.fill {
	case fillPublished:
		logger.Info("Node cache fill ended", "reason", "published", "size", result.size)
	case fillCancelled:
		logger.Info("Node cache fill ended", "reason", "stopped")
	case fillFailed:
		logger.Error(result.err, "Node cache fill ended")
	case fillUncertain:
		if errors.Is(context.Cause(ctx), errCacheWithdrawn) {
			result.err = errCacheWithdrawn
		}
		logger.Info("Node cache fill needs recovery")
	}
	return result
}

func (c *Controller) transferCopy(ctx context.Context, op *operation, deadline time.Time) outcome {
	request, err := c.fillRequest(ctx, op)
	if _, expired := c.checkDeadline(ctx, op, deadline); expired != nil {
		return failedFill(ctx, expired)
	}
	if err != nil {
		return c.requestFailure(ctx, op, request, err)
	}
	request.Lifetime = deadline.Sub(c.clock.Now())
	if request.Lifetime <= 0 {
		return failedFill(ctx, context.DeadlineExceeded)
	}
	size, err := c.broker.Stage(ctx, request)
	if err == nil {
		err = c.checkCapacity(op, size)
	}
	if err == nil {
		_, err = c.checkDeadline(ctx, op, deadline)
	}
	commitAttempted := err == nil
	if commitAttempted {
		err = c.broker.Commit(ctx, op.transactionID)
		if err == nil {
			return outcome{fill: fillPublished, size: size}
		}
	}
	return c.abort(ctx, op, request.Containers, err, commitAttempted, deadline)
}

// A failed source lookup can hide a complete copy that Stage never had a chance to find.
func (c *Controller) requestFailure(ctx context.Context, op *operation, request FillRequest, err error) outcome {
	if op.destinationChecked || len(request.Containers) == 0 && !errors.Is(err, errContentRead) {
		return failedFill(ctx, err)
	}
	found := c.inspectCopy(ctx, op.snapshot.ArtifactUID, request.Containers)
	if found.State != CopyPresent {
		return failedFill(ctx, err)
	}
	// Recovery must verify the expected containers once the API answers.
	if len(request.Containers) == 0 {
		return outcome{fill: fillUncertain}
	}
	return outcome{fill: fillPublished, size: found.Size}
}

// Contact loss takes precedence when both deadlines expire together.
func (c *Controller) checkDeadline(ctx context.Context, op *operation, deadline time.Time) (time.Duration, error) {
	now := c.clock.Now()
	contact := op.contactRemaining(now)
	if contact <= 0 {
		op.cancel(errCacheWithdrawn)
	} else if !now.Before(deadline) {
		op.cancel(context.DeadlineExceeded)
	}
	return min(contact, deadline.Sub(now)), context.Cause(ctx)
}

func failedFill(ctx context.Context, err error) outcome {
	cause := context.Cause(ctx)
	switch {
	case errors.Is(cause, errCacheWithdrawn), errors.Is(cause, errCacheShutdown), errors.Is(cause, context.Canceled):
		return outcome{fill: fillCancelled}
	case errors.Is(cause, context.DeadlineExceeded):
		err = context.DeadlineExceeded
	}
	return outcome{fill: fillFailed, err: cacheSafeFailure(err)}
}

// Only a lost Commit can leave a new publication behind. A conflict can reveal an older copy.
func (c *Controller) abort(ctx context.Context, op *operation, containers []string, err error, commitAttempted bool, deadline time.Time) outcome {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheBrokerCallTimeout)
	defer cancel()
	conflict := errors.Is(err, errCacheConflict)
	if abortErr := c.broker.Abort(abortCtx, op.transactionID); abortErr != nil {
		logCacheBackendFailure(ctx, "Node cache abort failed", abortErr, "contentUID", op.snapshot.ContentUID)
		if commitAttempted || conflict {
			return outcome{fill: fillUncertain, abortFailed: true}
		}
		result := failedFill(ctx, err)
		result.abortFailed = true
		return result
	}

	if !commitAttempted && !conflict {
		sourceFailed := !op.destinationChecked && (errors.Is(err, errCacheStorageRead) || errors.Is(err, errCacheLegacy))
		if ctx.Err() != nil || (!errors.Is(err, errCacheUnavailable) && !sourceFailed) {
			return failedFill(ctx, err)
		}
	}
	found := c.inspectCopy(abortCtx, op.snapshot.ArtifactUID, containers)
	if !commitAttempted && found.State == CopyRemoving {
		found = c.waitForRemoval(ctx, op, containers, deadline)
	}
	switch {
	case found.State == CopyPresent:
		return outcome{fill: fillPublished, size: found.Size}
	case commitAttempted && found.State.unresolved():
		return outcome{fill: fillUncertain}
	case found.State == CopyBlocked || found.State == CopyUnreadable:
		err = errCacheInvalidCopy
	}
	return failedFill(ctx, err)
}

// Only an explicit pending deletion can delay a refused Stage. Keep the original deadline.
func (c *Controller) waitForRemoval(ctx context.Context, op *operation, containers []string, deadline time.Time) finding {
	for {
		left, err := c.checkDeadline(ctx, op, deadline)
		if err != nil {
			return finding{err: err}
		}
		timer := c.clock.NewTimer(min(left, cacheProbeRetryInterval))
		select {
		case <-ctx.Done():
			timer.Stop()
			return finding{err: context.Cause(ctx)}
		case <-timer.C():
		}
		if _, err := c.checkDeadline(ctx, op, deadline); err != nil {
			return finding{err: err}
		}
		found := c.inspectCopy(ctx, op.snapshot.ArtifactUID, containers)
		if found.State != CopyRemoving {
			return found
		}
	}
}

// Use the last acknowledged sizes. Commit never reads the grant from the API.
func (c *Controller) checkCapacity(op *operation, size uint64) error {
	obj := c.view.object.Load()
	if obj == nil || obj.UID != op.cacheUID || !cacheGrantMatches(obj, op.snapshot) {
		op.cancel(errCacheWithdrawn)
		return errCacheWithdrawn
	}
	free, err := cacheFreeBytes(obj, c.maxSize)
	if err != nil {
		return err
	}
	if size > min(free, op.free) {
		return errCacheSizeLimit
	}
	return nil
}

// fillRequest reads the content of the copy and names its artifacts.
func (c *Controller) fillRequest(ctx context.Context, op *operation) (FillRequest, error) {
	request := FillRequest{TransactionID: op.transactionID, ArtifactUID: op.snapshot.ArtifactUID, FreeBytes: op.free}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: op.snapshot.ContentName}, content); err != nil {
		return request, errContentRead
	}
	if string(content.UID) != op.snapshot.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return request, errCacheUnavailable
	}
	artifactUID, containers, err := cacheContentIdentity(content)
	if err != nil || artifactUID != op.snapshot.ArtifactUID {
		return request, errCacheUnavailable
	}
	request.Containers = append([]string(nil), containers...)
	if content.Spec.Storage == nil {
		// Content without a store binding is in the default PVC store.
		if content.Status.Storage != nil || content.IsImported() {
			return request, errCacheUnavailable
		}
		return request, nil
	}
	if err := fillPublications(content, &request); err != nil {
		return request, err
	}
	return request, nil
}

// Match each container to one publication in the order expected by PageBroker.
func fillPublications(content *snapshotv1alpha1.PodSnapshotContent, request *FillRequest) error {
	if content.Status.Storage == nil || content.Spec.Storage.StoreID == "" {
		return errCacheUnavailable
	}
	publications := make(map[string]snapshotv1alpha1.PublishedContainerArtifact)
	for _, published := range content.Status.Storage.Artifacts {
		if _, exists := publications[published.ContainerName]; exists || published.ContainerName == "" || published.ArtifactHandle == "" {
			return errCacheUnavailable
		}
		publications[published.ContainerName] = published
	}
	if len(publications) != len(request.Containers) {
		return errCacheUnavailable
	}
	for _, container := range request.Containers {
		published, ok := publications[container]
		if !ok || coordination.ValidateBinding(content.Spec.Storage.StoreID, request.ArtifactUID, container) != nil {
			return errCacheUnavailable
		}
		request.Publications = append(request.Publications, published)
	}
	request.Binding = content.Spec.Storage.DeepCopy()
	return nil
}
