// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
)

// maxWaitingEvents is how many events can wait for their write. It is more
// than a restore produces, so a queue this long means the Event API is not
// answering rather than that this node is busy.
const maxWaitingEvents = 64

// eventQueueDrainInterval is how often Drain rechecks that the queue is empty.
const eventQueueDrainInterval = 50 * time.Millisecond

// eventWriter writes events off the path that produced them. The caller
// chooses what to hand it; [emitQueuedPodEvent] says which events those are.
//
// eventWriteTimeout bounds every write, but ten seconds spent on an Event API
// that is not answering is still ten seconds a restored Pod does not serve.
type eventWriter struct {
	clientset kubernetes.Interface
	waiting   chan waitingEvent
	// running guards the queue: nothing is queued before Start or after Stop,
	// so a caller without a worker — every test that does not run the
	// controller — writes its events in place and sees them when it returns.
	// The lock is what keeps a send off a channel Stop has closed.
	mu      sync.RWMutex
	running bool
	// pending counts the events Drain waits for: those queued and not yet
	// written.
	pending atomic.Int32
}

type waitingEvent struct {
	log   logr.Logger
	event *corev1.Event
}

func newEventWriter(clientset kubernetes.Interface) *eventWriter {
	return &eventWriter{clientset: clientset, waiting: make(chan waitingEvent, maxWaitingEvents)}
}

// Start takes over the writing of the events it is handed, until Stop.
func (e *eventWriter) Start() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.running {
		return
	}
	e.running = true
	go e.run()
}

// Stop hands the writing back to the callers. The worker still writes what is
// already queued, so Drain after it to know those writes happened.
func (e *eventWriter) Stop() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.running {
		return
	}
	e.running = false
	close(e.waiting)
}

// run writes the queued events, one at a time, until Stop. The write outlives
// the context of the caller that queued it: a restore that has ended, or a Pod
// that is gone, still has its event.
func (e *eventWriter) run() {
	for queued := range e.waiting {
		writePodEvent(context.Background(), e.clientset, queued.log, queued.event)
		e.pending.Add(-1)
	}
}

// Drain waits until every queued event is written, or until ctx ends.
func (e *eventWriter) Drain(ctx context.Context) error {
	return wait.PollUntilContextCancel(ctx, eventQueueDrainInterval, true, func(context.Context) (bool, error) {
		return e.pending.Load() == 0, nil
	})
}

// queue takes the event if there is room for it. A full queue means the writes
// themselves are not completing, so the caller writes this one: that costs what
// it costs today, which beats dropping an event someone is waiting to see.
func (e *eventWriter) queue(log logr.Logger, event *corev1.Event) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.running {
		return false
	}
	e.pending.Add(1)
	select {
	case e.waiting <- waitingEvent{log: log, event: event}:
		return true
	default:
		// TODO: count this in the agent's metrics once it has them, so a node
		// whose Event API is behind shows up without reading its logs.
		e.pending.Add(-1)
		log.Info("Warning: event written on the path that produced it",
			"reason", fmt.Sprintf("%d events already wait to be written", maxWaitingEvents),
			"event_reason", event.Reason)
		return false
	}
}

// emitPodEvent records an event about pod. A Normal event goes to events, so
// the restore or capture that produced it does not wait for the write. A
// Warning explains a failure the user is about to see, and is written in place
// so it cannot be lost: the caller carries its cost. A nil events, which is
// every caller that runs without [NodeController.QueueEvents], writes both in
// place.
func emitPodEvent(
	ctx context.Context, clientset kubernetes.Interface, events *eventWriter, log logr.Logger,
	pod *corev1.Pod, component, eventType, reason, message string,
) {
	event := newPodEvent(pod, component, eventType, reason, message)
	if eventType == corev1.EventTypeNormal && events != nil && events.queue(log, event) {
		return
	}
	writePodEvent(ctx, clientset, log, event)
}

// drainEvents gives the events queued by the restores that ended at shutdown
// time their write. A terminal event, RestoreSucceeded most of all, is queued
// as the agent stops.
func (w *NodeController) drainEvents(ctx context.Context, deadline time.Time) {
	drainCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	// Stop first, so the drain waits on a count that only falls. Draining
	// while the queue still accepts would wait for a quiet moment the restores
	// still ending need not give it. An event emitted after Stop is written by
	// the caller, which is slower but loses nothing.
	w.events.Stop()
	if err := w.events.Drain(drainCtx); err != nil {
		w.log.Error(err, "Stopping before every queued event was written")
	}
}
