// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func eventTestPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns", UID: "uid-1"}}
}

// newEventClientset returns a fake that names each event from its
// GenerateName, as the API server does. The fake stores the name it is given,
// so without this every event after the first collides with it.
func newEventClientset() *k8sfake.Clientset {
	clientset := k8sfake.NewClientset()
	var created atomic.Int64
	clientset.PrependReactor("create", "events", func(action k8stesting.Action) (bool, runtime.Object, error) {
		event, ok := action.(k8stesting.CreateAction).GetObject().(*corev1.Event)
		if ok && event.Name == "" {
			event.Name = fmt.Sprintf("%s%d", event.GenerateName, created.Add(1))
		}
		return false, nil, nil
	})
	return clientset
}

// runningEventWriter returns a writer whose worker is running, as
// [NodeController.Run] leaves it in the agent.
func runningEventWriter(t *testing.T, clientset kubernetes.Interface) *eventWriter {
	t.Helper()
	writer := newEventWriter(clientset)
	writer.Start()
	t.Cleanup(writer.Stop)
	return writer
}

// blockingEvents makes every event write wait for the returned release, so a
// test can hold the worker on one event. The returned channel closes once a
// write is waiting, which is when the worker is known to be held.
func blockingEvents(clientset *k8sfake.Clientset) (held <-chan struct{}, release func()) {
	blocked := make(chan struct{})
	writing := make(chan struct{})
	entered := sync.OnceFunc(func() { close(writing) })
	clientset.PrependReactor("create", "events",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			entered()
			<-blocked
			return false, nil, nil
		})
	return writing, sync.OnceFunc(func() { close(blocked) })
}

func eventsWithReason(t *testing.T, clientset kubernetes.Interface, reason string) []corev1.Event {
	t.Helper()
	events, err := clientset.CoreV1().Events("ns").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	var found []corev1.Event
	for _, event := range events.Items {
		if event.Reason == reason {
			found = append(found, event)
		}
	}
	return found
}

func TestNormalEventDoesNotWaitForTheAPIServer(t *testing.T) {
	original := eventWriteTimeout
	t.Cleanup(func() { eventWriteTimeout = original })
	eventWriteTimeout = 300 * time.Millisecond

	// Answers later than every window this test allows, so only the bound on
	// the write ends a Warning. It gives up on its own so the server can close.
	const stall = 5 * time.Second
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(stall):
		}
	}))
	t.Cleanup(server.Close)
	clientset, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)

	writer := runningEventWriter(t, clientset)

	returned := make(chan struct{})
	go func() {
		defer close(returned)
		emitPodEvent(context.Background(), clientset, writer, logr.Discard(), eventTestPod(),
			snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")
	}()
	select {
	case <-returned:
	case <-time.After(eventWriteTimeout / 2):
		t.Fatal("a Normal event waited for the API server; the restore pays for it")
	}

	// The same stall still reaches a Warning: it explains a failure the user is
	// about to see, so it is not worth losing to a queue.
	warned := make(chan struct{})
	go func() {
		defer close(warned)
		emitPodEvent(context.Background(), clientset, writer, logr.Discard(), eventTestPod(),
			snapshotEventComponent, corev1.EventTypeWarning, "RestoreFailed", "message")
	}()
	select {
	case <-warned:
		t.Fatal("a Warning returned before the write could have; it was not written in place")
	case <-time.After(eventWriteTimeout / 2):
	}
	select {
	case <-warned:
	case <-time.After(stall):
		t.Fatal("a Warning outlived the bound on its write")
	}
}

func TestQueuedNormalEventIsWrittenUnchanged(t *testing.T) {
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)

	emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "Restore requested from PodSnapshot s")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, writer.Drain(ctx))

	written := eventsWithReason(t, clientset, "RestoreRequested")
	require.Len(t, written, 1)
	assert.Equal(t, corev1.EventTypeNormal, written[0].Type)
	assert.Equal(t, "Restore requested from PodSnapshot s", written[0].Message)
	assert.Equal(t, "p", written[0].InvolvedObject.Name)
	assert.Equal(t, snapshotEventComponent, written[0].ReportingController)
}

func TestQueuedEventKeepsTheTimeOfWhatHappened(t *testing.T) {
	clientset := newEventClientset()
	held, release := blockingEvents(clientset)
	writer := runningEventWriter(t, clientset)

	// Hold the worker on an event of its own, so the measured one can only be
	// written after it waited in the queue.
	emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "HoldingTheWorker", "message")
	<-held

	before := time.Now()
	emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")
	queued := time.Now()

	// The queue holds the event while the restore it measures goes on.
	time.Sleep(50 * time.Millisecond)
	release()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, writer.Drain(ctx))

	written := eventsWithReason(t, clientset, "RestoreRequested")
	require.Len(t, written, 1)
	// Benchmarks and the e2e time a restore from this event, so it has to say
	// when the restore started, not when its write landed.
	assert.False(t, written[0].EventTime.Time.Before(before), "event timed before it happened")
	assert.False(t, written[0].EventTime.Time.After(queued), "event timed at its write, not at what it records")
}

func TestEventsAreWrittenInPlaceWithoutTheWorker(t *testing.T) {
	clientset := newEventClientset()
	// Built but never run, as in a test that does not run the controller.
	writer := newEventWriter(clientset)

	emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), 1,
		"an event is written in place until the worker runs")
	assert.Zero(t, writer.pending.Load())
}

func TestANilWriterWritesInPlace(t *testing.T) {
	clientset := newEventClientset()

	emitPodEvent(context.Background(), clientset, nil, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), 1)
}

func TestAFullQueueWritesOnTheCallersPath(t *testing.T) {
	clientset := newEventClientset()
	// Queueing without a worker, so nothing leaves the queue and it fills on
	// the event that does not fit.
	writer := newEventWriter(clientset)
	writer.running = true
	t.Cleanup(writer.Stop)

	for range maxWaitingEvents {
		emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
			snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "queued")
	}
	require.Equal(t, int32(maxWaitingEvents), writer.pending.Load(), "the queue did not fill")
	require.Empty(t, eventsWithReason(t, clientset, "RestoreRequested"), "a queued event was written")

	// Saturation is the condition the writes are already in, so the next event
	// is written rather than dropped — and says so.
	var saturation strings.Builder
	log := funcr.New(func(_, args string) { saturation.WriteString(args) }, funcr.Options{})
	emitPodEvent(context.Background(), clientset, writer, log, eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreSucceeded", "written in place")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreSucceeded"), 1, "the event was lost to a full queue")
	assert.Contains(t, saturation.String(), "already wait to be written",
		"a full queue has to be visible in the log")
	assert.Equal(t, int32(maxWaitingEvents), writer.pending.Load(), "the event that did not fit is still counted")
}

func TestDrainEndsWithItsContext(t *testing.T) {
	clientset := newEventClientset()
	_, release := blockingEvents(clientset)
	t.Cleanup(release)
	writer := runningEventWriter(t, clientset)

	emitPodEvent(context.Background(), clientset, writer, testr.New(t), eventTestPod(),
		snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	assert.Error(t, writer.Drain(ctx), "a drain that cannot finish must end with its deadline")
}

func TestConcurrentEmitsAreAllWritten(t *testing.T) {
	const (
		emitters = 8
		each     = 16
	)
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)

	var wg sync.WaitGroup
	for range emitters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				emitPodEvent(context.Background(), clientset, writer, logr.Discard(), eventTestPod(),
					snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")
				emitPodEvent(context.Background(), clientset, writer, logr.Discard(), eventTestPod(),
					snapshotEventComponent, corev1.EventTypeWarning, "RestoreFailed", "message")
			}
		}()
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, writer.Drain(ctx))

	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), emitters*each)
	assert.Len(t, eventsWithReason(t, clientset, "RestoreFailed"), emitters*each)
	assert.Zero(t, writer.pending.Load())
}

// TestDrainEventsWritesEveryAcceptedEvent covers the shutdown gap: a restore
// still emitting as the agent stops loses no event, whether the queue took it
// or the caller wrote it after Stop closed the queue.
func TestDrainEventsWritesEveryAcceptedEvent(t *testing.T) {
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)
	controller := &NodeController{clientset: clientset, events: writer, log: testr.New(t)}

	var emitted atomic.Int64
	var emitters sync.WaitGroup
	stop := make(chan struct{})
	for range 2 {
		emitters.Add(1)
		go func() {
			defer emitters.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				emitPodEvent(context.Background(), clientset, writer, logr.Discard(), eventTestPod(),
					snapshotEventComponent, corev1.EventTypeNormal, "RestoreRequested", "message")
				emitted.Add(1)
			}
		}()
	}

	// Long enough that the emitters are running when the drain starts, so it
	// stops the queue under them rather than finding it idle.
	time.Sleep(100 * time.Millisecond)
	controller.drainEvents(context.Background(), time.Now().Add(30*time.Second))
	close(stop)
	emitters.Wait()

	assert.Zero(t, writer.pending.Load(), "an event was accepted and never written")
	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), int(emitted.Load()))
}
