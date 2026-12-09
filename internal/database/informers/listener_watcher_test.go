package informers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics/metricstest"
)

// --- Watcher Seam Tests ---

const waitTimeout = 10 * time.Second

// iterStep is one scripted result of fakeIterator.Next.
type iterStep struct {
	delay         time.Duration
	snap          *firestore.QuerySnapshot
	err           error
	waitForCancel bool // block until the stream context ends, then return err (or the context error when err is nil)
}

// fakeIterator is a scripted snapshotIterator. When the script is exhausted,
// Next blocks until the stream context ends and returns the context error.
type fakeIterator struct {
	steps      []iterStep
	ctx        context.Context
	next       int
	nextCalled chan struct{}
	stops      atomic.Int32
}

func newFakeIterator(steps ...iterStep) *fakeIterator {
	return &fakeIterator{steps: steps, nextCalled: make(chan struct{}, 64)}
}

func (f *fakeIterator) Next() (*firestore.QuerySnapshot, error) {
	select {
	case f.nextCalled <- struct{}{}:
	default:
	}
	if f.next >= len(f.steps) {
		<-f.ctx.Done()
		return nil, f.ctx.Err()
	}
	st := f.steps[f.next]
	f.next++
	if st.waitForCancel {
		<-f.ctx.Done()
		if st.err != nil {
			return nil, st.err
		}
		return nil, f.ctx.Err()
	}
	if st.delay > 0 {
		select {
		case <-time.After(st.delay):
		case <-f.ctx.Done():
			return nil, f.ctx.Err()
		}
	}
	if st.err != nil {
		return nil, st.err
	}
	return st.snap, nil
}

func (f *fakeIterator) Stop() { f.stops.Add(1) }

// waitNextCalls blocks until Next has been entered n times.
func (f *fakeIterator) waitNextCalls(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-f.nextCalled:
		case <-time.After(waitTimeout):
			t.Fatalf("timed out waiting for Next call %d of %d", i+1, n)
		}
	}
}

func failConvert(t *testing.T) func(*firestore.DocumentSnapshot) (runtime.Object, error) {
	return func(*firestore.DocumentSnapshot) (runtime.Object, error) {
		t.Errorf("convertFn reached for a snapshot without changes")
		return nil, errors.New("unexpected")
	}
}

// startWatcher drives newFirestoreWatcher over it.
func startWatcher(t *testing.T, coll metrics.Collection, it *fakeIterator) *firestoreWatcher {
	t.Helper()
	open := func(ctx context.Context) snapshotIterator {
		it.ctx = ctx
		return it
	}
	return newFirestoreWatcher(context.Background(), coll, open, failConvert(t))
}

// drain reads the result channel until it closes and returns every event.
func drain(t *testing.T, w *firestoreWatcher) []watch.Event {
	t.Helper()
	var events []watch.Event
	timeout := time.After(waitTimeout)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return events
			}
			events = append(events, ev)
		case <-timeout:
			t.Fatalf("timed out waiting for the result channel to close")
		}
	}
}

func assertGoneEvent(t *testing.T, events []watch.Event) {
	t.Helper()
	if len(events) != 1 {
		t.Fatalf("got %d events, want exactly 1 watch.Error", len(events))
	}
	if events[0].Type != watch.Error {
		t.Fatalf("event type = %v, want %v", events[0].Type, watch.Error)
	}
	st, ok := events[0].Object.(*metav1.Status)
	if !ok {
		t.Fatalf("event object = %T, want *metav1.Status", events[0].Object)
	}
	if st.Code != 410 {
		t.Fatalf("status code = %d, want 410", st.Code)
	}
}

var (
	watchOpenKey    = metricstest.Key("operation", "watch", "code", "OK", "database", "specs")
	watchLatencyKey = metricstest.Key("operation", "watch", "database", "specs")
)

func bucketDelta(before, after familySnapshots, key string, le float64) int64 {
	return int64(after.hist[key].Buckets[le]) - int64(before.hist[key].Buckets[le])
}

func assertNoStreamErrors(t *testing.T, before, after familySnapshots) {
	t.Helper()
	metricstest.AssertCounterDelta(t, before.streamErrors, after.streamErrors, map[string]float64{})
}

func TestWatcher_OpenCounted(t *testing.T) {
	before := snapshotFamilies(t)

	its := []*fakeIterator{newFakeIterator(), newFakeIterator()}
	ws := []*firestoreWatcher{
		startWatcher(t, metrics.CollectionApplyDesires, its[0]),
		startWatcher(t, metrics.CollectionDeleteDesires, its[1]),
	}
	for _, it := range its {
		it.waitNextCalls(t, 1)
	}
	for _, w := range ws {
		w.Stop()
		drain(t, w)
	}
	after := snapshotFamilies(t)

	metricstest.AssertCounterDelta(t, before.requests, after.requests, map[string]float64{watchOpenKey: 2})
	if got := histDelta(before, after, watchLatencyKey); got != 0 {
		t.Fatalf("watch histogram count delta = %d, want 0 (both streams ended by cancellation)", got)
	}
	assertNoStreamErrors(t, before, after)
}

func TestWatcher_FirstSnapshotLatency(t *testing.T) {
	before := snapshotFamilies(t)

	it := newFakeIterator(
		iterStep{delay: 120 * time.Millisecond, snap: &firestore.QuerySnapshot{}},
		iterStep{snap: &firestore.QuerySnapshot{}},
	)
	w := startWatcher(t, metrics.CollectionApplyDesires, it)
	it.waitNextCalls(t, 3) // first, second, and the blocked third
	w.Stop()
	drain(t, w)
	after := snapshotFamilies(t)

	if got := histDelta(before, after, watchLatencyKey); got != 1 {
		t.Fatalf("watch histogram count delta = %d, want exactly 1 (later snapshots add no samples)", got)
	}
	// Only a lower bound is asserted: an upper bound on a wall-clock delay is
	// flaky when scheduling adds time, and the sample-count check above already
	// proves the latency was observed.
	if got := bucketDelta(before, after, watchLatencyKey, 0.1); got != 0 {
		t.Fatalf("le=0.1 delta = %d, want 0 (first snapshot took at least 120 ms)", got)
	}
	assertNoStreamErrors(t, before, after)
}

func TestWatcher_StreamError(t *testing.T) {
	for _, coll := range []metrics.Collection{
		metrics.CollectionApplyDesires,
		metrics.CollectionDeleteDesires,
		metrics.CollectionReadDesires,
	} {
		t.Run(string(coll), func(t *testing.T) {
			before := snapshotFamilies(t)

			it := newFakeIterator(iterStep{err: status.Error(codes.PermissionDenied, "x")})
			w := startWatcher(t, coll, it)
			events := drain(t, w)
			w.Stop()
			after := snapshotFamilies(t)

			assertGoneEvent(t, events)
			metricstest.AssertCounterDelta(t, before.streamErrors, after.streamErrors, map[string]float64{
				metricstest.Key("collection", string(coll)): 1,
			})
			if got := histDelta(before, after, watchLatencyKey); got != 1 {
				t.Fatalf("watch histogram count delta = %d, want 1", got)
			}
		})
	}
}

func TestWatcher_StreamErrorAfterSnapshot(t *testing.T) {
	before := snapshotFamilies(t)

	it := newFakeIterator(
		iterStep{snap: &firestore.QuerySnapshot{}},
		iterStep{err: status.Error(codes.PermissionDenied, "x")},
	)
	w := startWatcher(t, metrics.CollectionReadDesires, it)
	events := drain(t, w)
	w.Stop()
	after := snapshotFamilies(t)

	assertGoneEvent(t, events)
	metricstest.AssertCounterDelta(t, before.streamErrors, after.streamErrors, map[string]float64{
		metricstest.Key("collection", "readdesires"): 1,
	})
	if got := histDelta(before, after, watchLatencyKey); got != 1 {
		t.Fatalf("watch histogram count delta = %d, want exactly 1 (from the snapshot, none for the later error)", got)
	}
}

func TestWatcher_Cancel(t *testing.T) {
	before := snapshotFamilies(t)

	it := newFakeIterator(iterStep{waitForCancel: true})
	w := startWatcher(t, metrics.CollectionApplyDesires, it)
	it.waitNextCalls(t, 1)
	w.Stop()
	events := drain(t, w)
	after := snapshotFamilies(t)

	if len(events) != 0 {
		t.Fatalf("got %d events after cancellation, want none", len(events))
	}
	assertNoStreamErrors(t, before, after)
	if got := histDelta(before, after, watchLatencyKey); got != 0 {
		t.Fatalf("watch histogram count delta = %d, want 0 on cancellation", got)
	}
}

func TestWatcher_CancelRacingError(t *testing.T) {
	before := snapshotFamilies(t)

	// The iterator returns a non-context error only after the context ended, as a
	// gRPC stream torn down by cancellation can: the ctx.Err() check must win.
	it := newFakeIterator(iterStep{waitForCancel: true, err: status.Error(codes.PermissionDenied, "x")})
	w := startWatcher(t, metrics.CollectionApplyDesires, it)
	it.waitNextCalls(t, 1)
	w.Stop()
	drain(t, w)
	after := snapshotFamilies(t)

	assertNoStreamErrors(t, before, after)
	if got := histDelta(before, after, watchLatencyKey); got != 0 {
		t.Fatalf("watch histogram count delta = %d, want 0 (error after cancellation is not counted)", got)
	}
}

func TestWatcher_PlainErrorIsStreamError(t *testing.T) {
	before := snapshotFamilies(t)

	// Stands in for the SDK's iterator.Done on a server close: any
	// non-cancellation error counts.
	it := newFakeIterator(iterStep{err: errors.New("stream closed")})
	w := startWatcher(t, metrics.CollectionDeleteDesires, it)
	events := drain(t, w)
	w.Stop()
	after := snapshotFamilies(t)

	assertGoneEvent(t, events)
	metricstest.AssertCounterDelta(t, before.streamErrors, after.streamErrors, map[string]float64{
		metricstest.Key("collection", "deletedesires"): 1,
	})
}

func TestWatcher_StopsIterator(t *testing.T) {
	t.Run("error path", func(t *testing.T) {
		it := newFakeIterator(iterStep{err: status.Error(codes.PermissionDenied, "x")})
		w := startWatcher(t, metrics.CollectionApplyDesires, it)
		drain(t, w)
		w.Stop()
		if got := it.stops.Load(); got != 1 {
			t.Fatalf("iterator Stop calls = %d, want exactly 1", got)
		}
	})
	t.Run("cancellation path", func(t *testing.T) {
		it := newFakeIterator(iterStep{waitForCancel: true})
		w := startWatcher(t, metrics.CollectionApplyDesires, it)
		it.waitNextCalls(t, 1)
		w.Stop()
		drain(t, w)
		if got := it.stops.Load(); got != 1 {
			t.Fatalf("iterator Stop calls = %d, want exactly 1", got)
		}
	})
}
