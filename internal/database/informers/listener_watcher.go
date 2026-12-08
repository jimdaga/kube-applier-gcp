package informers

import (
	"context"
	"net/http"
	"time"

	"cloud.google.com/go/firestore"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
)

// snapshotIterator is the part of *firestore.QuerySnapshotIterator the watcher
// uses. It exists so the error and cancellation paths can be unit-tested
// without a Firestore server.
type snapshotIterator interface {
	Next() (*firestore.QuerySnapshot, error)
	Stop()
}

// snapshotSource opens a snapshot listener bound to ctx.
type snapshotSource func(ctx context.Context) snapshotIterator

type firestoreWatcher struct {
	resultCh chan watch.Event
	done     chan struct{}
	cancel   context.CancelFunc
}

// newFirestoreWatcher starts a watcher over the stream that open returns. The
// listener open is counted once, synchronously, however the stream later ends.
// collection is the typed metrics label for stream errors; it is never derived
// from the Firestore collection reference.
func newFirestoreWatcher(
	ctx context.Context,
	collection metrics.Collection,
	open snapshotSource,
	convertFn func(*firestore.DocumentSnapshot) (runtime.Object, error),
) *firestoreWatcher {
	ctx, cancel := context.WithCancel(ctx)
	w := &firestoreWatcher{
		resultCh: make(chan watch.Event, 100),
		done:     make(chan struct{}),
		cancel:   cancel,
	}
	metrics.CountWatchOpen()
	go w.run(ctx, collection, open, convertFn)
	return w
}

func (w *firestoreWatcher) run(
	ctx context.Context,
	collection metrics.Collection,
	open snapshotSource,
	convertFn func(*firestore.DocumentSnapshot) (runtime.Object, error),
) {
	defer close(w.done)
	defer close(w.resultCh)

	start := time.Now()
	snapIter := open(ctx)
	defer snapIter.Stop()

	// firstResultSeen makes the open-latency histogram receive exactly one
	// sample per stream: the first snapshot, or the first error if that comes first.
	firstResultSeen := false

	for {
		snap, err := snapIter.Next()
		if err != nil {
			// A cancelled stream (Stop, informer shutdown, leadership loss) is
			// normal and must look neither like a stream error nor a latency sample.
			if ctx.Err() != nil {
				return
			}
			if !firstResultSeen {
				metrics.ObserveWatchOpenLatency(time.Since(start))
			}
			// Count before sendError: sendError can lose its select to ctx.Done,
			// and the stream error must still be recorded. run returns after the
			// first error, so one stream counts at most once.
			metrics.WatchStreamError(collection)
			w.sendError(ctx, err)
			return
		}
		if !firstResultSeen {
			metrics.ObserveWatchOpenLatency(time.Since(start))
			firstResultSeen = true
		}
		for _, change := range snap.Changes {
			obj, err := convertFn(change.Doc)
			if err != nil {
				continue
			}
			var eventType watch.EventType
			switch change.Kind {
			case firestore.DocumentAdded:
				eventType = watch.Added
			case firestore.DocumentModified:
				eventType = watch.Modified
			case firestore.DocumentRemoved:
				eventType = watch.Deleted
			}
			select {
			case w.resultCh <- watch.Event{Type: eventType, Object: obj}:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *firestoreWatcher) sendError(ctx context.Context, err error) {
	event := watch.Event{
		Type: watch.Error,
		Object: &metav1.Status{
			Status:  metav1.StatusFailure,
			Code:    http.StatusGone,
			Reason:  metav1.StatusReasonExpired,
			Message: err.Error(),
		},
	}
	select {
	case w.resultCh <- event:
	case <-ctx.Done():
	}
}

func (w *firestoreWatcher) Stop() {
	w.cancel()
}

func (w *firestoreWatcher) ResultChan() <-chan watch.Event {
	return w.resultCh
}
