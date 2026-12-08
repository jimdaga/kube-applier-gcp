package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/component-base/metrics/legacyregistry"
)

// Database is the fixed set of Firestore named databases a request can target.
type Database string

const (
	// DatabaseSpecs is the read-only database holding desire specs.
	DatabaseSpecs Database = "specs"
	// DatabaseStatus is the read-write database holding desire status.
	DatabaseStatus Database = "status"
)

// Operation is the fixed set of Firestore operations recorded in the operation label.
type Operation string

const (
	// OperationGet is a single-document read.
	OperationGet Operation = "get"
	// OperationList is a whole-collection read, including informer relists on specs.
	OperationList Operation = "list"
	// OperationWatch is a snapshot-listener open. It is only ever recorded through
	// CountWatchOpen and ObserveWatchOpenLatency.
	OperationWatch Operation = "watch"
	// OperationCreate is a document create on the status database.
	OperationCreate Operation = "create"
	// OperationReplace is a preconditioned document update on the status database.
	OperationReplace Operation = "replace"
	// OperationDelete is a document delete on the status database.
	OperationDelete Operation = "delete"
)

// Collection is the fixed set of Firestore collections a snapshot listener can
// watch. These values duplicate the collection constants in
// internal/database/client.go because this package cannot import that one;
// TestMetricsCollectionConstants pins the equality.
type Collection string

const (
	// CollectionApplyDesires is the applydesires collection.
	CollectionApplyDesires Collection = "applydesires"
	// CollectionDeleteDesires is the deletedesires collection.
	CollectionDeleteDesires Collection = "deletedesires"
	// CollectionReadDesires is the readdesires collection.
	CollectionReadDesires Collection = "readdesires"
)

// validOperations is the single source of truth for the 8 valid
// {operation, database} pairs. It drives pre-initialization and the input guard
// in ObserveFirestore, so an unknown pair can never create a series.
var validOperations = map[Database][]Operation{
	DatabaseSpecs:  {OperationGet, OperationList, OperationWatch},
	DatabaseStatus: {OperationGet, OperationList, OperationCreate, OperationReplace, OperationDelete},
}

// validCollections lists the collections watchStreamErrors accepts.
var validCollections = []Collection{CollectionApplyDesires, CollectionDeleteDesires, CollectionReadDesires}

// firestoreBuckets are the classic-histogram upper bounds in seconds. Six
// buckets from 5 ms to 100 ms at roughly factor-2 resolution cover Firestore's
// typical latency band; 250 ms to 5 s is the degraded-but-responding range; 15 s
// separates slow SDK-internal retries from the 60 s per-call SDK deadline.
var firestoreBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 60}

var firestoreRequests = promauto.With(legacyregistry.Registerer()).NewCounterVec(
	prometheus.CounterOpts{
		Name: "kube_applier_firestore_requests_total",
		Help: "Firestore operations by operation, code and database. " +
			"code is the gRPC status code name of the final outcome after SDK-internal retries, " +
			"recorded as Firestore returned it, so NotFound, FailedPrecondition and AlreadyExists " +
			"are expected during normal operation. " +
			"Errors that are not gRPC statuses and codes outside the 17 standard gRPC codes are reported as Unknown; " +
			"context cancellation and deadlines are Canceled and DeadlineExceeded. " +
			"operation=watch counts snapshot-listener opens, is always code=OK and is not a health signal. " +
			"Encode failures before a call are not counted and decode failures after a successful call count as OK. " +
			"operation=list on database=specs includes informer relists.",
	},
	[]string{"operation", "code", "database"},
)

var firestoreDuration = promauto.With(legacyregistry.Registerer()).NewHistogramVec(
	prometheus.HistogramOpts{
		Name: "kube_applier_firestore_request_duration_seconds",
		Help: "Firestore operation latency by operation and database, including SDK-internal retries. " +
			"For operation=watch it is the time from opening the listener to its first snapshot or first error.",
		Buckets: firestoreBuckets,
	},
	[]string{"operation", "database"},
)

var watchStreamErrors = promauto.With(legacyregistry.Registerer()).NewCounterVec(
	prometheus.CounterOpts{
		Name: "kube_applier_watch_stream_errors_total",
		Help: "Snapshot-listener streams that ended in a non-cancellation error, by collection. " +
			"Each one causes one informer relist and re-watch, so it also counts reconnects. " +
			"Streams ended by context cancellation are not counted. " +
			"Transient errors the Firestore SDK retries internally are not visible here.",
	},
	[]string{"collection"},
)

func init() {
	for db, ops := range validOperations {
		for _, op := range ops {
			firestoreRequests.WithLabelValues(string(op), codes.OK.String(), string(db))
			firestoreDuration.WithLabelValues(string(op), string(db))
		}
	}
	for _, c := range validCollections {
		watchStreamErrors.WithLabelValues(string(c))
	}
}

// codeLabel maps a Firestore call outcome to a member of the closed code label
// vocabulary: the 17 standard gRPC code names, with Unknown as the fixed fallback.
// Error text never reaches a label. codes.Code.String() prints "Code(N)" for
// values above Unauthenticated, which would be an unbounded label, so those and
// an error carrying an OK status map to Unknown.
func codeLabel(err error) string {
	if err == nil {
		return codes.OK.String()
	}
	var c codes.Code
	if s, ok := status.FromError(err); ok {
		c = s.Code()
	} else {
		c = status.FromContextError(err).Code()
	}
	if c == codes.OK || c > codes.Unauthenticated {
		return codes.Unknown.String()
	}
	return c.String()
}

func validPair(db Database, op Operation) bool {
	for _, o := range validOperations[db] {
		if o == op {
			return true
		}
	}
	return false
}

// ObserveFirestore records one Firestore request and its latency. Call it on
// the line right after the Firestore SDK call, with the SDK's own error, after
// any encode step and before any error rewrap; never call it from a deferred
// function over a named result, which would see a rewrapped or decode error.
// It records nothing for OperationWatch (watch is code=OK by construction, see
// CountWatchOpen) or for a {db, op} pair outside the 8 valid pairs, so unknown
// input never creates a series.
func ObserveFirestore(db Database, op Operation, start time.Time, err error) {
	if op == OperationWatch || !validPair(db, op) {
		return
	}
	firestoreRequests.WithLabelValues(string(op), codeLabel(err), string(db)).Inc()
	firestoreDuration.WithLabelValues(string(op), string(db)).Observe(time.Since(start).Seconds())
}

// CountWatchOpen counts one snapshot-listener open on the specs database. It
// only ever increments code=OK: it is a count of (re)opens, not a health signal.
// Call it once per listener open.
func CountWatchOpen() {
	firestoreRequests.WithLabelValues(string(OperationWatch), codes.OK.String(), string(DatabaseSpecs)).Inc()
}

// ObserveWatchOpenLatency records the time from opening a specs snapshot
// listener to its first snapshot or first error.
func ObserveWatchOpenLatency(d time.Duration) {
	firestoreDuration.WithLabelValues(string(OperationWatch), string(DatabaseSpecs)).Observe(d.Seconds())
}

// WatchStreamError counts one snapshot-listener stream that ended in a
// non-cancellation error. A collection outside the three valid ones records
// nothing, so unknown input never creates a series.
func WatchStreamError(c Collection) {
	for _, v := range validCollections {
		if v == c {
			watchStreamErrors.WithLabelValues(string(c)).Inc()
			return
		}
	}
}
