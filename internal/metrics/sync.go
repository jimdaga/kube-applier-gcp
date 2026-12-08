// Package metrics owns kube-applier-gcp's own Prometheus metrics. Every metric
// is registered on the component-base legacyregistry, which the existing
// :8081/metrics endpoint already serves, so no new endpoint or port exists.
//
// The package is a leaf: it must never import the module's Firestore database
// layer, so that layer can record metrics here without an import cycle.
package metrics

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"k8s.io/component-base/metrics/legacyregistry"

	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
	"github.com/openshift-online/kube-applier-gcp/pkg/controllers/conditions"
)

// DesireType is the fixed set of desire kinds a reconcile pass can belong to.
type DesireType string

const (
	// DesireTypeApply labels passes of the ApplyDesireController.
	DesireTypeApply DesireType = "apply"
	// DesireTypeDelete labels passes of the DeleteDesireController.
	DesireTypeDelete DesireType = "delete"
	// DesireTypeRead labels passes of the read manager and the per-document
	// ReadDesireKubernetes controllers.
	DesireTypeRead DesireType = "read"
)

// Reason is the fixed set of outcome classes recorded in the reason label.
type Reason string

const (
	// ReasonNoErrors is a plain successful pass.
	ReasonNoErrors = Reason(kubeapplier.ConditionReasonNoErrors)
	// ReasonWaitingForDeletion is a delete pass whose target is still being
	// deleted; nothing is requeued, so the pass counts as a success.
	ReasonWaitingForDeletion = Reason(kubeapplier.ConditionReasonWaitingForDeletion)
	// ReasonSkipped is a pass that had nothing to do.
	ReasonSkipped Reason = "Skipped"
	// ReasonSpecDeleted is a pass that found the spec gone and cleaned up status.
	ReasonSpecDeleted Reason = "SpecDeleted"
	// ReasonKubeAPIError is a reconcile failure that is not a pre-check failure.
	ReasonKubeAPIError = Reason(kubeapplier.ConditionReasonKubeAPIError)
	// ReasonPreCheckFailed is a reconcile failure raised before reaching the
	// kube-apiserver, typically a malformed spec.
	ReasonPreCheckFailed = Reason(kubeapplier.ConditionReasonPreCheckFailed)
	// ReasonStatusWriteFailed is a status-database read or write failure.
	ReasonStatusWriteFailed Reason = "StatusWriteFailed"
	// ReasonSpecFetchFailed is a spec-database read failure other than NotFound.
	ReasonSpecFetchFailed Reason = "SpecFetchFailed"
	// ReasonPanic is a pass that panicked.
	ReasonPanic Reason = "Panic"
)

const (
	// ResultSuccess is the result label for passes that ran as intended.
	ResultSuccess = "success"
	// ResultError is the result label for passes that failed.
	ResultError = "error"
)

// resultOf is the single source of truth deriving the result label from a reason.
var resultOf = map[Reason]string{
	ReasonNoErrors:           ResultSuccess,
	ReasonWaitingForDeletion: ResultSuccess,
	ReasonSkipped:            ResultSuccess,
	ReasonSpecDeleted:        ResultSuccess,
	ReasonKubeAPIError:       ResultError,
	ReasonPreCheckFailed:     ResultError,
	ReasonStatusWriteFailed:  ResultError,
	ReasonSpecFetchFailed:    ResultError,
	ReasonPanic:              ResultError,
}

// validReasons lists the reasons each desire type can emit. Only delete passes
// can be WaitingForDeletion. These 25 combinations are pre-initialized to 0.
var validReasons = map[DesireType][]Reason{
	DesireTypeApply: {
		ReasonNoErrors, ReasonSkipped, ReasonSpecDeleted, ReasonKubeAPIError,
		ReasonPreCheckFailed, ReasonStatusWriteFailed, ReasonSpecFetchFailed, ReasonPanic,
	},
	DesireTypeDelete: {
		ReasonNoErrors, ReasonWaitingForDeletion, ReasonSkipped, ReasonSpecDeleted, ReasonKubeAPIError,
		ReasonPreCheckFailed, ReasonStatusWriteFailed, ReasonSpecFetchFailed, ReasonPanic,
	},
	DesireTypeRead: {
		ReasonNoErrors, ReasonSkipped, ReasonSpecDeleted, ReasonKubeAPIError,
		ReasonPreCheckFailed, ReasonStatusWriteFailed, ReasonSpecFetchFailed, ReasonPanic,
	},
}

var syncTotal = promauto.With(legacyregistry.Registerer()).NewCounterVec(
	prometheus.CounterOpts{
		Name: "kube_applier_sync_total",
		Help: "Desire reconcile passes by desire_type, result and reason. " +
			"One increment per SyncOnce call, including informer resyncs, cooldown passes and rate-limited retries, " +
			"so a failing desire keeps incrementing its error series. " +
			"desire_type=read is the sum of the read manager and the per-document ReadDesireKubernetes passes, " +
			"not a document count, and the two cannot be told apart. " +
			"reason=StatusWriteFailed covers any status-database read or write failure. " +
			"A ReadDesireKubernetes pass ended by context cancellation is not counted. " +
			"A ReadDesireKubernetes child whose informer never syncs never reaches SyncOnce and emits no series, " +
			"so this metric does not cover that failure. " +
			"reason=Panic is only observable when --exit-on-panic=false. " +
			"A status write skipped by an UpdateTime precondition conflict counts as NoErrors.",
	},
	[]string{"desire_type", "result", "reason"},
)

func init() {
	for dt, reasons := range validReasons {
		for _, r := range reasons {
			syncTotal.WithLabelValues(string(dt), resultOf[r], string(r))
		}
	}
}

// SyncOutcome carries the reason a SyncOnce pass ended with. The zero value is
// "unset", which RecordSync resolves from the returned error.
type SyncOutcome struct {
	reason  Reason
	discard bool
}

// Set records the reason for this pass. The last call wins.
func (o *SyncOutcome) Set(r Reason) { o.reason = r }

// Discard marks this pass as not to be counted. It exists only for the case
// where a ReadDesireKubernetesController pass is ended by context cancellation.
func (o *SyncOutcome) Discard() { o.discard = true }

// RecordSync records exactly one kube_applier_sync_total increment for a
// SyncOnce pass. It MUST be registered directly with the defer keyword as the
// first deferred call of SyncOnce and never wrapped in a closure, because
// recover only works when called directly by the deferred function.
//
// A panic is recorded as reason Panic and then re-raised with the same value, so
// utilruntime.HandleCrash and --exit-on-panic behave as before instrumentation.
func RecordSync(desireType DesireType, outcome *SyncOutcome, errp *error) {
	if p := recover(); p != nil {
		syncTotal.WithLabelValues(string(desireType), ResultError, string(ReasonPanic)).Inc()
		panic(p)
	}
	var reason Reason
	if outcome != nil {
		if outcome.discard {
			return
		}
		reason = outcome.reason
	}
	if _, ok := resultOf[reason]; !ok {
		if errp != nil && *errp != nil {
			reason = ReasonKubeAPIError
		} else {
			reason = ReasonNoErrors
		}
	}
	syncTotal.WithLabelValues(string(desireType), resultOf[reason], string(reason)).Inc()
}

// ReasonForError classifies a reconcile error: ReasonPreCheckFailed when it is
// or wraps a *conditions.PreCheckError, ReasonKubeAPIError otherwise. It never
// inspects error text. It agrees with conditions.SetSuccessful by construction,
// because both classify with errors.As.
func ReasonForError(err error) Reason {
	var preCheck *conditions.PreCheckError
	if errors.As(err, &preCheck) {
		return ReasonPreCheckFailed
	}
	return ReasonKubeAPIError
}
