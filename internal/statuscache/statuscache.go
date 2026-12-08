// Package statuscache observes the status documents the controllers already
// read and write and keeps a small summary of each, so the desire metrics can
// join status with the spec informer caches without reading Firestore.
//
// It is a decorator over database.ResourceCRUD: it never reads on its own, it
// returns every inner result and error unchanged, and it keeps only an observed
// time and a classified state per document, never the document body.
package statuscache

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift-online/kube-applier-gcp/internal/database"
	"github.com/openshift-online/kube-applier-gcp/internal/metrics"
	"github.com/openshift-online/kube-applier-gcp/pkg/api/kubeapplier"
)

// statusDesire constrains a desire type to a pointer with Firestore metadata.
type statusDesire[T any] interface {
	*T
	database.FirestoreMetadataAccessor
}

// entry is what the cache keeps per status document.
type entry struct {
	summary          metrics.StatusSummary
	statusUpdateTime time.Time
}

// CRUD decorates a status database.ResourceCRUD, recording a summary of every
// status document it sees, and implements metrics.StatusSource over them.
type CRUD[T any, PT statusDesire[T]] struct {
	inner      database.ResourceCRUD[T]
	desireType metrics.DesireType
	statusOf   func(*T) ([]metav1.Condition, time.Time)

	mu      sync.RWMutex
	entries map[string]entry
	seeded  atomic.Bool
}

var _ database.ResourceCRUD[kubeapplier.ApplyDesire] = (*CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire])(nil)
var _ database.ResourceCRUD[kubeapplier.DeleteDesire] = (*CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire])(nil)
var _ database.ResourceCRUD[kubeapplier.ReadDesire] = (*CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire])(nil)
var _ metrics.StatusSource = (*CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire])(nil)

// NewCRUD wraps inner. statusOf extracts the conditions and the observed spec
// update time from a status document.
func NewCRUD[T any, PT statusDesire[T]](
	inner database.ResourceCRUD[T],
	desireType metrics.DesireType,
	statusOf func(*T) ([]metav1.Condition, time.Time),
) *CRUD[T, PT] {
	return &CRUD[T, PT]{
		inner:      inner,
		desireType: desireType,
		statusOf:   statusOf,
		entries:    map[string]entry{},
	}
}

// upsert records obj's summary unless a newer status document is already
// stored, so a slow older Get cannot overwrite a newer Replace.
func (c *CRUD[T, PT]) upsert(obj *T) {
	if obj == nil {
		return
	}
	id := PT(obj).GetDocumentID()
	if id == "" {
		return
	}
	updated := PT(obj).GetUpdateTime()
	conds, observed := c.statusOf(obj)
	state, _ := metrics.ClassifyDesire(c.desireType, conds)

	c.mu.Lock()
	defer c.mu.Unlock()
	if prev, ok := c.entries[id]; ok && updated.Before(prev.statusUpdateTime) {
		return
	}
	c.entries[id] = entry{
		summary:          metrics.StatusSummary{ObservedDesireUpdateTime: observed, State: state},
		statusUpdateTime: updated,
	}
}

func (c *CRUD[T, PT]) remove(documentID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, documentID)
}

// Get implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Get(ctx context.Context, documentID string) (*T, error) {
	obj, err := c.inner.Get(ctx, documentID)
	switch {
	case err == nil:
		c.upsert(obj)
	case database.IsNotFoundError(err):
		c.remove(documentID)
	}
	return obj, err
}

// List implements database.ResourceCRUD. A successful List seeds the cache; it
// never prunes, because pruning would race with concurrent writes.
func (c *CRUD[T, PT]) List(ctx context.Context) ([]*T, error) {
	items, err := c.inner.List(ctx)
	if err != nil {
		return items, err
	}
	for _, item := range items {
		c.upsert(item)
	}
	c.seeded.Store(true)
	return items, nil
}

// Create implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Create(ctx context.Context, obj *T) (*T, error) {
	created, err := c.inner.Create(ctx, obj)
	if err == nil {
		c.upsert(created)
	}
	return created, err
}

// Replace implements database.ResourceCRUD. A failed Replace, including a
// precondition failure, leaves the cache unchanged.
func (c *CRUD[T, PT]) Replace(ctx context.Context, obj *T) (*T, error) {
	replaced, err := c.inner.Replace(ctx, obj)
	if err == nil {
		c.upsert(replaced)
	}
	return replaced, err
}

// Delete implements database.ResourceCRUD.
func (c *CRUD[T, PT]) Delete(ctx context.Context, documentID string) error {
	err := c.inner.Delete(ctx, documentID)
	if err == nil || database.IsNotFoundError(err) {
		c.remove(documentID)
	}
	return err
}

// Lookup implements metrics.StatusSource. It returns a copy of the summary.
func (c *CRUD[T, PT]) Lookup(documentID string) (metrics.StatusSummary, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[documentID]
	return e.summary, ok
}

// Seeded implements metrics.StatusSource.
func (c *CRUD[T, PT]) Seeded() bool {
	return c.seeded.Load()
}

// Client wraps a database.KubeApplierDBClient so its three status CRUDs are
// observed. Spec readers and Close pass through unchanged.
type Client struct {
	database.KubeApplierDBClient

	apply  *CRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire]
	delete *CRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire]
	read   *CRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire]
}

var _ database.KubeApplierDBClient = (*Client)(nil)

// NewClient wraps inner, building one observing CRUD per desire kind.
func NewClient(inner database.KubeApplierDBClient) *Client {
	return &Client{
		KubeApplierDBClient: inner,
		apply: NewCRUD[kubeapplier.ApplyDesire, *kubeapplier.ApplyDesire](
			inner.ApplyDesireStatus(), metrics.DesireTypeApply,
			func(d *kubeapplier.ApplyDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
		delete: NewCRUD[kubeapplier.DeleteDesire, *kubeapplier.DeleteDesire](
			inner.DeleteDesireStatus(), metrics.DesireTypeDelete,
			func(d *kubeapplier.DeleteDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
		read: NewCRUD[kubeapplier.ReadDesire, *kubeapplier.ReadDesire](
			inner.ReadDesireStatus(), metrics.DesireTypeRead,
			func(d *kubeapplier.ReadDesire) ([]metav1.Condition, time.Time) {
				return d.Status.Conditions, d.Status.ObservedDesireUpdateTime
			}),
	}
}

// ApplyDesireStatus returns the observed ApplyDesire status CRUD.
func (c *Client) ApplyDesireStatus() database.ResourceCRUD[kubeapplier.ApplyDesire] {
	return c.apply
}

// DeleteDesireStatus returns the observed DeleteDesire status CRUD.
func (c *Client) DeleteDesireStatus() database.ResourceCRUD[kubeapplier.DeleteDesire] {
	return c.delete
}

// ReadDesireStatus returns the observed ReadDesire status CRUD.
func (c *Client) ReadDesireStatus() database.ResourceCRUD[kubeapplier.ReadDesire] {
	return c.read
}

// StatusSource returns the status source of desire type t, or a source that is
// never seeded for any other value.
func (c *Client) StatusSource(t metrics.DesireType) metrics.StatusSource {
	switch t {
	case metrics.DesireTypeApply:
		return c.apply
	case metrics.DesireTypeDelete:
		return c.delete
	case metrics.DesireTypeRead:
		return c.read
	}
	return neverSeeded{}
}

// neverSeeded is the status source of an unknown desire type.
type neverSeeded struct{}

func (neverSeeded) Lookup(string) (metrics.StatusSummary, bool) {
	return metrics.StatusSummary{}, false
}
func (neverSeeded) Seeded() bool { return false }
