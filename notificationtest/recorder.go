// Package notificationtest provides explicit recording of prepared notification content.
package notificationtest

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"sync"

	notification "github.com/go-hypercube/hypercube-notification"
)

// RecordedDelivery retains one attempted submission, including scripted failures.
type RecordedDelivery struct {
	// Delivery contains stable correlation metadata.
	Delivery notification.Delivery
	// Payload is independently owned serialized channel content.
	Payload json.RawMessage
	// Error is the scripted submission result.
	Error error
}

// Recorder preserves real preparation while replacing delivery with synchronized recording.
type Recorder struct {
	// channel is borrowed only for preparation.
	channel notification.Channel
	// id is captured at construction.
	id notification.ChannelID
	// mu protects attempts and the script.
	mu sync.Mutex
	// deliveries records every submission attempt.
	deliveries []RecordedDelivery
	// errors contains remaining scripted outcomes.
	errors []error
}

// NewRecorder validates and wraps a real channel without I/O.
func NewRecorder(c notification.Channel) (*Recorder, error) {
	if c == nil || (reflect.ValueOf(c).Kind() == reflect.Pointer && reflect.ValueOf(c).IsNil()) {
		return nil, notification.ErrInvalidOptions
	}
	return &Recorder{channel: c, id: c.ID()}, nil
}

// ID returns the wrapped channel's captured registry ID.
func (r *Recorder) ID() notification.ChannelID { return r.id }

// Prepare calls real preparation without holding recorder locks.
func (r *Recorder) Prepare(ctx context.Context, n notification.Notification, recipient notification.Recipient, d notification.Delivery) (json.RawMessage, error) {
	return r.channel.Prepare(ctx, n, recipient, d)
}

// Deliver records every attempt and consumes at most one scripted outcome.
func (r *Recorder) Deliver(_ context.Context, d notification.Delivery, p json.RawMessage) error {
	p = bytes.Clone(p)
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	if len(r.errors) > 0 {
		err = r.errors[0]
		r.errors = r.errors[1:]
	}
	r.deliveries = append(r.deliveries, RecordedDelivery{Delivery: d, Payload: p, Error: err})
	return err
}

// Deliveries returns independent snapshots in attempt order.
func (r *Recorder) Deliveries() []RecordedDelivery {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := append([]RecordedDelivery(nil), r.deliveries...)
	for i := range out {
		out[i].Payload = bytes.Clone(out[i].Payload)
	}
	return out
}

// SetErrors atomically replaces remaining scripted delivery outcomes.
func (r *Recorder) SetErrors(errs ...error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append([]error(nil), errs...)
}

// Reset releases recorded content and scripted errors atomically.
func (r *Recorder) Reset() { r.mu.Lock(); defer r.mu.Unlock(); r.deliveries = nil; r.errors = nil }

// ValidateQueuedDelivery forwards readiness to the wrapped adapter without recording or rendering.
func (r *Recorder) ValidateQueuedDelivery() error {
	validator, ok := r.channel.(notification.QueueChannelValidator)
	if !ok {
		return notification.ErrInvalidOptions
	}
	return validator.ValidateQueuedDelivery()
}
