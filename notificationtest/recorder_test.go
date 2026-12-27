package notificationtest

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	notification "github.com/go-hypercube/hypercube-notification"
)

// fakeChannel supplies stateless real preparation for recorder tests.
type fakeChannel struct{}

// ID identifies the test channel.
func (fakeChannel) ID() notification.ChannelID { return "fake" }

// Prepare builds independent fixture JSON.
func (fakeChannel) Prepare(context.Context, notification.Notification, notification.Recipient, notification.Delivery) (json.RawMessage, error) {
	return json.RawMessage(`{"version":1}`), nil
}

// Deliver must never be used by a recorder.
func (fakeChannel) Deliver(context.Context, notification.Delivery, json.RawMessage) error {
	panic("real delivery")
}

// TestRecorderScriptAndCopies verifies failed attempts and payload ownership.
func TestRecorderScriptAndCopies(t *testing.T) {
	r, err := NewRecorder(fakeChannel{})
	if err != nil {
		t.Fatal(err)
	}
	script := errors.New("fixture")
	r.SetErrors(script, nil)
	p := json.RawMessage(`{"version":1}`)
	if err := r.Deliver(t.Context(), notification.Delivery{}, p); !errors.Is(err, script) {
		t.Fatal(err)
	}
	p[0] = 'X'
	got := r.Deliveries()
	if got[0].Payload[0] != '{' {
		t.Fatal(got)
	}
	got[0].Payload[0] = 'Y'
	if r.Deliveries()[0].Payload[0] != '{' {
		t.Fatal("borrowed bytes")
	}
	r.Reset()
	if len(r.Deliveries()) != 0 {
		t.Fatal("reset")
	}
}

// TestRecorderConcurrentUse covers recording, scripts, reset, retrieval and preparation under the race detector.
func TestRecorderConcurrentUse(t *testing.T) {
	r, _ := NewRecorder(fakeChannel{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 20 {
				_, _ = r.Prepare(t.Context(), nil, notification.Recipient{}, notification.Delivery{})
				_ = r.Deliver(t.Context(), notification.Delivery{}, json.RawMessage(`{}`))
				_ = r.Deliveries()
				r.SetErrors(nil)
				r.Reset()
			}
		})
	}
	wg.Wait()
}

// readyFakeChannel supplies a scripted readiness sentinel without preparation.
type readyFakeChannel struct {
	// fakeChannel supplies the base adapter contract.
	fakeChannel
	// err is the borrowed readiness outcome.
	err error
}

// ValidateQueuedDelivery exposes the wrapped readiness outcome.
func (c readyFakeChannel) ValidateQueuedDelivery() error { return c.err }

// TestRecorderForwardsReadiness retains channel validation without recording or delivery.
func TestRecorderForwardsReadiness(t *testing.T) {
	cause := errors.New("fixture readiness")
	r, err := NewRecorder(readyFakeChannel{err: cause})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ValidateQueuedDelivery(); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	if len(r.Deliveries()) != 0 {
		t.Fatal("readiness recorded a delivery")
	}
	r, err = NewRecorder(fakeChannel{})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ValidateQueuedDelivery(); !errors.Is(err, notification.ErrInvalidOptions) {
		t.Fatal(err)
	}
}
