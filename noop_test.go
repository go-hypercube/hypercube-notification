package notification

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/job"
)

// readyDispatcher captures prepared jobs and validates encrypted readiness.
type readyDispatcher struct {
	// payload is the latest independent snapshot.
	payload []byte
	// validations counts readiness checks.
	validations int
	// err scripts readiness failure.
	err error
}

// Dispatch retains the submitted immutable snapshot.
func (d *readyDispatcher) Dispatch(_ context.Context, _ string, p []byte, _ job.DispatchConfig) error {
	d.payload = append([]byte(nil), p...)
	return nil
}

// ValidateDispatch requires encryption and records the readiness check.
func (d *readyDispatcher) ValidateDispatch(_ string, r job.DispatchRequirements) error {
	d.validations++
	if !r.PayloadEncryption {
		return ErrInvalidOptions
	}
	return d.err
}

// readyChannel supports readiness without rendering.
type readyChannel struct{ testChannel }

// ValidateQueuedDelivery reports a ready fixture adapter.
func (*readyChannel) ValidateQueuedDelivery() error { return nil }

// TestNoopSnapshotAndValidation proves no-op work is prepared, queued and suppressed only at execution.
func TestNoopSnapshotAndValidation(t *testing.T) {
	c := &readyChannel{testChannel: testChannel{id: "mail"}}
	d := &readyDispatcher{}
	s, _ := NewService(Options{Channels: []Channel{c}, Dispatcher: d, Queue: QueueOptions{Enabled: true}})
	if err := s.ValidateQueue(ChannelMail); err != nil {
		t.Fatal(err)
	}
	if d.validations != 1 || len(d.payload) != 0 {
		t.Fatal("readiness had effects")
	}
	n := testNotification{[]ChannelID{ChannelMail}}
	recipients := []Recipient{{}}
	if _, err := s.SendNow(t.Context(), n, recipients, SendOptions{Noop: true}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
	report, err := s.Queue(t.Context(), n, recipients, SendOptions{Noop: true})
	if err != nil || len(report.Results) != 1 || report.Results[0].Status != StatusQueued {
		t.Fatal(report, err)
	}
	var v map[string]any
	if err := json.Unmarshal(d.payload, &v); err != nil {
		t.Fatal(err)
	}
	if v["version"] != float64(2) || v["disposition"] != "noop" {
		t.Fatal(v)
	}
	got := s.execute(t.Context(), 0, ChannelMail, d.payload)
	if got.Status != StatusSuppressed || got.Reason != ReasonSuppressed || c.calls != 0 {
		t.Fatal(got, c.calls)
	}
	for _, disposition := range []any{nil, "unknown", ""} {
		v["disposition"] = disposition
		p, _ := json.Marshal(v)
		got = s.execute(t.Context(), 0, ChannelMail, p)
		if !errors.Is(got.Error, ErrInvalidSnapshot) || c.calls != 0 {
			t.Fatal(got)
		}
	}
	v["disposition"] = "deliver"
	v["version"] = 1
	p, _ := json.Marshal(v)
	if got = s.execute(t.Context(), 0, ChannelMail, p); !errors.Is(got.Error, ErrInvalidSnapshot) {
		t.Fatal(got)
	}
}

// TestReadinessRejectsMissingDependencies checks strict queue and channel readiness without effects.
func TestReadinessRejectsMissingDependencies(t *testing.T) {
	for _, o := range []Options{
		{},
		{Queue: QueueOptions{Enabled: true}},
		{Queue: QueueOptions{Enabled: true}, Dispatcher: &readyDispatcher{}},
		{Queue: QueueOptions{Enabled: true}, Dispatcher: &readyDispatcher{}, Channels: []Channel{&testChannel{id: "mail"}}},
		{Queue: QueueOptions{Enabled: true}, Dispatcher: &readyDispatcher{err: job.ErrDispatchUnavailable}, Channels: []Channel{&readyChannel{testChannel: testChannel{id: "mail"}}}},
	} {
		s, err := NewService(o)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.ValidateQueue(ChannelMail); !errors.Is(err, ErrQueueUnavailable) {
			t.Fatal(err)
		}
	}
}

// panicChannel exercises safe boundary errors without exposing panic values.
type panicChannel struct{ testChannel }

// Prepare simulates a content collaborator panic containing secret material.
func (*panicChannel) Prepare(context.Context, Notification, Recipient, Delivery) (json.RawMessage, error) {
	panic("SECRET_PREPARE_PANIC")
}

// TestPreparationPanicIsSafe converts collaborator panics into permanent safe results.
func TestPreparationPanicIsSafe(t *testing.T) {
	c := &panicChannel{testChannel: testChannel{id: "mail"}}
	s, _ := NewService(Options{Channels: []Channel{c}})
	report, err := s.SendNow(t.Context(), testNotification{[]ChannelID{ChannelMail}}, []Recipient{{}}, SendOptions{})
	if err == nil || len(report.Results) != 1 || report.Results[0].Status != StatusFailed {
		t.Fatal(report, err)
	}
	if strings.Contains(err.Error(), "SECRET") {
		t.Fatal("panic text exposed")
	}
}

// outcomeDispatcher scripts queue acknowledgment without automatically resubmitting.
type outcomeDispatcher struct {
	// err is the scripted post-call failure.
	err error
	// calls counts submission attempts.
	calls int
}

// Dispatch returns the configured failure after recording one attempted submission.
func (d *outcomeDispatcher) Dispatch(context.Context, string, []byte, job.DispatchConfig) error {
	d.calls++
	return d.err
}

// TestEnqueueUncertaintyTakesPrecedence keeps attempted outcomes conservative despite conflicting causes.
func TestEnqueueUncertaintyTakesPrecedence(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status Status
	}{
		{job.ErrDispatchUnavailable, StatusFailed},
		{errors.New("SECRET_ENQUEUE_CAUSE"), StatusEnqueueUncertain},
		{errors.Join(job.ErrDispatchUnavailable, job.ErrDispatchUncertain), StatusEnqueueUncertain},
		{errors.Join(job.ErrDispatchUnavailable, ErrSubmissionUncertain), StatusEnqueueUncertain},
	} {
		d := &outcomeDispatcher{err: tc.err}
		s, _ := NewService(Options{Channels: []Channel{&testChannel{id: "mail"}}, Dispatcher: d, Queue: QueueOptions{Enabled: true}})
		for _, noop := range []bool{false, true} {
			report, err := s.Queue(t.Context(), testNotification{[]ChannelID{ChannelMail}}, []Recipient{{}}, SendOptions{Noop: noop})
			if err == nil || len(report.Results) != 1 || report.Results[0].Status != tc.status {
				t.Fatal(report, err)
			}
			if strings.Contains(err.Error(), "SECRET") {
				t.Fatal("enqueue cause leaked")
			}
		}
		if d.calls != 2 {
			t.Fatal(d.calls)
		}
	}
}

// providerPanicChannel panics after preparation to exercise terminal submission uncertainty.
type providerPanicChannel struct {
	// testChannel supplies real fixture preparation.
	testChannel
}

// Deliver simulates provider code panicking with private response material.
func (*providerPanicChannel) Deliver(context.Context, Delivery, json.RawMessage) error {
	panic("SECRET_PROVIDER_PANIC")
}

// panicDispatcher simulates losing control during enqueue after it may have persisted.
type panicDispatcher struct{}

// Dispatch panics with secret payload-related text.
func (panicDispatcher) Dispatch(context.Context, string, []byte, job.DispatchConfig) error {
	panic("SECRET_DISPATCH_PANIC")
}

// TestPanicObservationsRemainSafeAndBalanced verifies classified completion events for collaborator panics.
func TestPanicObservationsRemainSafeAndBalanced(t *testing.T) {
	for _, queued := range []bool{false, true} {
		bus, err := event.New(event.Options{})
		if err != nil {
			t.Fatal(err)
		}
		observations := make(chan LifecycleEvent, 8)
		_, err = event.Subscribe[LifecycleEvent](bus.Client("notification"), event.ListenerOptions{Name: "panic-privacy"}, func(_ context.Context, e LifecycleEvent) error { observations <- e; return nil })
		if err != nil {
			t.Fatal(err)
		}
		c := &providerPanicChannel{testChannel: testChannel{id: "mail"}}
		s, _ := NewService(Options{Channels: []Channel{c}, Events: bus.Client("notification"), Dispatcher: panicDispatcher{}, Queue: QueueOptions{Enabled: true}})
		var report Report
		if queued {
			report, err = s.Queue(t.Context(), testNotification{[]ChannelID{ChannelMail}}, []Recipient{{}}, SendOptions{})
		} else {
			report, err = s.SendNow(t.Context(), testNotification{[]ChannelID{ChannelMail}}, []Recipient{{}}, SendOptions{})
		}
		expected := StatusUncertain
		if queued {
			expected = StatusEnqueueUncertain
		}
		if err == nil || report.Results[0].Status != expected {
			t.Fatal(report, err)
		}
		if err := bus.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		close(observations)
		var events []LifecycleEvent
		for e := range observations {
			events = append(events, e)
		}
		if len(events) != 4 || events[3].Operation.Status != event.Failed || events[3].Failure != FailureUncertain {
			t.Fatal(events)
		}
		raw, _ := json.Marshal(events)
		if strings.Contains(string(raw), "SECRET") {
			t.Fatal("panic material leaked")
		}
	}
}
