package notification

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/i18n"
	"github.com/go-hypercube/go-hypercube/job"
	sms "github.com/go-hypercube/hypercube-sms"
	"golang.org/x/text/language"
)

// testNotification supplies ordered channels for routing tests.
type testNotification struct {
	// channels supplies the ordered fixture selection.
	channels []ChannelID
}

// Type identifies the fixture.
func (testNotification) Type() string { return "test.notice" }

// Channels selects the fixture channels.
func (n testNotification) Channels(context.Context, Recipient) ([]ChannelID, error) {
	return n.channels, nil
}

// testChannel supplies a simple JSON snapshot and injectable delivery result.
type testChannel struct {
	// id identifies the fixture adapter.
	id ChannelID
	// calls counts actual fixture submissions.
	calls int
	// err scripts the submission result.
	err error
}

// ID identifies the fixture adapter.
func (c *testChannel) ID() ChannelID { return c.id }

// Prepare captures independently encoded content.
func (*testChannel) Prepare(context.Context, Notification, Recipient, Delivery) (json.RawMessage, error) {
	return json.RawMessage(`{"value":1}`), nil
}

// Deliver records one submission.
func (c *testChannel) Deliver(context.Context, Delivery, json.RawMessage) error {
	c.calls++
	return c.err
}

// TestOrderedPartialDelivery proves isolation, deduplication and safe diagnostic output.
func TestOrderedPartialDelivery(t *testing.T) {
	a := &testChannel{id: "a", err: errors.New("secret-destination")}
	b := &testChannel{id: "b"}
	s, err := NewService(Options{Channels: []Channel{a, b}})
	if err != nil {
		t.Fatal(err)
	}
	report, err := s.SendNow(t.Context(), testNotification{[]ChannelID{"a", "a", "b"}}, []Recipient{OnDemand(Routes{}, "")}, SendOptions{})
	if !errors.Is(err, ErrPartialFailure) || len(report.Results) != 2 || a.calls != 1 || b.calls != 1 {
		t.Fatalf("report=%+v error=%v", report, err)
	}
	if report.Results[0].Status != StatusUncertain || report.Results[1].Status != StatusSent {
		t.Fatal(report)
	}
	if err.Error() == "secret-destination" {
		t.Fatal("leaked provider cause")
	}
}

// TestValidationBeforeEffects proves duplicate recipients cannot cause delivery.
func TestValidationBeforeEffects(t *testing.T) {
	c := &testChannel{id: "a"}
	s, _ := NewService(Options{Channels: []Channel{c}})
	r := Recipient{Key: RecipientKey{Kind: "user", ID: "1"}}
	_, err := s.SendNow(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{r, r}, SendOptions{})
	if !errors.Is(err, ErrInvalidRecipient) || c.calls != 0 {
		t.Fatal(err, c.calls)
	}
}

// routingNotice exercises per-recipient routing and suppression.
type routingNotice struct {
	// testNotification supplies the application name.
	testNotification
}

// Channels chooses based on adapter data and can fail independently.
func (n routingNotice) Channels(_ context.Context, r Recipient) ([]ChannelID, error) {
	if r.Data == "routing_error" {
		return nil, errors.New("secret")
	}
	if r.Data == "none" {
		return nil, nil
	}
	return n.channels, nil
}

// ShouldSend suppresses one selected recipient without calling builders.
func (routingNotice) ShouldSend(_ context.Context, r Recipient, _ ChannelID) (bool, error) {
	return r.Data != "suppressed", nil
}

// TestRoutingIsolation verifies input order and intentional non-delivery semantics.
func TestRoutingIsolation(t *testing.T) {
	c := &testChannel{id: "a"}
	s, _ := NewService(Options{Channels: []Channel{c}})
	recipients := []Recipient{{Data: "routing_error"}, {Data: "none"}, {Data: "suppressed"}, {}}
	r, err := s.SendNow(t.Context(), routingNotice{testNotification{[]ChannelID{"a"}}}, recipients, SendOptions{})
	if !errors.Is(err, ErrPartialFailure) || len(r.Results) != 4 || c.calls != 1 {
		t.Fatal(r, err)
	}
	for i, status := range []Status{StatusFailed, StatusSkipped, StatusSuppressed, StatusSent} {
		if r.Results[i].Status != status || r.Results[i].RecipientIndex != i {
			t.Fatal(r)
		}
	}
}

// capturedDispatcher retains serialized bytes as a deterministic dispatch fixture.
type capturedDispatcher struct {
	// data retains independent serialized envelope bytes.
	data []byte
	// err scripts the enqueue outcome.
	err error
}

// Dispatch captures exactly one immutable envelope.
func (d *capturedDispatcher) Dispatch(_ context.Context, _ string, b []byte, _ job.DispatchConfig) error {
	d.data = append([]byte(nil), b...)
	return d.err
}

// TestQueueSnapshotAndExpiry verifies detached bytes, worker-only delivery, and expiry acknowledgment.
func TestQueueSnapshotAndExpiry(t *testing.T) {
	now := time.Now()
	c := &testChannel{id: "a"}
	dispatcher := &capturedDispatcher{}
	s, _ := NewService(Options{Channels: []Channel{c}, Dispatcher: dispatcher, Clock: func() time.Time { return now }, Queue: QueueOptions{Enabled: true}})
	r, err := s.Queue(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{}}, SendOptions{ExpiresAt: now.Add(time.Hour)})
	if err != nil || r.Results[0].Status != StatusQueued || c.calls != 0 {
		t.Fatal(r, err)
	}
	jobs := s.Jobs()
	j := jobs[0]
	if !job.PayloadEncryptionRequiredFor(j) || job.QueueNameFor(j) != "notifications" {
		t.Fatal(j)
	}
	now = now.Add(time.Hour)
	if err := j.Handle(t.Context(), nil, dispatcher.data); err != nil || c.calls != 0 {
		t.Fatal(err)
	}
	dispatcher.err = errors.New("secret-dispatch")
	_, err = s.Queue(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{}}, SendOptions{})
	if !errors.Is(err, ErrSubmissionUncertain) {
		t.Fatal(err)
	}
}

// TestCancellationAndPreflight verifies no effects on canceled or invalid immediate calls.
func TestCancellationAndPreflight(t *testing.T) {
	c := &testChannel{id: "a"}
	s, _ := NewService(Options{Channels: []Channel{c}})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r, err := s.SendNow(ctx, testNotification{[]ChannelID{"a"}}, []Recipient{{}, {}}, SendOptions{})
	if err == nil || c.calls != 0 || len(r.Results) != 2 {
		t.Fatal(r, err)
	}
	_, err = s.SendNow(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{}}, SendOptions{Dispatch: job.DispatchConfig{Delay: time.Second}})
	if !errors.Is(err, ErrInvalidOptions) {
		t.Fatal(err)
	}
}

// localeChannel checks binding of the resolved locale for adapter builders.
type localeChannel struct {
	// locales captures resolved recipient/context locales.
	locales []string
}

// ID returns a custom replacement identifier.
func (*localeChannel) ID() ChannelID { return "locale" }

// Prepare records both locale binding mechanisms.
func (c *localeChannel) Prepare(ctx context.Context, _ Notification, r Recipient, d Delivery) (json.RawMessage, error) {
	if r.Locale != d.Locale || i18n.Locale(ctx).String() != d.Locale {
		return nil, ErrRejected
	}
	c.locales = append(c.locales, d.Locale)
	return json.RawMessage(`{"version":1}`), nil
}

// Deliver acknowledges the locale fixture.
func (*localeChannel) Deliver(context.Context, Delivery, json.RawMessage) error { return nil }

// TestLocaleMatching verifies recipient, context and configured default precedence.
func TestLocaleMatching(t *testing.T) {
	tr, err := i18n.New(i18n.Options{DefaultLocale: language.Arabic})
	if err != nil {
		t.Fatal(err)
	}
	c := &localeChannel{}
	s, _ := NewService(Options{Channels: []Channel{c}, Translator: tr})
	n := testNotification{[]ChannelID{"locale"}}
	ctx := i18n.WithLocale(t.Context(), language.English)
	if _, err := s.SendNow(ctx, n, []Recipient{{Locale: "ar"}, {}}, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SendNow(t.Context(), n, []Recipient{{}}, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.locales, ",") != "ar,en,ar" {
		t.Fatal(c.locales)
	}
}

// TestMissingRoutesAndInvalidDestinations distinguishes absence from supplied malformed destinations.
func TestMissingRoutesAndInvalidDestinations(t *testing.T) {
	c, _ := NewSMSChannel(SMSChannelOptions{From: "Example", Transport: sms.TransportFunc(func(context.Context, sms.Message) error { t.Fatal("invalid destination sent"); return nil })})
	s, _ := NewService(Options{Channels: []Channel{c}})
	r, err := s.SendNow(t.Context(), smsNotice{testNotification{[]ChannelID{ChannelSMS}}}, []Recipient{{}, {Routes: Routes{SMS: "malformed"}}}, SendOptions{})
	if err == nil || r.Results[0].Status != StatusSkipped || r.Results[0].Reason != ReasonNoRoute || r.Results[1].Status != StatusFailed {
		t.Fatal(r, err)
	}
}

// TestEmptyRecipientsAndSnapshotLimit proves no-op behavior and bounded queued content.
func TestEmptyRecipientsAndSnapshotLimit(t *testing.T) {
	s, _ := NewService(Options{})
	if r, err := s.Queue(t.Context(), testNotification{}, nil, SendOptions{}); err != nil || len(r.Results) != 0 {
		t.Fatal(r, err)
	}
	d := &capturedDispatcher{}
	s, _ = NewService(Options{Channels: []Channel{&testChannel{id: "a"}}, Dispatcher: d, MaxSnapshotBytes: 1, Queue: QueueOptions{Enabled: true}})
	_, err := s.Queue(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{}}, SendOptions{})
	if !errors.Is(err, ErrSnapshotTooLarge) || len(d.data) > 0 {
		t.Fatal(err)
	}
}

// canceledNotice detects forbidden routing callbacks after cancellation.
type canceledNotice struct {
	// calls counts routing callback invocations.
	calls int
}

// Type returns a valid fixture notification name.
func (*canceledNotice) Type() string { return "test.canceled" }

// Channels records an invocation that canceled work must avoid.
func (n *canceledNotice) Channels(context.Context, Recipient) ([]ChannelID, error) {
	n.calls++
	return []ChannelID{"a"}, nil
}

// TestCanceledRoutingDoesNotInvokeNotification verifies cancellation stops further routing callbacks.
func TestCanceledRoutingDoesNotInvokeNotification(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s, _ := NewService(Options{})
	n := &canceledNotice{}
	report, err := s.SendNow(ctx, n, []Recipient{{}, {}}, SendOptions{})
	if err == nil || n.calls != 0 || len(report.Results) != 2 {
		t.Fatal(report, err, n.calls)
	}
}
