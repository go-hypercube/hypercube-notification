package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/i18n"
	"github.com/go-hypercube/go-hypercube/job"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	mail "github.com/go-hypercube/hypercube-mail"
	"github.com/go-hypercube/hypercube-mail/mailtest"
	"golang.org/x/text/language"
)

// mutableMailNotice returns borrowed builder input to test snapshot ownership.
type mutableMailNotice struct {
	// message retains mutable source fields until enqueue returns.
	message MailMessage
}

// Type returns an explicit application identifier.
func (*mutableMailNotice) Type() string { return "test.mutable" }

// Channels selects only the real mail preparation path.
func (*mutableMailNotice) Channels(context.Context, Recipient) ([]ChannelID, error) {
	return []ChannelID{ChannelMail}, nil
}

// ToMail returns intentionally mutable source data.
func (n *mutableMailNotice) ToMail(context.Context, Recipient) (MailMessage, error) {
	return n.message, nil
}

// TestQueuedMailSnapshotOwnership proves rendered templates, metadata, routes and bytes survive producer mutation.
func TestQueuedMailSnapshotOwnership(t *testing.T) {
	renderer, err := mail.NewTemplateRenderer(mail.TemplateOptions{Overrides: fstest.MapFS{"subject.txt": {Data: []byte("Hi {{.Name}}")}, "body.txt": {Data: []byte("{{.Name}} {{locale}}")}}})
	if err != nil {
		t.Fatal(err)
	}
	transport := mailtest.NewRecorder()
	channel, _ := NewMailChannel(MailChannelOptions{Transport: transport, Renderer: renderer, From: mail.Address{Address: "from@example.com"}})
	dispatcher := &capturedDispatcher{}
	service, _ := NewService(Options{Channels: []Channel{channel}, Dispatcher: dispatcher, Queue: QueueOptions{Enabled: true}})
	data := map[string]string{"Name": "Original"}
	n := &mutableMailNotice{message: MailMessage{Template: &mail.Template{Subject: "subject.txt", Text: "body.txt", Data: data}, Message: mail.Message{Headers: map[string][]string{"X-Test": {"original"}}, Attachments: []mail.Attachment{{Filename: "a", Data: []byte("original")}}}}}
	route := &mail.Address{Address: "original@example.com"}
	r, err := service.Queue(t.Context(), n, []Recipient{OnDemand(Routes{Mail: route}, "en")}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data["Name"] = "Mutated"
	n.message.Template.Text = "missing"
	n.message.Message.Headers["X-Test"][0] = "mutated"
	n.message.Message.Attachments[0].Data[0] = 'X'
	route.Address = "mutated@example.com"
	n.message = MailMessage{}
	worker, _ := NewService(Options{Channels: []Channel{channel}, Queue: QueueOptions{Enabled: true}})
	if err := worker.Jobs()[0].Handle(t.Context(), nil, dispatcher.data); err != nil {
		t.Fatal(err)
	}
	messages := transport.Messages()
	if len(messages) != 1 {
		t.Fatal(messages)
	}
	m := messages[0]
	if m.Subject != "Hi Original" || m.Text != "Original en" || m.To[0].Address != "original@example.com" || m.Headers.Get("X-Test") != "original" || string(m.Attachments[0].Data) != "original" || m.From.Address != "from@example.com" || m.MessageID != "<"+r.Results[0].Delivery.ID+"@notification.hypercube.invalid>" || m.Date.IsZero() {
		t.Fatal(m)
	}
}

// correlatedNotice independently builds broadcast and inbox content.
type correlatedNotice struct{}

// Type identifies both sibling snapshots.
func (correlatedNotice) Type() string { return "test.correlated" }

// Channels intentionally requests broadcast before inbox.
func (correlatedNotice) Channels(context.Context, Recipient) ([]ChannelID, error) {
	return []ChannelID{ChannelBroadcast, ChannelDatabase}, nil
}

// ToBroadcast supplies independent public content.
func (correlatedNotice) ToBroadcast(context.Context, Recipient) (BroadcastMessage, error) {
	return BroadcastMessage{Data: json.RawMessage(`{"public":true}`)}, nil
}

// ToDatabase supplies independent inbox content.
func (correlatedNotice) ToDatabase(context.Context, Recipient) (json.RawMessage, error) {
	return json.RawMessage(`{"private":true}`), nil
}

// TestBroadcastCorrelationAndUncertainty verifies completed envelopes and precedence over availability flags.
func TestBroadcastCorrelationAndUncertainty(t *testing.T) {
	var published broadcast.Event
	publisher := broadcast.PublisherFunc(func(_ context.Context, e broadcast.Event) error {
		published = e
		return errors.Join(broadcast.ErrUnavailable, broadcast.ErrSubmissionUncertain)
	})
	channel, _ := NewBroadcastChannel(publisher)
	databaseChannel := &testChannel{id: ChannelDatabase}
	s, _ := NewService(Options{Channels: []Channel{channel, databaseChannel}})
	r, err := s.SendNow(t.Context(), correlatedNotice{}, []Recipient{{Key: RecipientKey{Kind: "user", ID: "1"}, Routes: Routes{Broadcast: "private.user.1"}}}, SendOptions{})
	if !errors.Is(err, ErrPartialFailure) || r.Results[0].Status != StatusUncertain || databaseChannel.calls != 1 {
		t.Fatal(r, err)
	}
	var data broadcastData
	if json.Unmarshal(published.Data, &data) != nil || data.NotificationID != r.NotificationID || data.DeliveryID != r.Results[0].Delivery.ID || data.InboxID != r.Results[1].Delivery.ID || string(data.Data) != `{"public":true}` || published.ID != data.DeliveryID {
		t.Fatal(published, data)
	}
}

// TestLifecyclePrivacy verifies observations contain only metadata and balanced phase starts/outcomes.
func TestLifecyclePrivacy(t *testing.T) {
	bus, err := event.New(event.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var observations []LifecycleEvent
	_, err = event.Subscribe[LifecycleEvent](bus.Client("notification"), event.ListenerOptions{Name: "privacy"}, func(_ context.Context, e LifecycleEvent) error {
		mu.Lock()
		observations = append(observations, e)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	c := &testChannel{id: "a", err: errors.New("SECRET_PROVIDER")}
	s, _ := NewService(Options{Channels: []Channel{c}, Events: bus.Client("notification")})
	_, err = s.SendNow(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{Key: RecipientKey{Kind: "user", ID: "SECRET_OWNER"}, Data: "SECRET_DATA", Routes: Routes{SMS: "SECRET_DESTINATION", SlackWebhook: "SECRET_WEBHOOK"}}}, SendOptions{})
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatal(err)
	}
	if err := bus.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	raw, _ := json.Marshal(observations)
	if bytes.Contains(raw, []byte("SECRET")) || len(observations) != 4 {
		t.Fatal(string(raw))
	}
	for i, p := range []Phase{PhasePrepare, PhasePrepare, PhaseDeliver, PhaseDeliver} {
		if observations[i].Phase != p {
			t.Fatal(observations)
		}
	}
}

// TestConfigAndSnapshotValidation checks explicit settings, invalid registries and unknown envelope versions.
func TestConfigAndSnapshotValidation(t *testing.T) {
	for _, raw := range []string{"NOTIFICATION_TIMEOUT=0s", "NOTIFICATION_MAX_SNAPSHOT_BYTES=0", "NOTIFICATION_QUEUE_ENABLED=no", "NOTIFICATION_QUEUE_NAME=bad/name", "NOTIFICATION_VISIBILITY_TIMEOUT=-1s"} {
		cfg, _ := config.NewEnvConfigFromString(raw)
		if _, err := OptionsFromConfig(cfg, Options{}); !errors.Is(err, ErrInvalidOptions) {
			t.Fatal(raw, err)
		}
	}
	cfg, _ := config.NewEnvConfigFromString("")
	o, err := OptionsFromConfig(cfg, Options{})
	if err != nil || o.Timeout != 10*time.Second {
		t.Fatal(o, err)
	}
	if _, err := NewService(Options{Channels: []Channel{&testChannel{id: "UPPER"}}}); err == nil {
		t.Fatal("invalid registry")
	}
	c := &testChannel{id: "a"}
	s, _ := NewService(Options{Channels: []Channel{c}, Queue: QueueOptions{Enabled: true}})
	for _, raw := range []string{`{}`, `{"version":2}`, `null`, `{"version":1,"delivery":{"Channel":"other"},"payload":{}}`} {
		err := s.Jobs()[0].Handle(t.Context(), nil, []byte(raw))
		if err == nil || !job.IsPermanent(err) {
			t.Fatal(err)
		}
	}
}

// TestTemplateLocaleConflict verifies resolved locale cannot be overridden by a builder.
func TestTemplateLocaleConflict(t *testing.T) {
	tr, _ := i18n.New(i18n.Options{DefaultLocale: language.Arabic})
	renderer, _ := mail.NewTemplateRenderer(mail.TemplateOptions{Overrides: fstest.MapFS{"body": {Data: []byte("hello")}}})
	channel, _ := NewMailChannel(MailChannelOptions{Transport: mailtest.NewRecorder(), Renderer: renderer, From: mail.Address{Address: "sender@example.com"}})
	s, _ := NewService(Options{Channels: []Channel{channel}, Translator: tr})
	n := &mutableMailNotice{message: MailMessage{Template: &mail.Template{Text: "body", Locale: "en"}}}
	r, err := s.SendNow(t.Context(), n, []Recipient{OnDemand(Routes{Mail: &mail.Address{Address: "to@example.com"}}, "ar")}, SendOptions{})
	if err == nil || r.Results[0].Phase != PhasePrepare {
		t.Fatal(r, err)
	}
}

// TestMemoryBroadcastBeforeInbox proves private publication can precede an unavailable inbox row.
func TestMemoryBroadcastBeforeInbox(t *testing.T) {
	fanout, err := memory.New(broadcast.FanoutOptions{Namespace: "notification-tests"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fanout.Close(context.Background()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sub, err := fanout.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close(context.Background()) }()
	if err := sub.Subscribe(ctx, "private.user.1"); err != nil {
		t.Fatal(err)
	}
	channel, _ := NewBroadcastChannel(fanout)
	dbChannel := &testChannel{id: ChannelDatabase, err: ErrRejected}
	s, _ := NewService(Options{Channels: []Channel{channel, dbChannel}})
	r, err := s.SendNow(ctx, correlatedNotice{}, []Recipient{{Key: RecipientKey{Kind: "user", ID: "1"}, Routes: Routes{Broadcast: "private.user.1"}}}, SendOptions{})
	if !errors.Is(err, ErrPartialFailure) || r.Results[0].Status != StatusSent {
		t.Fatal(r, err)
	}
	e, err := sub.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var data broadcastData
	if json.Unmarshal(e.Data, &data) != nil || data.InboxID != r.Results[1].Delivery.ID {
		t.Fatal(e)
	}
}
