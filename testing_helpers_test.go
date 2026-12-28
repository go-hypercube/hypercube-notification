package notification_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/apptest"
	"github.com/go-hypercube/go-hypercube/job/payload"
	"github.com/go-hypercube/go-hypercube/queue"
	mail "github.com/go-hypercube/hypercube-mail"
	"github.com/go-hypercube/hypercube-mail/mailtest"
	notification "github.com/go-hypercube/hypercube-notification"
	"github.com/go-hypercube/hypercube-notification/notificationtest"
)

// TestTestingHelpersNotificationIsolation uses real preparation with recorded delivery and queue submission.
func TestTestingHelpersNotificationIsolation(t *testing.T) {
	for range 3 {
		t.Run("isolated", func(t *testing.T) {
			t.Parallel()
			transport := mailtest.NewRecorder()
			channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: transport, From: mail.Address{Address: "sender@example.com"}})
			if err != nil {
				t.Fatal(err)
			}
			recorder, err := notificationtest.NewRecorder(channel)
			if err != nil {
				t.Fatal(err)
			}
			protector, err := payload.New(payload.Options{ActiveKeyID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{7}, 32)}})
			if err != nil {
				t.Fatal(err)
			}
			h := apptest.New(t, apptest.Options{App: app.Options{JobPayloadEncryption: protector}})
			p, err := notification.New(notification.PluginOptions{Service: notification.Options{Channels: []notification.Channel{recorder}, Queue: notification.QueueOptions{Enabled: true}}})
			if err != nil {
				t.Fatal(err)
			}
			if err := h.App.UsePlugin(p); err != nil {
				t.Fatal(err)
			}
			if err := h.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			service := app.Resolve[*notification.Service](h.App)
			recipients := []notification.Recipient{notification.OnDemand(notification.Routes{Mail: &mail.Address{Address: "same@example.com"}}, "en")}
			immediate, err := service.SendNow(t.Context(), helperNotice{text: t.Name()}, recipients, notification.SendOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if immediate.Results[0].Status != notification.StatusSent {
				t.Fatal(immediate)
			}
			deliveries := recorder.Deliveries()
			if len(deliveries) != 1 || !bytes.Contains(deliveries[0].Payload, []byte(t.Name())) {
				t.Fatal(deliveries)
			}
			if len(transport.Messages()) != 0 {
				t.Fatal("channel recorder reached the mail transport")
			}
			queued, err := service.Queue(t.Context(), helperNotice{text: t.Name()}, recipients, notification.SendOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if queued.Results[0].Status != notification.StatusQueued {
				t.Fatal(queued)
			}
			h.Jobs.AssertDispatchCount(t, "notification", "deliver.mail", 1)
			attempts := h.Jobs.Dispatches()
			if len(attempts) != 1 {
				t.Fatal(attempts)
			}
			message := attempts[0].Message
			if message.PayloadEncoding != queue.PayloadEncodingEncrypted || message.QueueName != "notifications" || len(message.Payload) == 0 || json.Valid(message.Payload) {
				t.Fatal("notification did not use real encrypted dispatch")
			}
			if len(recorder.Deliveries()) != 1 || len(transport.Messages()) != 0 {
				t.Fatal("queue submission executed delivery")
			}
			other := apptest.New(t, apptest.Options{})
			other.Jobs.AssertTotalDispatchCount(t, 0)
		})
	}
}

// helperNotice supplies distinguishable content through the real mail adapter.
type helperNotice struct {
	// text identifies the parallel test that owns this content.
	text string
}

// Type identifies the notification independently of the Go type name.
func (helperNotice) Type() string { return "test.helpers" }

// Channels chooses the real mail preparation path.
func (helperNotice) Channels(context.Context, notification.Recipient) ([]notification.ChannelID, error) {
	return []notification.ChannelID{notification.ChannelMail}, nil
}

// ToMail builds ordinary mail content without production delivery.
func (n helperNotice) ToMail(context.Context, notification.Recipient) (notification.MailMessage, error) {
	return notification.MailMessage{Message: mail.Message{Subject: "Test helpers", Text: n.text}}, nil
}
