package notification_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/inspect"
	"github.com/go-hypercube/go-hypercube/job/payload"
	"github.com/go-hypercube/go-hypercube/web"
	mail "github.com/go-hypercube/hypercube-mail"
	"github.com/go-hypercube/hypercube-mail/mailtest"
	notification "github.com/go-hypercube/hypercube-notification"
	memory "github.com/go-hypercube/hypercube-queue-memory"
)

// TestInspectorRequestDispatchJobNotificationMail follows navigation across the real encrypted queue path.
func TestInspectorRequestDispatchJobNotificationMail(t *testing.T) {
	i, err := inspect.New(inspect.Options{Redactor: func(_ context.Context, _, v string) (string, error) { return v, nil }})
	if err != nil {
		t.Fatal(err)
	}
	protector, err := payload.New(payload.Options{ActiveKeyID: "test", Keys: map[string][]byte{"test": bytes.Repeat([]byte{7}, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	recorder := mailtest.NewRecorder()
	a, err := app.New(&app.Options{Logger: slog.New(i.Handler(slog.NewTextHandler(io.Discard, nil))), Queue: memory.New(), JobPayloadEncryption: protector})
	if err != nil {
		t.Fatal(err)
	}
	if err := i.Attach(a); err != nil {
		t.Fatal(err)
	}
	if err := mail.RegisterInspector(i); err != nil {
		t.Fatal(err)
	}
	if err := notification.RegisterInspector(i); err != nil {
		t.Fatal(err)
	}
	sender, err := mail.NewService(mail.Options{Events: a.Events(), Transport: recorder, From: mail.Address{Address: "sender@example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: sender, From: mail.Address{Address: "sender@example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	plugin, err := notification.New(notification.PluginOptions{Service: notification.Options{Channels: []notification.Channel{channel}, Queue: notification.QueueOptions{Enabled: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.UsePlugin(plugin); err != nil {
		t.Fatal(err)
	}
	s := web.New(a)
	s.API("/send", func(r *web.Router) {
		r.Get("/", func(c *web.Context) error {
			service := app.Resolve[*notification.Service](a)
			report, err := service.Queue(c.Request.Context(), helperNotice{text: "hello"}, []notification.Recipient{notification.OnDemand(notification.Routes{Mail: &mail.Address{Address: "recipient@example.com"}}, "en")}, notification.SendOptions{})
			if err != nil {
				return err
			}
			return c.JSON(http.StatusAccepted, report)
		})
	})
	h, err := s.Handler(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	h.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/send/", nil))
	if response.Code != http.StatusAccepted {
		t.Fatal(response.Code, response.Body.String())
	}
	workerCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = event.Subscribe(a.Events(), event.ListenerOptions{Name: "settlement"}, func(_ context.Context, e app.JobEvent) error {
		if e.Kind == app.JobEventAcked || e.Kind == app.JobEventDeadLettered {
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- a.Worker(workerCtx, app.WorkerOptions{QueueName: "notifications"}) }()
	budget, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-budget.Done():
		t.Fatal("worker did not settle")
	}
	if len(recorder.Messages()) != 1 {
		t.Fatal("mail was not submitted once")
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := i.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	requests, err := i.Store().List(t.Context(), inspect.Query{Category: "requests"})
	if err != nil || len(requests.Entries) != 1 {
		t.Fatalf("%+v %v", requests, err)
	}
	request := requests.Entries[0]
	timeline, err := i.Store().List(t.Context(), inspect.Query{Related: request.RootID})
	if err != nil {
		t.Fatal(err)
	}
	var message string
	for _, entry := range timeline.Entries {
		if entry.Category == "jobs" && entry.MessageID != "" {
			message = entry.MessageID
		}
	}
	if message == "" {
		t.Fatal("request did not link its dispatch")
	}
	deliveries, err := i.Store().List(t.Context(), inspect.Query{Related: message})
	if err != nil || len(deliveries.Entries) != 2 {
		t.Fatalf("dispatch/delivery link missing %+v %v", deliveries, err)
	}
	var jobRoot string
	for _, entry := range deliveries.Entries {
		if entry.Status == "acked" {
			jobRoot = entry.RootID
			if len(entry.Stages) < 4 {
				t.Fatal("missing confirmed settlement", entry)
			}
		}
	}
	if jobRoot == "" {
		t.Fatal("missing acknowledged job")
	}
	related, err := i.Store().List(t.Context(), inspect.Query{Related: jobRoot})
	if err != nil {
		t.Fatal(err)
	}
	categories := map[string]bool{}
	for _, entry := range related.Entries {
		categories[entry.Category] = true
	}
	if !categories["mail"] || !categories["notifications"] {
		t.Fatalf("job cannot navigate to notification/mail %+v", related)
	}
}
