package notification

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/queue"
)

// TestOptionalQueueIntegration covers synchronous delivery and declared queued startup requirements.
func TestOptionalQueueIntegration(t *testing.T) {
	for _, queued := range []bool{false, true} {
		cfg, err := config.NewEnvConfigFromString("")
		if err != nil {
			t.Fatal(err)
		}
		a, err := app.New(&app.Options{Config: cfg, Logger: slog.Default()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := a.Shutdown(ctx); err != nil {
				t.Error(err)
			}
		})
		p, err := New(PluginOptions{Service: Options{Channels: []Channel{&testChannel{id: "a"}}, Queue: QueueOptions{Enabled: queued}}})
		if err != nil {
			t.Fatal(err)
		}
		if p.RequiresQueue() != queued {
			t.Fatal("incorrect declaration")
		}
		if err := a.UsePlugin(p); err != nil {
			t.Fatal(err)
		}
		err = a.Setup(t.Context())
		if queued {
			if !errors.Is(err, queue.ErrQueueRequired) {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = a.Boot(t.Context()); err != nil {
			t.Fatal(err)
		}
		_, err = p.service.SendNow(t.Context(), testNotification{[]ChannelID{"a"}}, []Recipient{{}}, SendOptions{})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestSharedQueueReadinessError preserves definite non-submission and dependency identities.
func TestSharedQueueReadinessError(t *testing.T) {
	d := &readyDispatcher{err: errors.Join(queue.ErrQueueRequired, job.ErrDispatchUnavailable)}
	s, err := NewService(Options{Channels: []Channel{&readyChannel{testChannel: testChannel{id: "mail"}}}, Dispatcher: d, Queue: QueueOptions{Enabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	err = s.ValidateQueue(ChannelMail)
	for _, cause := range []error{ErrQueueUnavailable, queue.ErrQueueRequired, job.ErrDispatchUnavailable} {
		if !errors.Is(err, cause) {
			t.Fatal(err)
		}
	}
}
