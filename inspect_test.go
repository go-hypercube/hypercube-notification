package notification

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/inspect"
)

// TestInspectorNotificationCorrelation verifies preparation and delivery merge without retaining payloads.
func TestInspectorNotificationCorrelation(t *testing.T) {
	i, err := inspect.New(inspect.Options{Redactor: func(_ context.Context, _, v string) (string, error) { return v, nil }})
	if err != nil {
		t.Fatal(err)
	}
	a, err := app.New(&app.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterInspector(i); err != nil {
		t.Fatal(err)
	}
	if err := i.Attach(a); err != nil {
		t.Fatal(err)
	}
	s, err := NewService(Options{Events: a.Events(), Channels: []Channel{&testChannel{id: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := event.StartActivity(t.Context())
	report, err := s.SendNow(ctx, testNotification{channels: []ChannelID{"test"}}, []Recipient{{Key: RecipientKey{Kind: "user", ID: "recipient"}}}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := i.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	p, err := i.Store().List(t.Context(), inspect.Query{Category: "notifications", Related: event.ActivityFrom(ctx).RootID})
	if err != nil || len(p.Entries) != 1 {
		t.Fatalf("%+v %v", p, err)
	}
	if p.Entries[0].Stages[0].Phase != "prepare" || p.Entries[0].Stages[len(p.Entries[0].Stages)-1].Phase != "deliver" {
		t.Fatalf("missing phase history %+v", p.Entries[0].Stages)
	}
	if p.Entries[0].ID != report.Results[0].Delivery.ID || p.Entries[0].Incomplete || p.Entries[0].Data["phase"] != "deliver" {
		t.Fatalf("%+v", p.Entries[0])
	}
}
