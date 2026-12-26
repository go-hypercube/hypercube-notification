package notification

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/job/payload"
	memoryqueue "github.com/go-hypercube/hypercube-queue-memory"
)

// TestPluginIntegration proves service/store binding, default migrations and no auth dependency.
func TestPluginIntegration(t *testing.T) {
	cfg, _ := config.NewEnvConfigFromString("")
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	a, err := app.New(&app.Options{Config: cfg, Database: db, DatabaseDialect: database.SQLite, Queue: memoryqueue.New(), Cache: unusedCache{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	p, err := New(PluginOptions{DatabaseInbox: true})
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "notification" || p.Version() != "v0.1.0" || len(p.Dependencies()) != 0 {
		t.Fatal(p)
	}
	if err := a.UsePlugin(p); err != nil {
		t.Fatal(err)
	}
	if err := a.Setup(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Boot(t.Context()); err != nil {
		t.Fatal(err)
	}
	if app.Resolve[Sender](a) != app.Resolve[*Service](a) || app.Resolve[Store](a) == nil {
		t.Fatal("missing bindings")
	}
	if err := a.RunMigrationsUpTo(t.Context(), "notification", "001_notification_inbox"); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM notification_inbox").Scan(&count); err != nil {
		t.Fatal(err)
	}
}

// TestProtectedJobRegistrationRequiresKeys proves core rejects unprotected standalone registration.
func TestProtectedJobRegistrationRequiresKeys(t *testing.T) {
	cfg, _ := config.NewEnvConfigFromString("")
	db, _ := sql.Open("sqlite3", ":memory:")
	defer func() { _ = db.Close() }()
	a, err := app.New(&app.Options{Config: cfg, Database: db, DatabaseDialect: database.SQLite, Queue: memoryqueue.New(), Cache: unusedCache{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Shutdown(context.Background()) }()
	s, _ := NewService(Options{Channels: []Channel{&testChannel{id: "a"}}, Queue: QueueOptions{Enabled: true}})
	if err := a.RegisterJob(s.Jobs()[0]); !errors.Is(err, payload.ErrUnavailable) {
		t.Fatal(err)
	}
}
