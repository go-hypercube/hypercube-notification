package notification

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"
	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	_ "github.com/jackc/pgx/v5/stdlib"
	_ "github.com/mattn/go-sqlite3"
)

// TestStoreConformance runs identical inbox semantics on all configured dialects.
func TestStoreConformance(t *testing.T) {
	for _, v := range []struct {
		dialect     database.Dialect
		driver, env string
	}{{database.SQLite, "sqlite3", ""}, {database.Postgres, "pgx", "POSTGRES_DSN"}, {database.MySQL, "mysql", "MYSQL_DSN"}} {
		t.Run(string(v.dialect), func(t *testing.T) {
			dsn := "file:" + uuid.NewString() + "?mode=memory&cache=shared&_busy_timeout=10000"
			if v.env != "" {
				dsn = os.Getenv(v.env)
				if dsn == "" {
					if os.Getenv("NOTIFICATION_REQUIRE_SQL") == "1" {
						t.Fatal("required SQL integration DSN absent")
					}
					t.Skip("SQL integration DSN absent")
				}
			}
			db, err := sql.Open(v.driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			if v.dialect != database.SQLite {
				db.SetMaxOpenConns(8)
			}
			if err := db.PingContext(t.Context()); err != nil {
				t.Fatal(err)
			}
			m, _ := Migrations(v.dialect)
			for _, q := range m[0].Up {
				if _, err := db.ExecContext(t.Context(), q); err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE notification_inbox") })
			runStoreConformance(t, db, v.dialect)
		})
	}
}

// runStoreConformance proves shared persistence, ordering, tombstone and recipient semantics.
func runStoreConformance(t *testing.T, db *sql.DB, d database.Dialect) {
	t.Helper()
	assertNumericPrimaryKeys(t, db, d, "notification_inbox")
	now := time.Date(2030, 1, 2, 3, 4, 5, 123456000, time.UTC)
	s, err := NewSQLStore(db, d, SQLStoreOptions{Clock: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	key := RecipientKey{Kind: "User", ID: "A "}
	other := RecipientKey{Kind: "User", ID: "A"}
	item := Item{ID: uuid.NewString(), NotificationID: uuid.NewString(), Recipient: key, Type: "test.notice", Locale: "en", Data: json.RawMessage(`{"value":1}`), CreatedAt: now}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Go(func() { errs <- s.Insert(ctx, item) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if count, err := s.UnreadCount(ctx, key); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if _, err := s.Get(ctx, other, item.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := s.MarkRead(ctx, key, item.ID); err != nil {
		t.Fatal(err)
	}
	first, _ := s.Get(ctx, key, item.ID)
	now = now.Add(time.Hour)
	if err := s.Insert(ctx, item); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkRead(ctx, key, item.ID); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, key, item.ID)
	if got.ReadAt == nil || !got.ReadAt.Equal(*first.ReadAt) {
		t.Fatal(got)
	}
	got.Data[0] = 'X'
	again, _ := s.Get(ctx, key, item.ID)
	var compact bytes.Buffer
	_ = json.Compact(&compact, again.Data)
	if compact.String() != string(item.Data) {
		t.Fatal("borrowed JSON")
	}
	conflict := item
	conflict.Data = json.RawMessage(`{"value":2}`)
	if err := s.Insert(ctx, conflict); !errors.Is(err, ErrDeliveryConflict) {
		t.Fatal(err)
	}
	if err := s.MarkUnread(ctx, key, item.ID); err != nil {
		t.Fatal(err)
	}
	if n, err := s.MarkAllRead(ctx, key); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if n, err := s.MarkAllRead(ctx, key); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	for range 4 {
		i := item
		i.ID = uuid.NewString()
		if err := s.Insert(ctx, i); err != nil {
			t.Fatal(err)
		}
	}
	page, err := s.List(ctx, key, ListOptions{Limit: 2})
	if err != nil || len(page.Items) != 2 || page.NextCursor == "" {
		t.Fatal(page, err)
	}
	page2, err := s.List(ctx, key, ListOptions{Limit: 2, Cursor: page.NextCursor})
	if err != nil || len(page2.Items) != 2 || page2.Items[0].ID == page.Items[1].ID {
		t.Fatal(page2, err)
	}
	if _, err := s.List(ctx, other, ListOptions{Cursor: page.NextCursor}); !errors.Is(err, ErrInvalidCursor) {
		t.Fatal(err)
	}
	if _, err := s.List(ctx, key, ListOptions{Cursor: page.NextCursor, Read: ReadRead}); !errors.Is(err, ErrInvalidCursor) {
		t.Fatal(err)
	}
	if err := s.Delete(ctx, other, item.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Delete(ctx, key, item.ID); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Insert(ctx, item); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, key, item.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := s.Insert(ctx, conflict); !errors.Is(err, ErrDeliveryConflict) {
		t.Fatal(err)
	}
}
