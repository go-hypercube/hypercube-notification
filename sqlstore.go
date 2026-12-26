package notification

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/database/sqltime"
	"github.com/go-hypercube/go-hypercube/migration"
)

// SQLStoreOptions bounds operations and supplies a deterministic UTC clock.
type SQLStoreOptions struct {
	// Timeout bounds each store operation.
	Timeout time.Duration
	// Clock supplies read and deletion instants.
	Clock func() time.Time
}

// SQLStore implements exact recipient scoped SQL inbox persistence.
type SQLStore struct {
	// db is borrowed and never closed here.
	db *sql.DB
	// dialect selects placeholder and native storage conventions.
	dialect database.Dialect
	// options contains immutable operation bounds.
	options SQLStoreOptions
}

// DefaultSQLStoreOptions supplies a ten second operation timeout.
func DefaultSQLStoreOptions() SQLStoreOptions {
	return SQLStoreOptions{Timeout: 10 * time.Second, Clock: time.Now}
}

// NewSQLStore validates configuration without acquiring connections.
func NewSQLStore(db *sql.DB, d database.Dialect, o SQLStoreOptions) (*SQLStore, error) {
	if db == nil || d.Validate() != nil || o.Timeout < 0 {
		return nil, ErrInvalidOptions
	}
	defaults := DefaultSQLStoreOptions()
	if o.Timeout == 0 {
		o.Timeout = defaults.Timeout
	}
	if o.Clock == nil {
		o.Clock = defaults.Clock
	}
	return &SQLStore{db: db, dialect: d, options: o}, nil
}

// Migrations returns the standalone inbox schema for the requested dialect.
func Migrations(d database.Dialect) ([]*migration.Migration, error) {
	if d.Validate() != nil {
		return nil, ErrInvalidOptions
	}
	id := "VARCHAR(36)"
	kind := "VARCHAR(64) COLLATE \"C\""
	recipient := "VARCHAR(255) COLLATE \"C\""
	data := "JSONB"
	suffix := ""
	if d == database.MySQL {
		kind = "VARBINARY(64)"
		recipient = "VARBINARY(255)"
		data = "JSON"
		suffix = " ENGINE=InnoDB"
	}
	if d == database.SQLite {
		id = "TEXT"
		kind = "TEXT COLLATE BINARY"
		recipient = "TEXT COLLATE BINARY"
		data = "TEXT CHECK(data IS NULL OR json_valid(data))"
	}
	timestamp := sqltime.Type(d)
	query := fmt.Sprintf(`CREATE TABLE notification_inbox (id %s PRIMARY KEY, notification_id %s NOT NULL, recipient_kind %s NOT NULL, recipient_id %s NOT NULL, notification_type VARCHAR(128) NOT NULL, locale VARCHAR(255) NOT NULL, data %s NULL, created_at %s NOT NULL, read_at %s NULL, deleted_at %s NULL, fingerprint VARCHAR(64) NOT NULL)%s`, id, id, kind, recipient, data, timestamp, timestamp, timestamp, suffix)
	return []*migration.Migration{{MigrationName: "001_notification_inbox", Up: []string{query, "CREATE INDEX notification_inbox_listing ON notification_inbox (recipient_kind, recipient_id, deleted_at, created_at, id)", "CREATE INDEX notification_inbox_unread ON notification_inbox (recipient_kind, recipient_id, deleted_at, read_at)"}, Down: []string{"DROP TABLE notification_inbox"}}}, nil
}

// validateItem checks immutable input and requires an initially unread complete owner.
func validateItem(i Item) error {
	if safeID(i.ID) == "invalid" || safeID(i.NotificationID) == "invalid" || !validRecipientKey(i.Recipient) || i.Recipient == (RecipientKey{}) || !validName(i.Type, 128) || !utf8.ValidString(i.Locale) || len(i.Locale) > 255 || i.CreatedAt.IsZero() || i.ReadAt != nil || len(i.Data) > 0 && (!utf8.Valid(i.Data) || !json.Valid(i.Data)) {
		return ErrRejected
	}
	return nil
}

// fingerprint normalizes UTC precision and JSON whitespace before hashing immutable content.
func fingerprint(i Item) (string, error) {
	i.CreatedAt = sqltime.Normalize(i.CreatedAt)
	i.ReadAt = nil
	if len(i.Data) == 0 {
		i.Data = json.RawMessage("null")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, i.Data); err != nil {
		return "", ErrRejected
	}
	i.Data = compact.Bytes()
	b, err := json.Marshal(i)
	if err != nil {
		return "", ErrRejected
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// query replaces private question-mark placeholders for PostgreSQL.
func (s *SQLStore) query(q string) string {
	if s.dialect != database.Postgres {
		return q
	}
	parts := strings.Split(q, "?")
	var b strings.Builder
	for i, part := range parts {
		if i > 0 {
			b.WriteString(s.dialect.Placeholder(i))
		}
		b.WriteString(part)
	}
	return b.String()
}

// joinRejected marks an immutable or validation failure as permanent.
func joinRejected(err error) error { return channelFailure(ErrRejected, err) }

// joinTransient marks an idempotent insertion infrastructure failure as retryable.
func joinTransient(err error) error { return channelFailure(ErrTransient, err) }

// errorsPermanentStore distinguishes semantic failures from insertion infrastructure errors.
func errorsPermanentStore(err error) bool {
	return errors.Is(err, ErrRejected) || errors.Is(err, ErrInvalidRecipient) || errors.Is(err, ErrDeliveryConflict)
}

// Insert ignores duplicate primary keys and verifies immutable content without changing state.
func (s *SQLStore) Insert(ctx context.Context, i Item) error {
	if err := validateItem(i); err != nil {
		return err
	}
	hash, err := fingerprint(i)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	q := "INSERT INTO notification_inbox (id,notification_id,recipient_kind,recipient_id,notification_type,locale,data,created_at,fingerprint) VALUES (?,?,?,?,?,?,?,?,?)"
	if s.dialect == database.MySQL {
		q += " ON DUPLICATE KEY UPDATE id=id"
	} else {
		q += " ON CONFLICT (id) DO NOTHING"
	}
	var data any
	if len(i.Data) > 0 {
		data = string(i.Data)
	}
	if _, err := s.db.ExecContext(ctx, s.query(q), i.ID, i.NotificationID, i.Recipient.Kind, i.Recipient.ID, i.Type, i.Locale, data, sqltime.Value(s.dialect, i.CreatedAt), hash); err != nil {
		return fmt.Errorf("notification inbox insert: %w", err)
	}
	var existing string
	if err := s.db.QueryRowContext(ctx, s.query("SELECT fingerprint FROM notification_inbox WHERE id=?"), i.ID).Scan(&existing); err != nil {
		return fmt.Errorf("notification inbox verify: %w", err)
	}
	if existing != hash {
		return ErrDeliveryConflict
	}
	return nil
}

// owner requires an explicit complete recipient key for every inbox read and mutation.
func owner(k RecipientKey) error {
	if k == (RecipientKey{}) || !validRecipientKey(k) {
		return ErrInvalidRecipient
	}
	return nil
}

// itemColumns contains the complete visible inbox projection.
const itemColumns = "id,notification_id,recipient_kind,recipient_id,notification_type,locale,data,created_at,read_at"

// rowScanner abstracts rows and single rows without retaining borrowed buffers.
type rowScanner interface {
	// Scan copies one row into detached destinations.
	Scan(...any) error
}

// scanItem copies JSON and timestamps from one SQL projection.
func scanItem(row rowScanner) (Item, error) {
	var i Item
	var data []byte
	err := row.Scan(&i.ID, &i.NotificationID, &i.Recipient.Kind, &i.Recipient.ID, &i.Type, &i.Locale, &data, sqltime.Scan(&i.CreatedAt), sqltime.ScanOptional(&i.ReadAt))
	i.Data = bytes.Clone(data)
	return i, err
}

// Get retrieves a visible row constrained by both exact recipient components.
func (s *SQLStore) Get(ctx context.Context, k RecipientKey, id string) (Item, error) {
	if err := owner(k); err != nil {
		return Item{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	i, err := scanItem(s.db.QueryRowContext(ctx, s.query("SELECT "+itemColumns+" FROM notification_inbox WHERE recipient_kind=? AND recipient_id=? AND id=? AND deleted_at IS NULL"), k.Kind, k.ID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Item{}, ErrNotFound
	}
	if err != nil {
		return Item{}, fmt.Errorf("notification inbox get: %w", err)
	}
	return i, nil
}

// inboxCursor is an opaque versioned continuation bound to owner and filter.
type inboxCursor struct {
	// Version selects the cursor schema.
	Version int
	// Recipient prevents accidental cross-inbox cursor reuse.
	Recipient RecipientKey
	// Read binds the selected read filter.
	Read ReadFilter
	// CreatedAt is the last returned item's normalized timestamp.
	CreatedAt time.Time
	// ID breaks creation-time ties.
	ID string
}

// List implements descending keyset pagination with a bounded extra row.
func (s *SQLStore) List(ctx context.Context, k RecipientKey, o ListOptions) (Page, error) {
	if err := owner(k); err != nil {
		return Page{}, err
	}
	if o.Limit < 0 || o.Limit > 200 {
		return Page{}, ErrInvalidOptions
	}
	if o.Limit == 0 {
		o.Limit = 50
	}
	if o.Read == "" {
		o.Read = ReadAll
	}
	if o.Read != ReadAll && o.Read != ReadRead && o.Read != ReadUnread {
		return Page{}, ErrInvalidOptions
	}
	q := "SELECT " + itemColumns + " FROM notification_inbox WHERE recipient_kind=? AND recipient_id=? AND deleted_at IS NULL"
	args := []any{k.Kind, k.ID}
	if o.Read == ReadRead {
		q += " AND read_at IS NOT NULL"
	}
	if o.Read == ReadUnread {
		q += " AND read_at IS NULL"
	}
	if o.Cursor != "" {
		var c inboxCursor
		if len(o.Cursor) > 4096 {
			return Page{}, ErrInvalidCursor
		}
		raw, err := base64.RawURLEncoding.DecodeString(o.Cursor)
		if err != nil || json.Unmarshal(raw, &c) != nil || c.Version != 1 || c.Recipient != k || c.Read != o.Read || c.CreatedAt.IsZero() || safeID(c.ID) == "invalid" {
			return Page{}, ErrInvalidCursor
		}
		q += " AND (created_at < ? OR (created_at = ? AND id < ?))"
		v := sqltime.Value(s.dialect, c.CreatedAt)
		args = append(args, v, v, c.ID)
	}
	q += " ORDER BY created_at DESC,id DESC LIMIT ?"
	args = append(args, o.Limit+1)
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, s.query(q), args...)
	if err != nil {
		return Page{}, fmt.Errorf("notification inbox list: %w", err)
	}
	defer rows.Close()
	p := Page{Items: []Item{}}
	for rows.Next() {
		i, err := scanItem(rows)
		if err != nil {
			return Page{}, fmt.Errorf("notification inbox scan: %w", err)
		}
		p.Items = append(p.Items, i)
	}
	if err := rows.Err(); err != nil {
		return Page{}, fmt.Errorf("notification inbox rows: %w", err)
	}
	if len(p.Items) > o.Limit {
		p.Items = p.Items[:o.Limit]
		last := p.Items[len(p.Items)-1]
		b, err := json.Marshal(inboxCursor{Version: 1, Recipient: k, Read: o.Read, CreatedAt: last.CreatedAt, ID: last.ID})
		if err != nil {
			return Page{}, ErrInvalidCursor
		}
		p.NextCursor = base64.RawURLEncoding.EncodeToString(b)
	}
	return p, nil
}

// UnreadCount counts only visible unread items for one exact owner.
func (s *SQLStore) UnreadCount(ctx context.Context, k RecipientKey) (int64, error) {
	if err := owner(k); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	var n int64
	err := s.db.QueryRowContext(ctx, s.query("SELECT COUNT(*) FROM notification_inbox WHERE recipient_kind=? AND recipient_id=? AND deleted_at IS NULL AND read_at IS NULL"), k.Kind, k.ID).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("notification inbox count: %w", err)
	}
	return n, nil
}

// mutate updates an owner scoped row and verifies existence when a driver reports no changed rows.
func (s *SQLStore) mutate(ctx context.Context, k RecipientKey, id, set string, args []any, deleted bool) error {
	if err := owner(k); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	q := "UPDATE notification_inbox SET " + set + " WHERE recipient_kind=? AND recipient_id=? AND id=?"
	if !deleted {
		q += " AND deleted_at IS NULL"
	}
	args = append(args, k.Kind, k.ID, id)
	res, err := s.db.ExecContext(ctx, s.query(q), args...)
	if err != nil {
		return fmt.Errorf("notification inbox update: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("notification inbox affected: %w", err)
	}
	if n > 0 {
		return nil
	}
	q = "SELECT id FROM notification_inbox WHERE recipient_kind=? AND recipient_id=? AND id=?"
	if !deleted {
		q += " AND deleted_at IS NULL"
	}
	var found string
	err = s.db.QueryRowContext(ctx, s.query(q), k.Kind, k.ID, id).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("notification inbox existence: %w", err)
	}
	return nil
}

// MarkRead preserves the first observed read timestamp until MarkUnread.
func (s *SQLStore) MarkRead(ctx context.Context, k RecipientKey, id string) error {
	return s.mutate(ctx, k, id, "read_at=COALESCE(read_at,?)", []any{sqltime.Value(s.dialect, s.options.Clock())}, false)
}

// MarkUnread clears visible read state for one exact owner.
func (s *SQLStore) MarkUnread(ctx context.Context, k RecipientKey, id string) error {
	return s.mutate(ctx, k, id, "read_at=NULL", nil, false)
}

// Delete clears content and preserves the immutable fingerprint and first tombstone time.
func (s *SQLStore) Delete(ctx context.Context, k RecipientKey, id string) error {
	return s.mutate(ctx, k, id, "deleted_at=COALESCE(deleted_at,?),data=NULL", []any{sqltime.Value(s.dialect, s.options.Clock())}, true)
}

// MarkAllRead changes only visible unread rows covered by this statement.
func (s *SQLStore) MarkAllRead(ctx context.Context, k RecipientKey) (int64, error) {
	if err := owner(k); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	res, err := s.db.ExecContext(ctx, s.query("UPDATE notification_inbox SET read_at=? WHERE recipient_kind=? AND recipient_id=? AND deleted_at IS NULL AND read_at IS NULL"), sqltime.Value(s.dialect, s.options.Clock()), k.Kind, k.ID)
	if err != nil {
		return 0, fmt.Errorf("notification inbox mark all: %w", err)
	}
	return res.RowsAffected()
}
