package notification

import (
	"context"
	"encoding/json"
	"time"
)

// Item is a detached, recipient scoped inbox entry.
type Item struct {
	// ID is the database delivery UUID.
	ID string
	// NotificationID correlates selected sibling deliveries.
	NotificationID string
	// Recipient is the exact inbox owner.
	Recipient RecipientKey
	// Type is the application notification name.
	Type string
	// Locale is the resolved locale.
	Locale string
	// Data is independent application JSON; nil means JSON null.
	Data json.RawMessage
	// CreatedAt is the UTC creation instant.
	CreatedAt time.Time
	// ReadAt is the first read instant since the last mark unread.
	ReadAt *time.Time
}

// ReadFilter restricts listing to a read state.
type ReadFilter string

const (
	// ReadAll includes every visible item.
	ReadAll ReadFilter = "all"
	// ReadUnread includes only unread items.
	ReadUnread ReadFilter = "unread"
	// ReadRead includes only read items.
	ReadRead ReadFilter = "read"
)

// ListOptions configures bounded keyset pagination.
type ListOptions struct {
	// Limit defaults to 50 and must not exceed 200.
	Limit int
	// Cursor is an opaque scoped continuation position.
	Cursor string
	// Read defaults to ReadAll.
	Read ReadFilter
}

// Page contains one detached inbox page.
type Page struct {
	// Items contains visible entries in descending creation and UUID order.
	Items []Item
	// NextCursor is empty at the end of the current selection.
	NextCursor string
}

// Store guarantees exact recipient isolation, idempotent insertion and preserved deletion/read state.
type Store interface {
	// Insert accepts identical redelivery without overwriting existing state.
	Insert(context.Context, Item) error
	// Get returns one visible owner-scoped entry.
	Get(context.Context, RecipientKey, string) (Item, error)
	// List returns bounded owner-scoped entries.
	List(context.Context, RecipientKey, ListOptions) (Page, error)
	// UnreadCount counts visible unread entries.
	UnreadCount(context.Context, RecipientKey) (int64, error)
	// MarkRead preserves the first read time.
	MarkRead(context.Context, RecipientKey, string) error
	// MarkUnread clears read state.
	MarkUnread(context.Context, RecipientKey, string) error
	// MarkAllRead changes visible unread entries covered by its statement.
	MarkAllRead(context.Context, RecipientKey) (int64, error)
	// Delete retains a tombstone preventing resurrection.
	Delete(context.Context, RecipientKey, string) error
}

// databaseChannel stores only independently built database JSON.
type databaseChannel struct {
	// store is borrowed and supplies idempotent insertion.
	store Store
}

// databasePayload captures an initially unread inbox item.
type databasePayload struct {
	// Version selects the payload schema.
	Version int `json:"version"`
	// Item contains immutable owner-scoped content.
	Item Item `json:"item"`
}

// NewDatabaseChannel validates a borrowed store without I/O.
func NewDatabaseChannel(s Store) (Channel, error) {
	if nilValue(s) {
		return nil, ErrInvalidOptions
	}
	return &databaseChannel{store: s}, nil
}

// ID identifies the replaceable database adapter.
func (*databaseChannel) ID() ChannelID { return ChannelDatabase }

// Prepare skips anonymous recipients before invoking a database builder.
func (c *databaseChannel) Prepare(ctx context.Context, n Notification, r Recipient, d Delivery) (json.RawMessage, error) {
	if r.Key == (RecipientKey{}) {
		return nil, ErrNoRoute
	}
	b, ok := n.(DatabaseNotification)
	if !ok {
		return nil, ErrUnsupportedNotification
	}
	data, err := b.ToDatabase(ctx, r)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		data = json.RawMessage("null")
	}
	if !json.Valid(data) {
		return nil, ErrRejected
	}
	return json.Marshal(databasePayload{Version: 1, Item: Item{ID: d.ID, NotificationID: d.NotificationID, Recipient: r.Key, Type: d.Type, Locale: d.Locale, Data: data, CreatedAt: d.CreatedAt}})
}

// Deliver relies on idempotent insertion to permit infrastructure retries.
func (c *databaseChannel) Deliver(ctx context.Context, d Delivery, p json.RawMessage) error {
	var v databasePayload
	if json.Unmarshal(p, &v) != nil || v.Version != 1 || v.Item.ID != d.ID || v.Item.NotificationID != d.NotificationID || v.Item.Recipient != d.Recipient || v.Item.Type != d.Type || v.Item.Locale != d.Locale || !v.Item.CreatedAt.Equal(d.CreatedAt) || validateItem(v.Item) != nil {
		return ErrInvalidSnapshot
	}
	err := c.store.Insert(ctx, v.Item)
	if err == nil {
		return nil
	}
	if errorsPermanentStore(err) {
		return joinRejected(err)
	}
	return joinTransient(err)
}
