// Package examples demonstrates notification integration with application-owned resources.
package examples

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/job"
	broadcast "github.com/go-hypercube/hypercube-broadcast"
	"github.com/go-hypercube/hypercube-broadcast/sse"
	mail "github.com/go-hypercube/hypercube-mail"
	notification "github.com/go-hypercube/hypercube-notification"
)

// Welcome is an application notification with independent mail and inbox content.
type Welcome struct {
	// Name supplies immutable builder input for this invocation.
	Name string
}

// Type is independent of the Go type name.
func (Welcome) Type() string { return "account.welcome" }

// Channels chooses inbox only for recipients with a stable identity.
func (Welcome) Channels(_ context.Context, r notification.Recipient) ([]notification.ChannelID, error) {
	ids := []notification.ChannelID{notification.ChannelMail}
	if r.Key != (notification.RecipientKey{}) {
		ids = append(ids, notification.ChannelDatabase)
	}
	return ids, nil
}

// ToMail builds rendered content; the channel supplies captured sender defaults.
func (n Welcome) ToMail(context.Context, notification.Recipient) (notification.MailMessage, error) {
	return notification.MailMessage{Message: mail.Message{Subject: "Welcome", Text: "Welcome, " + n.Name}}, nil
}

// ToDatabase independently builds inbox JSON.
func (n Welcome) ToDatabase(context.Context, notification.Recipient) (json.RawMessage, error) {
	return json.Marshal(struct {
		Name string `json:"name"`
	}{n.Name})
}

// Immediate delivers to an on-demand address without requiring an application user model.
func Immediate(ctx context.Context, transport mail.Transport) (notification.Report, error) {
	channel, err := notification.NewMailChannel(notification.MailChannelOptions{Transport: transport, From: mail.Address{Address: "sender@example.com"}})
	if err != nil {
		return notification.Report{}, err
	}
	service, err := notification.NewService(notification.Options{Channels: []notification.Channel{channel}})
	if err != nil {
		return notification.Report{}, err
	}
	return service.SendNow(ctx, Welcome{Name: "Sam"}, []notification.Recipient{notification.OnDemand(notification.Routes{Mail: &mail.Address{Address: "sam@example.com"}}, "en")}, notification.SendOptions{})
}

// Queued registers protected host jobs and enqueues snapshots. The host must already
// have a configured JOB_PAYLOAD_* protector. Start host.Worker for notifications
// under the application's cancellable lifetime and join it before host shutdown.
func Queued(ctx context.Context, host *app.App, channels []notification.Channel, r notification.Recipient) (notification.Report, error) {
	service, err := notification.NewService(notification.Options{Channels: channels, Dispatcher: host, Queue: notification.QueueOptions{Enabled: true}})
	if err != nil {
		return notification.Report{}, err
	}
	for _, j := range service.Jobs() {
		if err := host.RegisterJob(j); err != nil {
			return notification.Report{}, err
		}
	}
	return service.Queue(ctx, Welcome{Name: "Sam"}, []notification.Recipient{r}, notification.SendOptions{Dispatch: job.DispatchConfig{}})
}

// Inbox reads and marks items for an application-authorized exact recipient key.
// Apply notification.Migrations through the host migration runner before use.
func Inbox(ctx context.Context, db *sql.DB, d database.Dialect, key notification.RecipientKey) (notification.Page, error) {
	store, err := notification.NewSQLStore(db, d, notification.SQLStoreOptions{})
	if err != nil {
		return notification.Page{}, err
	}
	page, err := store.List(ctx, key, notification.ListOptions{Read: notification.ReadUnread})
	if err != nil {
		return page, err
	}
	for _, item := range page.Items {
		if err := store.MarkRead(ctx, key, item.ID); err != nil {
			return page, err
		}
	}
	return page, nil
}

// PrivateGateway uses existing broadcast authentication and authorization facilities.
// Inject the application's real callbacks; notifications add no authentication policy.
// Mount the returned handler, call Start with the host lifetime, then Close on shutdown.
func PrivateGateway(f broadcast.Fanout, authenticate sse.AuthenticateFunc, authorize sse.AuthorizeFunc) (*sse.Gateway, error) {
	return sse.New(f, sse.Options{Authenticate: authenticate, Authorize: authorize, CheckOrigin: func(_ context.Context, r *http.Request) error {
		if r.Header.Get("Origin") != "https://app.example.com" {
			return broadcast.ErrRejected
		}
		return nil
	}})
}

// PrivateNotice publishes to an application-authorized exact private channel.
type PrivateNotice struct{}

// Type names the application event.
func (PrivateNotice) Type() string { return "inbox.changed" }

// Channels selects publication independently of inbox insertion.
func (PrivateNotice) Channels(context.Context, notification.Recipient) ([]notification.ChannelID, error) {
	return []notification.ChannelID{notification.ChannelBroadcast}, nil
}

// ToBroadcast supplies independent application data; the route selects the exact channel.
func (PrivateNotice) ToBroadcast(context.Context, notification.Recipient) (notification.BroadcastMessage, error) {
	return notification.BroadcastMessage{Data: json.RawMessage(`{"refresh":true}`)}, nil
}

// PublishPrivate captures a private route for a known application recipient.
func PublishPrivate(ctx context.Context, p broadcast.Publisher, key notification.RecipientKey) (notification.Report, error) {
	channel, err := notification.NewBroadcastChannel(p)
	if err != nil {
		return notification.Report{}, err
	}
	service, err := notification.NewService(notification.Options{Channels: []notification.Channel{channel}})
	if err != nil {
		return notification.Report{}, err
	}
	return service.SendNow(ctx, PrivateNotice{}, []notification.Recipient{{Key: key, Routes: notification.Routes{Broadcast: "private.user." + key.ID}}}, notification.SendOptions{})
}

// AuditNotification is an application's typed builder contract for its custom adapter.
type AuditNotification interface {
	// ToAudit builds independent audit JSON.
	ToAudit(context.Context, notification.Recipient) (json.RawMessage, error)
}

// AuditChannel demonstrates a versioned custom adapter with explicit classification.
type AuditChannel struct {
	// Write must honor cancellation and return ErrRejected, ErrTransient or
	// ErrSubmissionUncertain where known; other external failures are uncertain.
	Write func(context.Context, notification.Delivery, json.RawMessage) error
}

// ID supplies a valid custom registry identifier.
func (AuditChannel) ID() notification.ChannelID { return "audit" }

// Prepare invokes the typed builder synchronously and serializes its versioned payload.
func (AuditChannel) Prepare(ctx context.Context, n notification.Notification, r notification.Recipient, _ notification.Delivery) (json.RawMessage, error) {
	builder, ok := n.(AuditNotification)
	if !ok {
		return nil, notification.ErrUnsupportedNotification
	}
	data, err := builder.ToAudit(ctx, r)
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		Version int             `json:"version"`
		Data    json.RawMessage `json:"data"`
	}{1, data})
}

// Deliver validates a known schema before calling the borrowed external writer.
func (c AuditChannel) Deliver(ctx context.Context, d notification.Delivery, p json.RawMessage) error {
	var v struct {
		Version int             `json:"version"`
		Data    json.RawMessage `json:"data"`
	}
	if json.Unmarshal(p, &v) != nil || v.Version != 1 || !json.Valid(v.Data) {
		return notification.ErrInvalidSnapshot
	}
	if c.Write == nil {
		return fmt.Errorf("audit writer: %w", notification.ErrRejected)
	}
	return c.Write(ctx, d, v.Data)
}

// Worker runs existing host execution under caller-owned cancellation. The caller
// joins this call before shutting down the host. Call once per selected queue name.
func Worker(ctx context.Context, host *app.App, queueName string) error {
	return host.Worker(ctx, app.WorkerOptions{QueueName: queueName})
}
