// Package notification prepares independent snapshots for synchronous and encrypted queued delivery.
package notification

import (
	"context"
	"encoding/json"
	"time"

	"github.com/go-hypercube/go-hypercube/observe"

	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/i18n"
	"github.com/go-hypercube/go-hypercube/job"
	mail "github.com/go-hypercube/hypercube-mail"
	sms "github.com/go-hypercube/hypercube-sms"
)

// RecipientKey describes notification recipientkey values.
type RecipientKey struct {
	// Kind is the application identity namespace.
	Kind string
	// ID is the exact application identifier.
	ID string
}

// Routes describes notification routes values.
type Routes struct {
	// Mail is the fallback mail destination.
	Mail *mail.Address
	// SMS is the fallback SMS destination.
	SMS string
	// Broadcast is the fallback publication channel.
	Broadcast string
	// SlackWebhook is the secret incoming webhook URL.
	SlackWebhook string
	// Custom contains application channel routes.
	Custom map[ChannelID]json.RawMessage
}

// Recipient describes notification recipient values.
type Recipient struct {
	// Key identifies an inbox owner; zero means on demand.
	Key RecipientKey
	// Locale is the preferred locale.
	Locale string
	// Routes contains fallback destinations.
	Routes Routes
	// Data is builder input and is never retained.
	Data any
}

// MailMessage describes notification mailmessage values.
type MailMessage struct {
	// Message contains addressing and optional rendered content.
	Message mail.Message
	// Template optionally selects content to render during preparation.
	Template *mail.Template
}

// BroadcastMessage describes notification broadcastmessage values.
type BroadcastMessage struct {
	// Channel selects the exact destination.
	Channel string
	// Name selects the application event name.
	Name string
	// Data contains independently built application JSON.
	Data json.RawMessage
}

// SlackMessage describes notification slackmessage values.
type SlackMessage struct {
	// WebhookURL contains the secret destination.
	WebhookURL string
	// Text contains fallback text.
	Text string
	// Blocks optionally contains Slack blocks.
	Blocks json.RawMessage
	// ThreadTS optionally selects a thread.
	ThreadTS string
}

// Delivery describes notification delivery values.
type Delivery struct {
	// NotificationID correlates an invocation.
	NotificationID string
	// ID identifies this immutable attempt across retries.
	ID string
	// Type identifies the application notification.
	Type string
	// Recipient identifies the inbox owner.
	Recipient RecipientKey
	// Channel selects the registered adapter.
	Channel ChannelID
	// Locale is the matched locale.
	Locale string
	// CreatedAt is the UTC preparation time.
	CreatedAt time.Time
	// ExpiresAt bounds eligibility; zero means no expiry.
	ExpiresAt time.Time
	// InboxID correlates a selected database delivery.
	InboxID string
}

// QueueOptions describes notification queueoptions values.
type QueueOptions struct {
	// Enabled explicitly enables encrypted dispatch.
	Enabled bool
	// QueueName is the default queue.
	QueueName string
	// ChannelQueues overrides queue names by channel.
	ChannelQueues map[ChannelID]string
	// VisibilityTimeout bounds a registered job lease.
	VisibilityTimeout time.Duration
	// RetryPolicy controls known transient retries.
	RetryPolicy job.RetryPolicy
}

// Options describes notification options values.
type Options struct {
	// Instrumentation receives value-only operation telemetry; nil disables standalone observation.
	Instrumentation observe.Instrumentation
	// Channels contains unique replaceable adapters.
	Channels []Channel
	// Dispatcher is borrowed for encrypted queued dispatch.
	Dispatcher Dispatcher
	// Translator optionally overrides the context translator.
	Translator *i18n.Translator
	// Events receives metadata observations.
	Events *event.Client
	// Timeout bounds each collaborator call.
	Timeout time.Duration
	// MaxSnapshotBytes bounds the complete serialized envelope.
	MaxSnapshotBytes int
	// Queue configures registered delivery jobs.
	Queue QueueOptions
	// Clock supplies the current time.
	Clock func() time.Time
}

// SendOptions describes notification sendoptions values.
type SendOptions struct {
	// Noop queues a fully prepared snapshot that workers acknowledge without provider submission.
	Noop bool
	// ExpiresAt sets delivery expiry.
	ExpiresAt time.Time
	// Dispatch sets delay and visibility for queued delivery.
	Dispatch job.DispatchConfig
}

// Result describes notification result values.
type Result struct {
	// RecipientIndex is the input recipient position.
	RecipientIndex int
	// Delivery contains stable correlation metadata.
	Delivery Delivery
	// Phase identifies the final operation phase.
	Phase Phase
	// Status records the invocation outcome.
	Status Status
	// Reason describes intentional non-delivery.
	Reason Reason
	// Error contains a classified failure, when present.
	Error *DeliveryError
}

// Report describes notification report values.
type Report struct {
	// NotificationID correlates all invocation results.
	NotificationID string
	// Results contains detached outcomes in input order.
	Results []Result
}

// LifecycleEvent describes notification lifecycleevent values.
type LifecycleEvent struct {
	// Operation contains safe operation metadata.
	Operation event.Operation
	// NotificationID correlates the invocation.
	NotificationID string
	// DeliveryID correlates the delivery.
	DeliveryID string
	// Type identifies the notification.
	Type string
	// Channel identifies the adapter.
	Channel ChannelID
	// Phase identifies the operation phase.
	Phase Phase
	// DeliveryStatus records the outcome.
	DeliveryStatus Status
	// Reason records intentional non-delivery.
	Reason Reason
	// Failure records classification without raw errors.
	Failure FailureKind
}

// ChannelID identifies a notification channelid.
type ChannelID string

const (
	// ChannelMail identifies mail.
	ChannelMail ChannelID = "mail"
	// ChannelSMS identifies sms.
	ChannelSMS ChannelID = "sms"
	// ChannelBroadcast identifies broadcast.
	ChannelBroadcast ChannelID = "broadcast"
	// ChannelDatabase identifies database.
	ChannelDatabase ChannelID = "database"
	// ChannelSlack identifies slack.
	ChannelSlack ChannelID = "slack"
)

// Status identifies a notification status.
type Status string

const (
	// StatusSent records positive submission acknowledgment, not end-recipient receipt.
	StatusSent Status = "sent"
	// StatusQueued identifies queued.
	StatusQueued Status = "queued"
	// StatusSkipped identifies skipped.
	StatusSkipped Status = "skipped"
	// StatusSuppressed identifies suppressed.
	StatusSuppressed Status = "suppressed"
	// StatusExpired identifies expired.
	StatusExpired Status = "expired"
	// StatusFailed identifies failed.
	StatusFailed Status = "failed"
	// StatusUncertain identifies uncertain.
	StatusUncertain Status = "uncertain"
	// StatusEnqueueUncertain identifies enqueue_uncertain.
	StatusEnqueueUncertain Status = "enqueue_uncertain"
)

// Phase identifies a notification phase.
type Phase string

const (
	// PhaseRouting identifies routing.
	PhaseRouting Phase = "routing"
	// PhasePrepare identifies prepare.
	PhasePrepare Phase = "prepare"
	// PhaseEnqueue identifies enqueue.
	PhaseEnqueue Phase = "enqueue"
	// PhaseDeliver identifies deliver.
	PhaseDeliver Phase = "deliver"
)

// FailureKind identifies a notification failurekind.
type FailureKind string

const (
	// FailurePermanent identifies permanent.
	FailurePermanent FailureKind = "permanent"
	// FailureTransient identifies transient.
	FailureTransient FailureKind = "transient"
	// FailureUncertain identifies uncertain.
	FailureUncertain FailureKind = "uncertain"
)

// Reason identifies a notification reason.
type Reason string

const (
	// ReasonNone identifies no special reason.
	ReasonNone Reason = ""
	// ReasonNoChannels identifies no_channels.
	ReasonNoChannels Reason = "no_channels"
	// ReasonNoRoute identifies no_route.
	ReasonNoRoute Reason = "no_route"
	// ReasonMissingRecipientKey identifies missing_recipient_key.
	ReasonMissingRecipientKey Reason = "missing_recipient_key"
	// ReasonSuppressed identifies suppressed.
	ReasonSuppressed Reason = "suppressed"
	// ReasonExpired identifies expired.
	ReasonExpired Reason = "expired"
)

// Notification defines the replaceable notification contract. Calls must honor cancellation and support concurrency.
type Notification interface {
	// Type performs the corresponding notification operation.
	Type() string
	// Channels performs the corresponding notification operation.
	Channels(context.Context, Recipient) ([]ChannelID, error)
}

// Queueable defines the replaceable queueable contract. Calls must honor cancellation and support concurrency.
type Queueable interface {
	// ShouldQueue performs the corresponding notification operation.
	ShouldQueue() bool
}

// Suppressor defines the replaceable suppressor contract. Calls must honor cancellation and support concurrency.
type Suppressor interface {
	// ShouldSend performs the corresponding notification operation.
	ShouldSend(context.Context, Recipient, ChannelID) (bool, error)
}

// Channel prepares and executes immutable channel snapshots. Implementations must
// support concurrent cancellable calls and must not retain preparation inputs or
// delivery payloads after returning. Custom adapters own their versioned JSON schema.
type Channel interface {
	// ID performs the corresponding notification operation.
	ID() ChannelID
	// Prepare performs the corresponding notification operation.
	Prepare(context.Context, Notification, Recipient, Delivery) (json.RawMessage, error)
	// Deliver performs the corresponding notification operation.
	Deliver(context.Context, Delivery, json.RawMessage) error
}

// Dispatcher defines the replaceable dispatcher contract. Calls must honor cancellation and support concurrency.
type Dispatcher interface {
	// Dispatch performs the corresponding notification operation.
	Dispatch(context.Context, string, []byte, job.DispatchConfig) error
}

// Sender defines the replaceable sender contract. Calls must honor cancellation and support concurrency.
type Sender interface {
	// Send performs the corresponding notification operation.
	Send(context.Context, Notification, []Recipient, SendOptions) (Report, error)
	// SendNow performs the corresponding notification operation.
	SendNow(context.Context, Notification, []Recipient, SendOptions) (Report, error)
	// Queue performs the corresponding notification operation.
	Queue(context.Context, Notification, []Recipient, SendOptions) (Report, error)
}

// MailNotification defines the replaceable mailnotification contract. Calls must honor cancellation and support concurrency.
type MailNotification interface {
	// ToMail performs the corresponding notification operation.
	ToMail(context.Context, Recipient) (MailMessage, error)
}

// SMSNotification defines the replaceable smsnotification contract. Calls must honor cancellation and support concurrency.
type SMSNotification interface {
	// ToSMS performs the corresponding notification operation.
	ToSMS(context.Context, Recipient) (sms.Message, error)
}

// BroadcastNotification defines the replaceable broadcastnotification contract. Calls must honor cancellation and support concurrency.
type BroadcastNotification interface {
	// ToBroadcast performs the corresponding notification operation.
	ToBroadcast(context.Context, Recipient) (BroadcastMessage, error)
}

// DatabaseNotification defines the replaceable databasenotification contract. Calls must honor cancellation and support concurrency.
type DatabaseNotification interface {
	// ToDatabase performs the corresponding notification operation.
	ToDatabase(context.Context, Recipient) (json.RawMessage, error)
}

// SlackNotification defines the replaceable slacknotification contract. Calls must honor cancellation and support concurrency.
type SlackNotification interface {
	// ToSlack performs the corresponding notification operation.
	ToSlack(context.Context, Recipient) (SlackMessage, error)
}

// OnDemand constructs a recipient without a persistent identity.
func OnDemand(routes Routes, locale string) Recipient {
	return Recipient{Routes: routes, Locale: locale}
}

// QueueChannelValidator validates default senders and transports without rendering or I/O.
type QueueChannelValidator interface {
	// ValidateQueuedDelivery checks that queued content can use this channel.
	ValidateQueuedDelivery() error
}
