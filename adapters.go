package notification

import (
	"context"
	"encoding/json"
	"errors"
	"net/textproto"
	"unicode/utf8"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	mail "github.com/go-hypercube/hypercube-mail"
	sms "github.com/go-hypercube/hypercube-sms"
)

// MailChannelOptions supplies borrowed mail collaborators and explicit sender defaults.
type MailChannelOptions struct {
	// Transport submits completed mail without retrying.
	Transport mail.Transport
	// Renderer renders template requests synchronously.
	Renderer mail.Renderer
	// From fills an absent builder sender.
	From mail.Address
}

// SMSChannelOptions supplies a borrowed SMS transport and sender default.
type SMSChannelOptions struct {
	// Transport submits one completed message.
	Transport sms.Transport
	// From fills an absent builder sender.
	From string
}

// mailChannel adapts typed mail builders to immutable versioned JSON.
type mailChannel struct {
	// options contains borrowed dependencies and immutable sender defaults.
	options MailChannelOptions
}

// mailPayload captures completed mail, including byte backed attachments.
type mailPayload struct {
	// Version selects the payload schema.
	Version int `json:"version"`
	// Message is fully rendered and addressed.
	Message mail.Message `json:"message"`
}

// NewMailChannel validates collaborators without I/O.
func NewMailChannel(o MailChannelOptions) (Channel, error) {
	if nilValue(o.Transport) || (o.From != (mail.Address{}) && (mail.Message{From: o.From, To: []mail.Address{{Address: "validation@example.com"}}, Text: "validation"}).Validate() != nil) {
		return nil, ErrInvalidOptions
	}
	return &mailChannel{options: o}, nil
}

// ID identifies the replaceable built-in mail adapter.
func (*mailChannel) ID() ChannelID { return ChannelMail }

// Prepare renders and validates final mail metadata before serialization.
func (c *mailChannel) Prepare(ctx context.Context, n Notification, r Recipient, d Delivery) (json.RawMessage, error) {
	b, ok := n.(MailNotification)
	if !ok {
		return nil, ErrUnsupportedNotification
	}
	v, err := b.ToMail(ctx, r)
	if err != nil {
		return nil, err
	}
	m := v.Message
	if len(m.To)+len(m.Cc)+len(m.Bcc) == 0 {
		if r.Routes.Mail == nil {
			return nil, ErrNoRoute
		}
		m.To = []mail.Address{*r.Routes.Mail}
	}
	if m.From == (mail.Address{}) {
		m.From = c.options.From
	}
	if v.Template != nil {
		if nilValue(c.options.Renderer) || m.Subject != "" || m.Text != "" || m.HTML != "" {
			return nil, ErrRejected
		}
		t := *v.Template
		if t.Locale != "" && t.Locale != d.Locale {
			return nil, ErrRejected
		}
		t.Locale = d.Locale
		content, e := c.options.Renderer.Render(ctx, t)
		if e != nil {
			return nil, e
		}
		m.Subject = content.Subject
		m.Text = content.Text
		m.HTML = content.HTML
	}
	if m.Date.IsZero() {
		m.Date = d.CreatedAt
	}
	if m.MessageID == "" {
		m.MessageID = "<" + d.ID + "@notification.hypercube.invalid>"
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(mailPayload{Version: 1, Message: m})
}

// Deliver submits only validated completed mail from a versioned snapshot.
func (c *mailChannel) Deliver(ctx context.Context, _ Delivery, p json.RawMessage) error {
	var v mailPayload
	if json.Unmarshal(p, &v) != nil || v.Version != 1 || v.Message.Validate() != nil || v.Message.Date.IsZero() || v.Message.MessageID == "" {
		return ErrInvalidSnapshot
	}
	return mailFailure(c.options.Transport.Send(ctx, v.Message))
}

// mailFailure recognizes definitive SMTP rejections and treats other transport errors as uncertain.
func mailFailure(err error) error {
	if err == nil {
		return nil
	}
	var smtp *textproto.Error
	if errors.As(err, &smtp) {
		if smtp.Code >= 400 && smtp.Code < 500 {
			return channelFailure(ErrTransient, err)
		}
		if smtp.Code >= 500 && smtp.Code < 600 {
			return channelFailure(ErrRejected, err)
		}
	}
	return channelFailure(ErrSubmissionUncertain, err)
}

// smsChannel captures completed SMS content.
type smsChannel struct {
	// options supplies immutable defaults and a borrowed transport.
	options SMSChannelOptions
}

// smsPayload contains the completed SMS schema.
type smsPayload struct {
	// Version selects the payload schema.
	Version int `json:"version"`
	// Message contains final addressing and content.
	Message sms.Message `json:"message"`
}

// NewSMSChannel validates a borrowed transport without I/O.
func NewSMSChannel(o SMSChannelOptions) (Channel, error) {
	if nilValue(o.Transport) || (o.From != "" && (sms.Message{From: o.From, To: "+123456789", Body: "validation"}).Validate() != nil) {
		return nil, ErrInvalidOptions
	}
	return &smsChannel{options: o}, nil
}

// ID identifies the replaceable SMS adapter.
func (*smsChannel) ID() ChannelID { return ChannelSMS }

// Prepare applies explicit defaults and validates SMS content before encoding.
func (c *smsChannel) Prepare(ctx context.Context, n Notification, r Recipient, _ Delivery) (json.RawMessage, error) {
	b, ok := n.(SMSNotification)
	if !ok {
		return nil, ErrUnsupportedNotification
	}
	m, err := b.ToSMS(ctx, r)
	if err != nil {
		return nil, err
	}
	if m.To == "" {
		m.To = r.Routes.SMS
	}
	if m.To == "" {
		return nil, ErrNoRoute
	}
	if m.From == "" {
		m.From = c.options.From
	}
	if err := m.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(smsPayload{Version: 1, Message: m})
}

// Deliver validates snapshots and maps provider classifications with uncertainty first.
func (c *smsChannel) Deliver(ctx context.Context, _ Delivery, p json.RawMessage) error {
	var v smsPayload
	if json.Unmarshal(p, &v) != nil || v.Version != 1 || v.Message.Validate() != nil {
		return ErrInvalidSnapshot
	}
	err := c.options.Transport.Send(ctx, v.Message)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, sms.ErrSubmissionUncertain):
		return channelFailure(ErrSubmissionUncertain, err)
	case errors.Is(err, sms.ErrProviderRetryable):
		return channelFailure(ErrTransient, err)
	case errors.Is(err, sms.ErrProviderRejected), errors.Is(err, sms.ErrInvalidMessage):
		return channelFailure(ErrRejected, err)
	default:
		return channelFailure(ErrSubmissionUncertain, err)
	}
}

// broadcastChannel publishes independently built, completed envelopes.
type broadcastChannel struct {
	// publisher is borrowed and never closed here.
	publisher broadcast.Publisher
}

// broadcastPayload captures a completed broadcast event.
type broadcastPayload struct {
	// Version selects the payload schema.
	Version int `json:"version"`
	// Event contains final routing and correlation data.
	Event broadcast.Event `json:"event"`
}

// broadcastData wraps independently built application data with correlation metadata.
type broadcastData struct {
	// NotificationID correlates sibling deliveries.
	NotificationID string `json:"notification_id"`
	// DeliveryID is the stable broadcast delivery UUID.
	DeliveryID string `json:"delivery_id"`
	// Type identifies the application notification.
	Type string `json:"type"`
	// Locale is the resolved locale.
	Locale string `json:"locale"`
	// InboxID optionally correlates a selected database sibling.
	InboxID string `json:"inbox_id,omitempty"`
	// Data contains independently built application JSON.
	Data json.RawMessage `json:"data"`
}

// NewBroadcastChannel validates a borrowed publisher without I/O.
func NewBroadcastChannel(p broadcast.Publisher) (Channel, error) {
	if nilValue(p) {
		return nil, ErrInvalidOptions
	}
	return &broadcastChannel{publisher: p}, nil
}

// ID identifies the replaceable broadcast adapter.
func (*broadcastChannel) ID() ChannelID { return ChannelBroadcast }

// Prepare completes the event and captures correlation without requiring inbox insertion.
func (c *broadcastChannel) Prepare(ctx context.Context, n Notification, r Recipient, d Delivery) (json.RawMessage, error) {
	b, ok := n.(BroadcastNotification)
	if !ok {
		return nil, ErrUnsupportedNotification
	}
	m, err := b.ToBroadcast(ctx, r)
	if err != nil {
		return nil, err
	}
	if m.Channel == "" {
		m.Channel = r.Routes.Broadcast
	}
	if m.Channel == "" {
		return nil, ErrNoRoute
	}
	if m.Name == "" {
		m.Name = d.Type
	}
	if !utf8.Valid(m.Data) || !json.Valid(m.Data) {
		return nil, ErrRejected
	}
	data, err := json.Marshal(broadcastData{NotificationID: d.NotificationID, DeliveryID: d.ID, Type: d.Type, Locale: d.Locale, InboxID: d.InboxID, Data: m.Data})
	if err != nil {
		return nil, ErrRejected
	}
	e := broadcast.Event{ID: d.ID, Channel: m.Channel, Name: m.Name, Time: d.CreatedAt, Data: data}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(broadcastPayload{Version: 1, Event: e})
}

// Deliver validates and classifies a single publication without automatic retry.
func (c *broadcastChannel) Deliver(ctx context.Context, d Delivery, p json.RawMessage) error {
	var v broadcastPayload
	if json.Unmarshal(p, &v) != nil || v.Version != 1 || v.Event.ID != d.ID || v.Event.Validate() != nil {
		return ErrInvalidSnapshot
	}
	err := c.publisher.Publish(ctx, v.Event)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, broadcast.ErrSubmissionUncertain):
		return channelFailure(ErrSubmissionUncertain, err)
	case errors.Is(err, broadcast.ErrUnavailable):
		return channelFailure(ErrTransient, err)
	case errors.Is(err, broadcast.ErrRejected), errors.Is(err, broadcast.ErrInvalidEvent), errors.Is(err, broadcast.ErrTooLarge), errors.Is(err, broadcast.ErrClosed):
		return channelFailure(ErrRejected, err)
	default:
		return channelFailure(ErrSubmissionUncertain, err)
	}
}

// ValidateQueuedDelivery checks the default mail sender and transport without rendering or I/O.
func (c *mailChannel) ValidateQueuedDelivery() error {
	if nilValue(c.options.Transport) {
		return ErrInvalidOptions
	}
	if err := (mail.Message{From: c.options.From, To: []mail.Address{{Address: "validation@example.com"}}, Text: "validation"}).Validate(); err != nil {
		return channelFailure(ErrInvalidOptions, err)
	}
	return nil
}

// ValidateQueuedDelivery checks the default SMS sender and transport without rendering or I/O.
func (c *smsChannel) ValidateQueuedDelivery() error {
	if nilValue(c.options.Transport) {
		return ErrInvalidOptions
	}
	if err := (sms.Message{From: c.options.From, To: "+123456789", Body: "validation"}).Validate(); err != nil {
		return channelFailure(ErrInvalidOptions, err)
	}
	return nil
}
