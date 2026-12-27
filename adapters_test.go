package notification

import (
	"context"
	"encoding/json"
	"errors"
	"net/textproto"
	"testing"

	mail "github.com/go-hypercube/hypercube-mail"
	sms "github.com/go-hypercube/hypercube-sms"
)

// smsNotice builds the SMS fixture.
type smsNotice struct {
	// testNotification supplies the application name and routing.
	testNotification
}

// ToSMS supplies content without a sender or destination.
func (smsNotice) ToSMS(context.Context, Recipient) (sms.Message, error) {
	return sms.Message{Body: "fixture"}, nil
}

// TestSMSPreparationAndUncertainty verifies sender capture and uncertainty precedence.
func TestSMSPreparationAndUncertainty(t *testing.T) {
	var got sms.Message
	c, e := NewSMSChannel(SMSChannelOptions{From: "Example", Transport: sms.TransportFunc(func(_ context.Context, m sms.Message) error {
		got = m
		return errors.Join(sms.ErrProviderRetryable, sms.ErrSubmissionUncertain)
	})})
	if e != nil {
		t.Fatal(e)
	}
	s, _ := NewService(Options{Channels: []Channel{c}})
	r, e := s.SendNow(t.Context(), smsNotice{testNotification{[]ChannelID{ChannelSMS}}}, []Recipient{OnDemand(Routes{SMS: "+123456789"}, "")}, SendOptions{})
	if e == nil || got.From != "Example" || r.Results[0].Status != StatusUncertain {
		t.Fatal(r, e, got)
	}
}

// TestSMTPClassification verifies definitive SMTP responses and conservative defaults.
func TestSMTPClassification(t *testing.T) {
	for _, v := range []struct {
		err  error
		kind FailureKind
	}{{&textproto.Error{Code: 450, Msg: "secret"}, FailureTransient}, {&textproto.Error{Code: 550, Msg: "secret"}, FailurePermanent}, {errors.New("secret"), FailureUncertain}} {
		if got := classify(mailFailure(v.err)); got != v.kind {
			t.Fatal(got, v.kind)
		}
	}
}

// mailNotice prepares byte backed attachment data.
type mailNotice struct {
	// testNotification supplies the fixture routing.
	testNotification
	// message contains the mutable source mail fields.
	message mail.Message
}

// ToMail returns the independently serialized message fixture.
func (n mailNotice) ToMail(context.Context, Recipient) (MailMessage, error) {
	return MailMessage{Message: n.message}, nil
}

// TestMailSnapshot validates completed metadata and detached mutable data.
func TestMailSnapshot(t *testing.T) {
	c, e := NewMailChannel(MailChannelOptions{From: mail.Address{Address: "sender@example.com"}, Transport: mail.TransportFunc(func(context.Context, mail.Message) error { return nil })})
	if e != nil {
		t.Fatal(e)
	}
	n := mailNotice{message: mail.Message{To: []mail.Address{{Address: "to@example.com"}}, Text: "body", Attachments: []mail.Attachment{{Filename: "a", Data: []byte("original")}}}}
	d := Delivery{ID: "ef13a264-6e74-4833-bd8d-1f7164f2c930"}
	p, e := c.Prepare(t.Context(), n, Recipient{}, d)
	if e != nil {
		t.Fatal(e)
	}
	n.message.Attachments[0].Data[0] = 'X'
	var payload mailPayload
	if json.Unmarshal(p, &payload) != nil || string(payload.Message.Attachments[0].Data) != "original" || payload.Message.MessageID == "" {
		t.Fatal(string(p))
	}
}

// TestBuiltInQueuedReadiness requires usable default senders and transports without rendering.
func TestBuiltInQueuedReadiness(t *testing.T) {
	for _, channel := range []Channel{
		&mailChannel{options: MailChannelOptions{Transport: mail.TransportFunc(func(context.Context, mail.Message) error { t.Fatal("mail provider called"); return nil })}},
		&smsChannel{options: SMSChannelOptions{Transport: sms.TransportFunc(func(context.Context, sms.Message) error { t.Fatal("SMS provider called"); return nil })}},
		&mailChannel{options: MailChannelOptions{From: mail.Address{Address: "auth@example.com"}}},
		&smsChannel{options: SMSChannelOptions{From: "+14155550100"}},
	} {
		if err := channel.(QueueChannelValidator).ValidateQueuedDelivery(); err == nil {
			t.Fatal("accepted incomplete default channel")
		}
	}
}
