package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"
)

// SlackChannelOptions supplies a borrowed HTTP client transport.
type SlackChannelOptions struct {
	// Client is cloned with redirects disabled; its transport remains caller owned.
	Client *http.Client
}

// slackChannel executes captured incoming webhook requests.
type slackChannel struct {
	// client owns a shallow clone, borrowing the injected transport.
	client *http.Client
}

// slackPayload captures secret routing and the supported webhook body.
type slackPayload struct {
	// Version selects the payload schema.
	Version int `json:"version"`
	// URL is the captured secret destination.
	URL string `json:"url"`
	// Text contains fallback text.
	Text string `json:"text"`
	// Blocks optionally contains a JSON array of Slack blocks.
	Blocks json.RawMessage `json:"blocks,omitempty"`
	// ThreadTS optionally selects a thread.
	ThreadTS string `json:"thread_ts,omitempty"`
}

// NewSlackChannel clones the client and disables redirects without I/O.
func NewSlackChannel(o SlackChannelOptions) (Channel, error) {
	client := http.Client{}
	if o.Client != nil {
		client = *o.Client
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &slackChannel{client: &client}, nil
}

// ID identifies the replaceable Slack adapter.
func (*slackChannel) ID() ChannelID { return ChannelSlack }

// validWebhook constrains secrets to Slack's HTTPS incoming webhook hosts.
func validWebhook(raw string) bool {
	u, e := url.Parse(raw)
	return e == nil && u.Scheme == "https" && (u.Host == "hooks.slack.com" || u.Host == "hooks.slack-gov.com") && u.User == nil && u.RawQuery == "" && !u.ForceQuery && u.Fragment == "" && !strings.Contains(raw, "#")
}

// validateSlack rejects malformed supplied routes and body schemas.
func validateSlack(p slackPayload) bool {
	if !utf8.ValidString(p.Text) || !utf8.ValidString(p.ThreadTS) || !utf8.Valid(p.Blocks) || !validWebhook(p.URL) || p.Text == "" && len(p.Blocks) == 0 {
		return false
	}
	if len(p.Blocks) > 0 {
		var blocks []json.RawMessage
		if json.Unmarshal(p.Blocks, &blocks) != nil || blocks == nil {
			return false
		}
	}
	return true
}

// Prepare captures final webhook routing and content without channel overrides.
func (c *slackChannel) Prepare(ctx context.Context, n Notification, r Recipient, _ Delivery) (json.RawMessage, error) {
	b, ok := n.(SlackNotification)
	if !ok {
		return nil, ErrUnsupportedNotification
	}
	m, err := b.ToSlack(ctx, r)
	if err != nil {
		return nil, err
	}
	if m.WebhookURL == "" {
		m.WebhookURL = r.Routes.SlackWebhook
	}
	if m.WebhookURL == "" {
		return nil, ErrNoRoute
	}
	p := slackPayload{Version: 1, URL: m.WebhookURL, Text: m.Text, Blocks: m.Blocks, ThreadTS: m.ThreadTS}
	if !validateSlack(p) {
		return nil, ErrRejected
	}
	return json.Marshal(p)
}

// Deliver inspects at most 32 KiB and never includes URLs or response content in errors.
func (c *slackChannel) Deliver(ctx context.Context, _ Delivery, raw json.RawMessage) error {
	var p slackPayload
	if json.Unmarshal(raw, &p) != nil || p.Version != 1 || !validateSlack(p) {
		return ErrInvalidSnapshot
	}
	body, err := json.Marshal(struct {
		Text     string          `json:"text"`
		Blocks   json.RawMessage `json:"blocks,omitempty"`
		ThreadTS string          `json:"thread_ts,omitempty"`
	}{p.Text, p.Blocks, p.ThreadTS})
	if err != nil {
		return ErrInvalidSnapshot
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.URL, bytes.NewReader(body))
	if err != nil {
		return ErrRejected
	}
	req.Header.Set("Content-Type", "application/json")
	response, err := c.client.Do(req)
	if err != nil {
		return channelFailure(ErrSubmissionUncertain, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, readErr := io.ReadAll(io.LimitReader(response.Body, (32<<10)+1))
	if response.StatusCode == http.StatusTooManyRequests {
		return ErrTransient
	}
	if response.StatusCode == http.StatusRequestTimeout || response.StatusCode >= 500 && response.StatusCode < 600 {
		return ErrSubmissionUncertain
	}
	if response.StatusCode >= 200 && response.StatusCode < 300 && response.StatusCode != http.StatusOK {
		return ErrSubmissionUncertain
	}
	if response.StatusCode != http.StatusOK {
		return ErrRejected
	}
	if readErr != nil || len(data) > 32<<10 || string(data) != "ok" {
		return ErrSubmissionUncertain
	}
	return nil
}
