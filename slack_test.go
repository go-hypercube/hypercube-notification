package notification

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

// roundTripFunc injects local Slack responses without network traffic.
type roundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip invokes a scripted HTTP fixture.
func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestSlackResponseClassifications checks definitive, retryable and uncertain responses.
func TestSlackResponseClassifications(t *testing.T) {
	for _, v := range []struct {
		status   int
		body     string
		expected error
	}{{200, "ok", nil}, {200, "unexpected", ErrSubmissionUncertain}, {202, "accepted", ErrSubmissionUncertain}, {204, "", ErrSubmissionUncertain}, {429, "limited", ErrTransient}, {408, "timeout", ErrSubmissionUncertain}, {500, "secret-provider", ErrSubmissionUncertain}, {403, "secret-provider", ErrRejected}, {302, "redirect", ErrRejected}, {200, strings.Repeat("x", 33<<10), ErrSubmissionUncertain}} {
		t.Run(http.StatusText(v.status)+v.body[:min(len(v.body), 10)], func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Host != "hooks.slack.com" {
					t.Fatal(r.URL.Host)
				}
				return &http.Response{StatusCode: v.status, Body: io.NopCloser(strings.NewReader(v.body)), Header: http.Header{}}, nil
			})}
			c, _ := NewSlackChannel(SlackChannelOptions{Client: client})
			p, _ := json.Marshal(slackPayload{Version: 1, URL: "https://hooks.slack.com/services/secret", Text: "secret-body"})
			err := c.Deliver(context.Background(), Delivery{}, p)
			if v.expected == nil && err != nil || v.expected != nil && !errors.Is(err, v.expected) {
				t.Fatal(err)
			}
		})
	}
}

// TestSlackRouteValidation rejects non-Slack destinations and secret-bearing URL components.
func TestSlackRouteValidation(t *testing.T) {
	for _, s := range []string{"http://hooks.slack.com/services/x", "https://evil.example/services/x", "https://hooks.slack.com/services/x?secret=x", "https://user@hooks.slack.com/services/x", "https://hooks.slack.com/services/x#secret", "https://hooks.slack.com:443/services/x"} {
		if validWebhook(s) {
			t.Fatal(s)
		}
	}
}

// TestSlackLostResponseAndClientClone verifies cancellation classification and disabled redirects on a cloned client.
func TestSlackLostResponseAndClientClone(t *testing.T) {
	followed := false
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { followed = true; return nil }, Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"https://evil.example/secret"}}, Body: io.NopCloser(strings.NewReader("redirect"))}, nil
	})}
	c, _ := NewSlackChannel(SlackChannelOptions{Client: client})
	p, _ := json.Marshal(slackPayload{Version: 1, URL: "https://hooks.slack.com/services/secret", Text: "hello"})
	if err := c.Deliver(t.Context(), Delivery{}, p); !errors.Is(err, ErrRejected) || followed {
		t.Fatal(err, followed)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.Deliver(ctx, Delivery{}, p); !errors.Is(err, ErrSubmissionUncertain) {
		t.Fatal(err)
	}
	if client.CheckRedirect == nil {
		t.Fatal("mutated client")
	}
}

// TestSlackTransportDiagnosticsStayPrivate verifies direct adapter errors also redact secret URLs.
func TestSlackTransportDiagnosticsStayPrivate(t *testing.T) {
	cause := errors.New("SECRET_PROVIDER")
	c, _ := NewSlackChannel(SlackChannelOptions{Client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, cause })}})
	p, _ := json.Marshal(slackPayload{Version: 1, URL: "https://hooks.slack.com/services/SECRET_URL", Text: "fixture"})
	err := c.Deliver(t.Context(), Delivery{}, p)
	if err == nil || strings.Contains(err.Error(), "SECRET") || !errors.Is(err, cause) || !errors.Is(err, ErrSubmissionUncertain) {
		t.Fatal(err)
	}
}
