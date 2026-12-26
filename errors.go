package notification

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidOptions identifies the InvalidOptions category.
	ErrInvalidOptions = errors.New("notification: InvalidOptions")
	// ErrInvalidNotification identifies the InvalidNotification category.
	ErrInvalidNotification = errors.New("notification: InvalidNotification")
	// ErrInvalidRecipient identifies the InvalidRecipient category.
	ErrInvalidRecipient = errors.New("notification: InvalidRecipient")
	// ErrUnknownChannel identifies the UnknownChannel category.
	ErrUnknownChannel = errors.New("notification: UnknownChannel")
	// ErrUnsupportedNotification identifies the UnsupportedNotification category.
	ErrUnsupportedNotification = errors.New("notification: UnsupportedNotification")
	// ErrNoRoute identifies the NoRoute category.
	ErrNoRoute = errors.New("notification: NoRoute")
	// ErrSuppressed identifies the Suppressed category.
	ErrSuppressed = errors.New("notification: Suppressed")
	// ErrQueueUnavailable identifies the QueueUnavailable category.
	ErrQueueUnavailable = errors.New("notification: QueueUnavailable")
	// ErrInvalidSnapshot identifies the InvalidSnapshot category.
	ErrInvalidSnapshot = errors.New("notification: InvalidSnapshot")
	// ErrSnapshotTooLarge identifies the SnapshotTooLarge category.
	ErrSnapshotTooLarge = errors.New("notification: SnapshotTooLarge")
	// ErrDeliveryFailed identifies the DeliveryFailed category.
	ErrDeliveryFailed = errors.New("notification: DeliveryFailed")
	// ErrPartialFailure identifies the PartialFailure category.
	ErrPartialFailure = errors.New("notification: PartialFailure")
	// ErrRejected identifies the Rejected category.
	ErrRejected = errors.New("notification: Rejected")
	// ErrTransient identifies the Transient category.
	ErrTransient = errors.New("notification: Transient")
	// ErrSubmissionUncertain identifies the SubmissionUncertain category.
	ErrSubmissionUncertain = errors.New("notification: SubmissionUncertain")
	// ErrNotFound identifies the NotFound category.
	ErrNotFound = errors.New("notification: NotFound")
	// ErrInvalidCursor identifies the InvalidCursor category.
	ErrInvalidCursor = errors.New("notification: InvalidCursor")
	// ErrDeliveryConflict identifies the DeliveryConflict category.
	ErrDeliveryConflict = errors.New("notification: DeliveryConflict")
)

// DeliveryError retains diagnostic identity without printing provider content.
type DeliveryError struct {
	// DeliveryID is the generated correlation UUID.
	DeliveryID string
	// Channel selects the failed adapter.
	Channel ChannelID
	// Phase identifies the failed operation.
	Phase Phase
	// Kind controls retry eligibility.
	Kind FailureKind
	// cause retains the original error without printing it.
	cause error
}

// Error returns fixed categories and a validated generated UUID only.
func (e *DeliveryError) Error() string {
	return fmt.Sprintf("notification: delivery %s failed", safeID(e.DeliveryID))
}

// Unwrap preserves both classification and original diagnostic identity.
func (e *DeliveryError) Unwrap() []error {
	c := ErrRejected
	if e.Kind == FailureTransient {
		c = ErrTransient
	}
	if e.Kind == FailureUncertain {
		c = ErrSubmissionUncertain
	}
	out := []error{ErrDeliveryFailed, c}
	if e.cause != nil {
		out = append(out, e.cause)
	}
	return out
}

// SendError aggregates failed deliveries in input order.
type SendError struct {
	// Errors contains individual classified failures.
	Errors []*DeliveryError
	// Partial records whether another delivery succeeded or was enqueued.
	Partial bool
}

// Error returns a fixed category without provider or recipient data.
func (*SendError) Error() string { return "notification: delivery failed" }

// Unwrap exposes classifications and each diagnostic failure.
func (e *SendError) Unwrap() []error {
	r := []error{ErrDeliveryFailed}
	if e.Partial {
		r = append(r, ErrPartialFailure)
	}
	for _, v := range e.Errors {
		if v != nil {
			r = append(r, v)
		}
	}
	return r
}

// channelError preserves provider diagnostics while printing only a fixed category.
type channelError struct {
	// category is one trusted notification classification sentinel.
	category error
	// cause retains the original diagnostic identity without formatting it.
	cause error
}

// Error returns only the fixed classification category.
func (e *channelError) Error() string { return e.category.Error() }

// Unwrap exposes the original cause and its classification to errors.Is/As.
func (e *channelError) Unwrap() []error { return []error{e.category, e.cause} }

// channelFailure wraps a nonnil external failure without exposing its printable text.
func channelFailure(category, cause error) error {
	return &channelError{category: category, cause: cause}
}
