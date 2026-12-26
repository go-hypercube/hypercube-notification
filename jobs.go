package notification

import (
	"context"
	"time"

	"github.com/go-hypercube/go-hypercube/job"
)

// deliveryJob binds an immutable channel registry entry to an encrypted worker contract.
type deliveryJob struct {
	// service owns the adapter registry.
	service *Service
	// id selects the only accepted snapshot channel.
	id ChannelID
}

// Jobs returns fresh job adapters in registration order when explicitly enabled.
func (s *Service) Jobs() []job.Job {
	if !s.options.Queue.Enabled {
		return nil
	}
	out := make([]job.Job, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, &deliveryJob{service: s, id: id})
	}
	return out
}

// Name selects the channel's delivery handler.
func (j *deliveryJob) Name() string { return "deliver." + string(j.id) }

// RequiresPayloadEncryption forbids plaintext registration and payloads.
func (*deliveryJob) RequiresPayloadEncryption() bool { return true }

// QueueName resolves the channel override before the service default.
func (j *deliveryJob) QueueName() string {
	if q := j.service.options.Queue.ChannelQueues[j.id]; q != "" {
		return q
	}
	return j.service.options.Queue.QueueName
}

// VisibilityTimeout returns the registered lease budget.
func (j *deliveryJob) VisibilityTimeout() time.Duration {
	return j.service.options.Queue.VisibilityTimeout
}

// MaxAttempts allows only the configured number of known transient attempts.
func (j *deliveryJob) MaxAttempts() int { return j.service.options.Queue.RetryPolicy.MaxAttempts() }

// Backoff delegates to the existing core retry policy.
func (j *deliveryJob) Backoff(attempt int) time.Duration {
	return j.service.options.Queue.RetryPolicy.Backoff(attempt)
}

// Handle executes only the prepared snapshot, without a notification factory.
func (j *deliveryJob) Handle(ctx context.Context, _ *job.App, payload []byte) error {
	r := j.service.execute(ctx, 0, j.id, payload)
	if r.Error == nil {
		return nil
	}
	if r.Error.Kind == FailureTransient {
		return r.Error
	}
	return job.Permanent(r.Error)
}
