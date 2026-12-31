package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-hypercube/go-hypercube/database/sqltime"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/i18n"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/go-hypercube/go-hypercube/observe"
	"github.com/google/uuid"
)

// Service owns immutable configuration and borrows all collaborators; it starts no goroutines.
type Service struct {
	// options contains detached configuration.
	options Options
	// channels indexes immutable registry entries.
	channels map[ChannelID]Channel
	// order preserves registration order for jobs.
	order []ChannelID
}

// snapshot is the versioned, fully prepared execution envelope.
type snapshot struct {
	// Version selects the envelope schema.
	Version int `json:"version"`
	// Disposition selects delivery or provider-free acknowledgment.
	Disposition string `json:"disposition"`
	// Delivery contains stable correlation metadata.
	Delivery Delivery `json:"delivery"`
	// Payload contains channel-owned versioned JSON.
	Payload json.RawMessage `json:"payload"`
}

// NewService validates and detaches configuration without I/O.
func NewService(o Options) (*Service, error) {
	d := DefaultOptions()
	if o.Timeout < 0 || o.MaxSnapshotBytes < 0 || o.Queue.VisibilityTimeout < 0 {
		return nil, ErrInvalidOptions
	}
	if o.Timeout == 0 {
		o.Timeout = d.Timeout
	}
	if o.MaxSnapshotBytes == 0 {
		o.MaxSnapshotBytes = d.MaxSnapshotBytes
	}
	if o.Clock == nil {
		o.Clock = d.Clock
	}
	if o.Queue.QueueName == "" {
		o.Queue.QueueName = d.Queue.QueueName
	}
	if o.Queue.VisibilityTimeout == 0 {
		o.Queue.VisibilityTimeout = d.Queue.VisibilityTimeout
	}
	if nilValue(o.Queue.RetryPolicy) {
		o.Queue.RetryPolicy = d.Queue.RetryPolicy
	}
	if !validName(o.Queue.QueueName, 128) || o.Queue.RetryPolicy.MaxAttempts() < 1 {
		return nil, ErrInvalidOptions
	}
	s := &Service{options: o, channels: map[ChannelID]Channel{}}
	for _, c := range o.Channels {
		if nilValue(c) {
			return nil, ErrInvalidOptions
		}
		id := c.ID()
		if !channelPattern.MatchString(string(id)) || s.channels[id] != nil {
			return nil, ErrInvalidOptions
		}
		s.channels[id] = c
		s.order = append(s.order, id)
	}
	s.options.Channels = append([]Channel(nil), o.Channels...)
	s.options.Queue.ChannelQueues = map[ChannelID]string{}
	for id, q := range o.Queue.ChannelQueues {
		if s.channels[id] == nil || !validName(q, 128) {
			return nil, ErrInvalidOptions
		}
		s.options.Queue.ChannelQueues[id] = q
	}
	return s, nil
}

// validRecipientKey accepts either an entirely absent key or a complete exact identity.
func validRecipientKey(k RecipientKey) bool {
	if k == (RecipientKey{}) {
		return true
	}
	return validName(k.Kind, 64) && k.ID != "" && len(k.ID) <= 255 && utf8.ValidString(k.ID) && !strings.ContainsRune(k.ID, 0)
}

// Send chooses explicit queueing only when the notification requests it.
func (s *Service) Send(ctx context.Context, n Notification, r []Recipient, o SendOptions) (telemetryResult0 Report, telemetryResult1 error) {
	ctx, telemetryFinish := s.beginTelemetry(ctx, "Send")
	defer telemetryFinish(&telemetryResult1, nil)

	if !nilValue(n) {
		if q, ok := n.(Queueable); ok && q.ShouldQueue() {
			return s.Queue(ctx, n, r, o)
		}
	}
	return s.SendNow(ctx, n, r, o)
}

// SendNow prepares and synchronously attempts every selected pair once.
func (s *Service) SendNow(ctx context.Context, n Notification, r []Recipient, o SendOptions) (telemetryResult0 Report, telemetryResult1 error) {
	ctx, telemetryFinish := s.beginTelemetry(ctx, "SendNow")
	defer telemetryFinish(&telemetryResult1, nil)

	if o.Noop {
		return Report{}, ErrInvalidOptions
	}
	return s.send(ctx, n, r, o, false)
}

// Queue prepares synchronously and dispatches one encrypted job per eligible pair.
func (s *Service) Queue(ctx context.Context, n Notification, r []Recipient, o SendOptions) (telemetryResult0 Report, telemetryResult1 error) {
	ctx, telemetryFinish := s.beginTelemetry(ctx, "Queue")
	defer telemetryFinish(&telemetryResult1, nil)

	return s.send(ctx, n, r, o, true)
}

// send validates invocation inputs before any adapter or dispatcher call.
func (s *Service) send(ctx context.Context, n Notification, recipients []Recipient, o SendOptions, queued bool) (Report, error) {
	report := Report{NotificationID: uuid.NewString()}
	if nilValue(n) {
		return report, ErrInvalidNotification
	}
	typ := n.Type()
	if !validName(typ, 128) {
		return report, ErrInvalidNotification
	}
	if o.Dispatch.Delay < 0 || o.Dispatch.VisibilityTimeout < 0 || !queued && o.Dispatch != (job.DispatchConfig{}) {
		return report, ErrInvalidOptions
	}
	seen := map[RecipientKey]bool{}
	for _, r := range recipients {
		if !validRecipientKey(r.Key) || r.Key != (RecipientKey{}) && seen[r.Key] {
			return report, ErrInvalidRecipient
		}
		seen[r.Key] = true
	}
	if len(recipients) == 0 {
		return report, nil
	}
	if queued && (!s.options.Queue.Enabled || nilValue(s.options.Dispatcher)) {
		return report, ErrQueueUnavailable
	}
	tr := s.options.Translator
	if tr == nil {
		var err error
		tr, err = i18n.FromContext(ctx)
		if err != nil {
			return report, ErrInvalidOptions
		}
	}
	for index, r := range recipients {
		locale := tr.Match(r.Locale, i18n.Locale(ctx).String())
		r.Locale = locale.String()
		local := i18n.WithLocale(i18n.WithTranslator(ctx, tr), locale)
		base := Delivery{NotificationID: report.NotificationID, Type: typ, Recipient: r.Key, Locale: r.Locale, CreatedAt: sqltime.Normalize(s.options.Clock()), ExpiresAt: sqltime.Normalize(o.ExpiresAt)}
		if err := ctx.Err(); err != nil {
			report.Results = append(report.Results, s.failure(index, base, PhaseRouting, err, FailurePermanent))
			continue
		}
		routeCtx, cancel := context.WithTimeout(local, s.options.Timeout)
		ids, err := n.Channels(routeCtx, r)
		if err == nil {
			err = routeCtx.Err()
		}
		cancel()
		if err != nil {
			report.Results = append(report.Results, s.failure(index, base, PhaseRouting, err, FailurePermanent))
			continue
		}
		unique := map[ChannelID]bool{}
		var deliveries []Delivery
		for _, id := range ids {
			if unique[id] {
				continue
			}
			unique[id] = true
			d := base
			d.ID = uuid.NewString()
			d.Channel = id
			deliveries = append(deliveries, d)
			if id == ChannelDatabase {
				base.InboxID = d.ID
			}
		}
		if len(deliveries) == 0 {
			report.Results = append(report.Results, Result{RecipientIndex: index, Delivery: base, Phase: PhaseRouting, Status: StatusSkipped, Reason: ReasonNoChannels})
			continue
		}
		for _, d := range deliveries {
			d.InboxID = base.InboxID
			report.Results = append(report.Results, s.attempt(local, n, r, index, d, o, queued))
		}
	}
	var failures []*DeliveryError
	success := false
	for _, r := range report.Results {
		if r.Error != nil {
			failures = append(failures, r.Error)
		}
		success = success || r.Status == StatusSent || r.Status == StatusQueued
	}
	if len(failures) > 0 {
		return report, &SendError{Errors: failures, Partial: success}
	}
	return report, nil
}

// failure constructs a safe, classified invocation result.
func (s *Service) failure(index int, d Delivery, p Phase, err error, k FailureKind) Result {
	status := StatusFailed
	if k == FailureUncertain {
		status = StatusUncertain
		if p == PhaseEnqueue {
			status = StatusEnqueueUncertain
		}
	}
	return Result{RecipientIndex: index, Delivery: d, Phase: p, Status: status, Error: &DeliveryError{DeliveryID: d.ID, Channel: d.Channel, Phase: p, Kind: k, cause: err}}
}

// expired compares against the injected clock before every effect.
func (s *Service) expired(d Delivery) bool {
	return !d.ExpiresAt.IsZero() && !s.options.Clock().Before(d.ExpiresAt)
}

// attempt renders one independent snapshot before either execution path consumes it.
func (s *Service) attempt(ctx context.Context, n Notification, r Recipient, index int, d Delivery, o SendOptions, queued bool) (result Result) {
	ctx = deliveryContext(ctx, d.ID)
	ctx, phaseScope := observe.Start(ctx, s.options.Instrumentation, observe.Operation{Component: "notification", Name: "prepare", Kind: observe.KindInternal})
	defer func() { phaseScope.End(telemetryPhaseResult(result)) }()
	result = Result{RecipientIndex: index, Delivery: d, Phase: PhasePrepare}
	s.observe(ctx, result, event.Started)
	preparing := true
	defer func() {
		if recover() != nil {
			kind := FailurePermanent
			if result.Phase == PhaseEnqueue {
				kind = FailureUncertain
			}
			result = s.failure(index, d, result.Phase, ErrRejected, kind)
		}
		if preparing || queued {
			s.observe(ctx, result, event.Completed)
		}
	}()
	if err := ctx.Err(); err != nil {
		return s.failure(index, d, PhasePrepare, err, FailurePermanent)
	}
	if s.expired(d) {
		result.Status = StatusExpired
		result.Reason = ReasonExpired
		return result
	}
	c := s.channels[d.Channel]
	if c == nil {
		return s.failure(index, d, PhasePrepare, ErrUnknownChannel, FailurePermanent)
	}
	prep, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	if suppressor, ok := n.(Suppressor); ok {
		yes, err := suppressor.ShouldSend(prep, r, d.Channel)
		if err != nil {
			cancel()
			return s.failure(index, d, PhasePrepare, err, FailurePermanent)
		}
		if !yes {
			cancel()
			result.Status = StatusSuppressed
			result.Reason = ReasonSuppressed
			return result
		}
	}
	if err := prep.Err(); err != nil {
		cancel()
		return s.failure(index, d, PhasePrepare, err, FailurePermanent)
	}
	payload, err := c.Prepare(prep, n, r, d)
	if err == nil {
		err = prep.Err()
	}
	payload = bytes.Clone(payload)
	cancel()
	if errors.Is(err, ErrSuppressed) {
		result.Status = StatusSuppressed
		result.Reason = ReasonSuppressed
		return result
	}
	if errors.Is(err, ErrNoRoute) {
		result.Status = StatusSkipped
		result.Reason = ReasonNoRoute
		if d.Channel == ChannelDatabase && r.Key == (RecipientKey{}) {
			result.Reason = ReasonMissingRecipientKey
		}
		return result
	}
	if err != nil {
		return s.failure(index, d, PhasePrepare, err, FailurePermanent)
	}
	disposition := "deliver"
	if o.Noop {
		disposition = "noop"
	}
	encoded, err := json.Marshal(snapshot{Version: 2, Disposition: disposition, Delivery: d, Payload: payload})
	if err != nil || !utf8.Valid(payload) || !json.Valid(payload) {
		return s.failure(index, d, PhasePrepare, ErrInvalidSnapshot, FailurePermanent)
	}
	if len(encoded) > s.options.MaxSnapshotBytes {
		return s.failure(index, d, PhasePrepare, ErrSnapshotTooLarge, FailurePermanent)
	}
	s.observe(ctx, result, event.Completed)
	phaseScope.End(observe.Result{Outcome: observe.OutcomeSuccess})
	preparing = false
	if queued {
		result.Phase = PhaseEnqueue
		ctx, phaseScope = observe.Start(ctx, s.options.Instrumentation, observe.Operation{Component: "notification", Name: "enqueue", Kind: observe.KindProducer, Queue: s.options.Queue.QueueName})
		s.observe(ctx, result, event.Started)
		call, stop := context.WithTimeout(ctx, s.options.Timeout)
		defer stop()
		if err := call.Err(); err != nil {
			return s.failure(index, d, PhaseEnqueue, err, FailurePermanent)
		}
		if s.expired(d) {
			result.Status = StatusExpired
			result.Reason = ReasonExpired
			return result
		}
		if err := s.options.Dispatcher.Dispatch(call, "deliver."+string(d.Channel), encoded, o.Dispatch); err != nil {
			if errors.Is(err, job.ErrDispatchUnavailable) && !errors.Is(err, ErrSubmissionUncertain) && !errors.Is(err, job.ErrDispatchUncertain) {
				return s.failure(index, d, PhaseEnqueue, errors.Join(ErrQueueUnavailable, err), FailurePermanent)
			}
			return s.failure(index, d, PhaseEnqueue, err, FailureUncertain)
		}
		result.Status = StatusQueued
		return result
	}
	return s.execute(ctx, index, d.Channel, encoded)
}

// execute validates serialized envelopes identically for immediate calls and workers.
func (s *Service) execute(ctx context.Context, index int, id ChannelID, encoded []byte) (result Result) {
	ctx, scope := observe.Start(ctx, s.options.Instrumentation, observe.Operation{Component: "notification", Name: "deliver", Kind: observe.KindInternal})
	defer func() { scope.End(telemetryPhaseResult(result)) }()
	var snap snapshot
	if len(encoded) > s.options.MaxSnapshotBytes || !utf8.Valid(encoded) || json.Unmarshal(encoded, &snap) != nil || snap.Version != 2 || (snap.Disposition != "deliver" && snap.Disposition != "noop") || snap.Delivery.Channel != id || safeID(snap.Delivery.ID) == "invalid" || safeID(snap.Delivery.NotificationID) == "invalid" || !validName(snap.Delivery.Type, 128) || !validRecipientKey(snap.Delivery.Recipient) || snap.Delivery.CreatedAt.IsZero() || !json.Valid(snap.Payload) {
		return s.failure(index, Delivery{}, PhaseDeliver, ErrInvalidSnapshot, FailurePermanent)
	}
	d := snap.Delivery
	ctx = deliveryContext(ctx, d.ID)
	result = Result{RecipientIndex: index, Delivery: d, Phase: PhaseDeliver}
	s.observe(ctx, result, event.Started)
	defer func() { s.observe(ctx, result, event.Completed) }()
	defer func() {
		if recover() != nil {
			result = s.failure(index, d, PhaseDeliver, ErrSubmissionUncertain, FailureUncertain)
		}
	}()
	if s.expired(d) {
		result.Status = StatusExpired
		result.Reason = ReasonExpired
		return result
	}
	call, cancel := context.WithTimeout(ctx, s.options.Timeout)
	defer cancel()
	if err := call.Err(); err != nil {
		// No adapter was invoked, so retrying cannot duplicate a submission.
		return s.failure(index, d, PhaseDeliver, err, FailureTransient)
	}
	c := s.channels[id]
	if c == nil {
		return s.failure(index, d, PhaseDeliver, ErrUnknownChannel, FailurePermanent)
	}
	if snap.Disposition == "noop" {
		result.Status = StatusSuppressed
		result.Reason = ReasonSuppressed
		return result
	}
	err := c.Deliver(call, d, snap.Payload)
	switch {
	case err == nil:
		result.Status = StatusSent
	case errors.Is(err, ErrSuppressed):
		result.Status = StatusSuppressed
		result.Reason = ReasonSuppressed
	case errors.Is(err, ErrNoRoute):
		result.Status = StatusSkipped
		result.Reason = ReasonNoRoute
	default:
		return s.failure(index, d, PhaseDeliver, err, classify(err))
	}
	return result
}

// observe emits only approved scalar metadata; raw causes are never formatted.
func (s *Service) observe(ctx context.Context, r Result, status event.Status) {
	if s.options.Events == nil {
		return
	}
	if r.Error != nil {
		status = event.Failed
	}
	e := LifecycleEvent{Operation: event.Operation{ID: r.Delivery.ID, Action: "notification", Status: status}, NotificationID: r.Delivery.NotificationID, DeliveryID: r.Delivery.ID, Type: r.Delivery.Type, Channel: r.Delivery.Channel, Phase: r.Phase, DeliveryStatus: r.Status, Reason: r.Reason}
	if at, ok := ctx.Value(deliveryStartedKey{}).(time.Time); ok && status != event.Started {
		e.Operation.Duration = time.Since(at)
	}
	if r.Error != nil {
		e.Failure = r.Error.Kind
	}
	_ = s.options.Events.Publish(ctx, e)
}

// classify grants retry permission only to explicitly known transient failures.
func classify(err error) FailureKind {
	if errors.Is(err, ErrSubmissionUncertain) {
		return FailureUncertain
	}
	if errors.Is(err, ErrRejected) || errors.Is(err, ErrInvalidSnapshot) {
		return FailurePermanent
	}
	if errors.Is(err, ErrTransient) {
		return FailureTransient
	}
	return FailureUncertain
}

// ValidateQueue checks required channel and encrypted scoped dispatch readiness without I/O.
func (s *Service) ValidateQueue(channels ...ChannelID) error {
	if !s.options.Queue.Enabled || nilValue(s.options.Dispatcher) {
		return ErrQueueUnavailable
	}
	validator, ok := s.options.Dispatcher.(job.DispatchValidator)
	if !ok || nilValue(validator) {
		return ErrQueueUnavailable
	}
	for _, id := range channels {
		c := s.channels[id]
		if nilValue(c) {
			return errors.Join(ErrQueueUnavailable, ErrUnknownChannel)
		}
		readiness, ok := c.(QueueChannelValidator)
		if !ok {
			return errors.Join(ErrQueueUnavailable, ErrInvalidOptions)
		}
		if err := readiness.ValidateQueuedDelivery(); err != nil {
			return channelFailure(ErrQueueUnavailable, err)
		}
		if err := validator.ValidateDispatch("deliver."+string(id), job.DispatchRequirements{PayloadEncryption: true}); err != nil {
			return channelFailure(ErrQueueUnavailable, err)
		}
	}
	return nil
}
