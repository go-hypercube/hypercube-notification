package notification

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/job/payload"
	"github.com/go-hypercube/go-hypercube/queue"
	sqlqueue "github.com/go-hypercube/hypercube-queue-sql"
)

// unusedCache satisfies unrelated host dependencies without allocating cache resources.
type (
	unusedCache struct {
		// Cache supplies the unrelated host interface and must never be used here.
		cache.Cache
	}
	// recoveryChannel counts calls and returns a deterministic submission outcome.
	recoveryChannel struct {
		// calls counts provider attempts across core retries.
		calls atomic.Int64
		// fail scripts submission classification.
		fail error
	}
)

// ID selects one fixed encrypted worker job.
func (*recoveryChannel) ID() ChannelID { return "recovery" }

// Prepare captures secret fixture JSON only in encrypted payloads.
func (*recoveryChannel) Prepare(context.Context, Notification, Recipient, Delivery) (json.RawMessage, error) {
	return json.RawMessage(`{"version":1,"secret":"SECRET_QUEUE_FIXTURE"}`), nil
}

// Deliver returns a scripted failure on the first attempt, then acknowledges.
func (c *recoveryChannel) Deliver(_ context.Context, _ Delivery, p json.RawMessage) error {
	if !bytes.Contains(p, []byte("SECRET_QUEUE_FIXTURE")) {
		return ErrRejected
	}
	if c.calls.Add(1) == 1 {
		return c.fail
	}
	return nil
}

// fastRetry retains finite attempts while removing wall-clock backoff from worker tests.
type fastRetry struct{}

// MaxAttempts permits one retry for explicitly transient outcomes.
func (fastRetry) MaxAttempts() int { return 2 }

// Backoff makes known transient jobs immediately eligible.
func (fastRetry) Backoff(int) time.Duration { return 0 }

// TestEncryptedPersistentQueueRecovery proves restart, key rotation, classification and core settlement.
func TestEncryptedPersistentQueueRecovery(t *testing.T) {
	for _, v := range []struct {
		name    string
		failure error
		calls   int
		dead    bool
		noop    bool
	}{{"success", nil, 1, false, false}, {"transient", ErrTransient, 2, false, false}, {"permanent", ErrRejected, 1, true, false}, {"uncertain", errors.Join(ErrTransient, ErrSubmissionUncertain), 1, true, false}, {"noop", nil, 0, false, true}} {
		t.Run(v.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "queue.sqlite")
			oldKey := bytes.Repeat([]byte{7}, 32)
			newKey := bytes.Repeat([]byte{8}, 32)
			construct := func(rotated bool) (*app.App, *sql.DB) {
				db, err := sql.Open("sqlite3", path)
				if err != nil {
					t.Fatal(err)
				}
				q, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.WithPollingTimeout(0))
				if err != nil {
					t.Fatal(err)
				}
				if err := q.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				keys := map[string][]byte{"old": oldKey}
				active := "old"
				if rotated {
					keys["new"] = newKey
					active = "new"
				}
				protector, err := payload.New(payload.Options{ActiveKeyID: active, Keys: keys})
				if err != nil {
					t.Fatal(err)
				}
				cfg, _ := config.NewEnvConfigFromString("")
				a, err := app.New(&app.Options{Config: cfg, Database: db, DatabaseDialect: database.SQLite, Queue: q, Cache: unusedCache{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), JobPayloadEncryption: protector})
				if err != nil {
					t.Fatal(err)
				}
				return a, db
			}
			producer, db := construct(false)
			c := &recoveryChannel{}
			s, _ := NewService(Options{Channels: []Channel{c}, Dispatcher: producer, Queue: QueueOptions{Enabled: true, RetryPolicy: fastRetry{}}})
			for _, j := range s.Jobs() {
				if err := producer.RegisterJob(j); err != nil {
					t.Fatal(err)
				}
			}
			report, err := s.Queue(t.Context(), testNotification{[]ChannelID{"recovery"}}, []Recipient{{}}, SendOptions{Noop: v.noop})
			if err != nil {
				t.Fatal(err)
			}
			var stored []byte
			var encoding int
			if err := db.QueryRow("SELECT payload,payload_encoding FROM hypercube_queue_messages").Scan(&stored, &encoding); err != nil {
				t.Fatal(err)
			}
			if encoding != 1 || bytes.Contains(stored, []byte("SECRET_QUEUE_FIXTURE")) {
				t.Fatal("unencrypted snapshot")
			}
			if err := producer.Shutdown(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			worker, db := construct(true)
			defer func() { _ = worker.Shutdown(context.Background()); _ = db.Close() }()
			c = &recoveryChannel{fail: v.failure}
			s, _ = NewService(Options{Channels: []Channel{c}, Queue: QueueOptions{Enabled: true, RetryPolicy: fastRetry{}}})
			for _, j := range s.Jobs() {
				if err := worker.RegisterJob(j); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			settled := make(chan app.JobEvent, 1)
			_, err = event.Subscribe[app.JobEvent](worker.Events(), event.ListenerOptions{Name: "settlement"}, func(_ context.Context, e app.JobEvent) error {
				if e.Kind == app.JobEventAcked || e.Kind == app.JobEventDeadLettered {
					settled <- e
					cancel()
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := worker.Worker(ctx, app.WorkerOptions{QueueName: "notifications", Concurrency: 1}); err != nil {
				t.Fatal(err)
			}
			select {
			case e := <-settled:
				if v.dead != (e.Kind == app.JobEventDeadLettered) {
					t.Fatal(e)
				}
			case <-ctx.Done():
				select {
				case <-settled:
				default:
					t.Fatal("no settlement")
				}
			}
			if c.calls.Load() != int64(v.calls) {
				t.Fatal(c.calls.Load())
			}
			if report.Results[0].Status != StatusQueued {
				t.Fatal("report mutated")
			}
			if v.dead {
				if err := db.QueryRow("SELECT payload FROM hypercube_queue_messages").Scan(&stored); err != nil {
					t.Fatal(err)
				}
				if bytes.Contains(stored, []byte("SECRET_QUEUE_FIXTURE")) {
					t.Fatal("plaintext dead letter")
				}
			}
		})
	}
}

// failingAckQueue scripts loss of the first successful provider settlement.
type failingAckQueue struct {
	// Queue delegates all operations except the first acknowledgment.
	queue.Queue
	// failed guards the one-shot settlement fault.
	failed atomic.Bool
}

// Ack fails before settling once, leaving the lease available for recovery.
func (q *failingAckQueue) Ack(ctx context.Context, messages ...*queue.Message) error {
	if q.failed.CompareAndSwap(false, true) {
		return errors.New("fixture settlement failure")
	}
	return q.Queue.Ack(ctx, messages...)
}

// identityChannel records stable IDs across visibility recovery.
type identityChannel struct {
	// recoveryChannel supplies versioned content and counting.
	recoveryChannel
	// ids is owned by the single worker and read after it joins.
	ids []string
}

// Deliver records IDs for every actual submission, including recovery duplicates.
func (c *identityChannel) Deliver(ctx context.Context, d Delivery, p json.RawMessage) error {
	c.ids = append(c.ids, d.ID)
	return c.recoveryChannel.Deliver(ctx, d, p)
}

// recoveryHost constructs a protected SQL worker host for fault injection tests.
func recoveryHost(t *testing.T, wrap func(queue.Queue) queue.Queue) (*app.App, *sql.DB, *sqlqueue.Queue) {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "recovery.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	q, err := sqlqueue.New(db, sqlqueue.SQLite, sqlqueue.WithPollingTimeout(0))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	var transport queue.Queue = q
	if wrap != nil {
		transport = wrap(transport)
	}
	protector, err := payload.New(payload.Options{ActiveKeyID: "fixture", Keys: map[string][]byte{"fixture": bytes.Repeat([]byte{7}, 32)}})
	if err != nil {
		t.Fatal(err)
	}
	cfg, _ := config.NewEnvConfigFromString("")
	a, err := app.New(&app.Options{Config: cfg, Database: db, DatabaseDialect: database.SQLite, Queue: transport, Cache: unusedCache{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), JobPayloadEncryption: protector})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()); _ = db.Close() })
	return a, db, q
}

// TestSettlementVisibilityRedelivery proves duplicate external effects retain their delivery identity.
func TestSettlementVisibilityRedelivery(t *testing.T) {
	a, db, _ := recoveryHost(t, func(q queue.Queue) queue.Queue { return &failingAckQueue{Queue: q} })
	c := &identityChannel{}
	s, _ := NewService(Options{Channels: []Channel{c}, Dispatcher: a, Queue: QueueOptions{Enabled: true}})
	if err := a.RegisterJob(s.Jobs()[0]); err != nil {
		t.Fatal(err)
	}
	r, err := s.Queue(t.Context(), testNotification{[]ChannelID{"recovery"}}, []Recipient{{}}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	settled := make(chan error, 1)
	_, err = event.Subscribe[app.JobEvent](a.Events(), event.ListenerOptions{Name: "recovery"}, func(_ context.Context, e app.JobEvent) error {
		if e.Kind == app.JobEventSettlementFailed {
			_, err := db.ExecContext(ctx, "UPDATE hypercube_queue_messages SET visibility_deadline_us=0")
			if err != nil {
				settled <- err
				cancel()
			}
		}
		if e.Kind == app.JobEventAcked {
			settled <- nil
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Worker(ctx, app.WorkerOptions{QueueName: "notifications", Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-settled:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("missing acknowledgment")
	}
	if len(c.ids) != 2 || c.ids[0] != r.Results[0].Delivery.ID || c.ids[1] != c.ids[0] {
		t.Fatal(c.ids)
	}
}

// TestPlaintextProtectedJobRejected proves actual workers reject plaintext before invoking adapters.
func TestPlaintextProtectedJobRejected(t *testing.T) {
	a, _, q := recoveryHost(t, nil)
	c := &recoveryChannel{}
	s, _ := NewService(Options{Channels: []Channel{c}, Queue: QueueOptions{Enabled: true}})
	if err := a.RegisterJob(s.Jobs()[0]); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(t.Context(), &queue.Message{Namespace: "owner", JobName: "deliver.recovery", QueueName: "notifications", VisibilityTimeout: time.Minute, Payload: []byte(`{"secret":"PLAINTEXT_FIXTURE"}`)}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dead := make(chan struct{}, 1)
	_, err := event.Subscribe[app.JobEvent](a.Events(), event.ListenerOptions{Name: "plaintext"}, func(_ context.Context, e app.JobEvent) error {
		if e.Kind == app.JobEventDeadLettered {
			dead <- struct{}{}
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Worker(ctx, app.WorkerOptions{QueueName: "notifications", Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-dead:
	default:
		t.Fatal("plaintext was not rejected")
	}
	if c.calls.Load() != 0 {
		t.Fatal("plaintext reached provider")
	}
}

// expiringChannel advances the injected clock after a known transient submission failure.
type expiringChannel struct {
	// recoveryChannel supplies versioned preparation and provider counting.
	recoveryChannel
	// expire moves the deterministic service clock past expiry.
	expire func()
}

// Deliver simulates a retryable provider failure that consumes the remaining lifetime.
func (c *expiringChannel) Deliver(context.Context, Delivery, json.RawMessage) error {
	c.calls.Add(1)
	c.expire()
	return ErrTransient
}

// TestExpiryBetweenWorkerAttempts proves expired retries acknowledge without calling the provider again.
func TestExpiryBetweenWorkerAttempts(t *testing.T) {
	a, _, _ := recoveryHost(t, nil)
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	c := &expiringChannel{expire: func() { now = now.Add(time.Hour) }}
	s, _ := NewService(Options{Channels: []Channel{c}, Clock: func() time.Time { return now }, Dispatcher: a, Queue: QueueOptions{Enabled: true, RetryPolicy: fastRetry{}}})
	if err := a.RegisterJob(s.Jobs()[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Queue(t.Context(), testNotification{[]ChannelID{"recovery"}}, []Recipient{{}}, SendOptions{ExpiresAt: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{}, 1)
	_, err := event.Subscribe[app.JobEvent](a.Events(), event.ListenerOptions{Name: "expiry"}, func(_ context.Context, e app.JobEvent) error {
		if e.Kind == app.JobEventAcked {
			done <- struct{}{}
			cancel()
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Worker(ctx, app.WorkerOptions{QueueName: "notifications", Concurrency: 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Fatal("expired retry not acknowledged")
	}
	if c.calls.Load() != 1 {
		t.Fatal("expired provider invoked", c.calls.Load())
	}
}
