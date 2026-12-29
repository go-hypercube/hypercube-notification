# Notification

`github.com/go-hypercube/hypercube-notification`, package `notification`, prepares independently rendered snapshots for immediate delivery or encrypted core jobs. Applications implement `Notification.Type`, `Notification.Channels`, and the selected typed builders. Register replaceable adapters under unique channel IDs; workers need adapters, never application notification factories. See [compiling examples](examples/examples.go).

`SendNow` attempts selected pairs once in recipient/channel order. `Queue` renders synchronously, dispatches an encrypted job per pair and reports enqueue outcomes. `Send` chooses queueing only for a `Queueable` returning true. Missing destinations, suppression and expiry are intentional outcomes. Independent failures do not block siblings; inspect ordered `Report.Results` and `errors.Is(err, ErrPartialFailure)`. Reports are detached invocation results, not a persistent delivery ledger. `sent` records provider acknowledgment rather than end-recipient receipt.

Recipients adapt any application model. `Recipient.Data` is builder input only. Identity is the exact `(Kind, ID)` pair; include tenant distinctions in that identity. External delivery supports `OnDemand` recipients; database delivery skips them. Duplicate nonzero keys are rejected before effects. Locale preference is recipient, context, then translator default. Template locale must agree with the resolved locale.

Snapshots include final senders, destinations, rendered mail, headers, attachments and completed event metadata. Immediate execution consumes the serialized snapshot as well. The default cap is 32 MiB including JSON/base64 expansion; account separately for encryption/backend overhead. Services borrow dependencies, start no goroutines, and bound preparation, dispatch and delivery independently to ten seconds by default. Collaborators must honor cancellation and support concurrent use.

## Queue integration

Enable `QueueOptions.Enabled`, inject a framework dispatcher, and register every `service.Jobs()` in that dispatcher's namespace before dispatch. Registration requires configured existing `JOB_PAYLOAD_*` settings or a core payload protector. No keys are generated here. The plugin inherits its host's scoped dispatcher, translator and event client and binds `*Service` and `Sender`.

Start existing host workers for each configured queue, under application-owned cancellation and shutdown. Jobs use `ChannelQueues[channel]`, then `QueueName`, then `notifications`. Dispatch options support delay and visibility only. The registered visibility default is two minutes. Core's default policy allows five attempts with exponential backoff. Known transient failures and cancellation or deadline expiry detected before adapter invocation authorize automatic retry within the configured attempt budget. Retries retain the original encrypted snapshot, delivery ID, destinations and expiry; expired notifications acknowledge without provider submission. After adapter invocation, its outcome remains authoritative: uncertain submissions are terminal, and successful submissions acknowledge even when cancellation races with completion. Uncertain submissions, including combined SMS/broadcast uncertainty and retryable flags, immediately enter encrypted dead letters. Operators may explicitly redrive after reviewing duplicate risk. Enqueue errors without proven nonacceptance are `enqueue_uncertain`; never automatically resubmit them. No dynamic Retry-After scheduling is promised.

Expiry is checked at preparation and each worker attempt. It does not revoke accepted submissions. Database and broadcast are independent: `inbox_id` is correlation, not proof of insertion. Consumers must tolerate publication before insertion. Stable delivery IDs survive restarts/retries/redrive; a new public call creates new IDs. External effects are at least once under recovery, with no exactly-once or cross-channel transaction guarantee.

## Inbox

Use `Migrations(dialect)` through the existing migration runner and construct `NewSQLStore`. The plugin's `DatabaseInbox` option adds a database channel and binds `Store`; only its default SQL store contributes migrations. Inject a custom `Store` to replace persistence. Every operation requires an application-authorized complete recipient key. There is no auth dependency or authorization policy in this module.

Insertion verifies a fingerprint without overwriting immutable content or read state. Delete clears JSON and preserves a tombstone/fingerprint; redelivery cannot resurrect entries. No tombstone purge runs automatically. Listing uses descending `(created_at, id)` keyset cursors bound to recipient/filter; default 50, maximum 200. Pagination is not a historical snapshot. MarkRead preserves the first timestamp until MarkUnread. MarkAllRead affects visible unread rows covered by its statement.

Slack captures secret webhook URLs in encrypted snapshots and exposes only text, blocks and thread timestamp, following [Slack's incoming-webhook contract](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/). Its client disables redirects, permits Slack HTTPS hosts only, and bounds response inspection to 32 KiB. Production observations and printable aggregate errors exclude destinations, content and provider errors. Diagnostic causes remain available through `errors.Is`/`errors.As`; do not log unwrapped causes indiscriminately. `notificationtest.Recorder` intentionally retains independent prepared payload copies for tests and records failures too.

Start from `DefaultOptions()`. `Timeout` defaults to 10s, `MaxSnapshotBytes` to 32 MiB, and queue visibility to 2m with queue name `notifications`. Queues are disabled until `Queue.Enabled` is set. Supply channels, dispatchers, stores, queues, and retry policies explicitly; their owners control cleanup. Invalid durations, limits, names, and missing required dependencies fail construction.

## Auth seam

Auth injects `*notification.Service` through its `NotificationQueue` contract, or
resolves the notification plugin during registration. Auth owns content, catalogs,
codes, destinations, and flow decisions; notification owns prepared encrypted
snapshots, submission, delivery, retries, and delivery observations. Auth selects
one on-demand mail/SMS recipient and uses queued no-op snapshots for existing
registration and ineligible recovery branches. Notification has no auth dependency.

## Verification

Run `go mod tidy`, `make fmt`, `make test`, `go test -race ./...`, `make lint`, `go mod verify`, and `go list -mod=readonly -deps ./...`. Store conformance uses SQLite plus `POSTGRES_DSN` and `MYSQL_DSN`; `NOTIFICATION_REQUIRE_SQL=1` makes absent integration services fail. Use dedicated databases. The workspace integration runner includes this module and supplies its dedicated service settings.

## Queue readiness and no-op delivery

`Service.ValidateQueue(channels...)` performs no I/O. It requires enabled queueing,
a dispatcher implementing `job.DispatchValidator`, registered encrypted jobs, and
channels implementing `QueueChannelValidator`. Built-in mail/SMS adapters validate
their default sender and transport; `notificationtest.Recorder` forwards readiness.
This validates configuration, not provider connectivity or worker availability.

`Queue` accepts `SendOptions{Noop: true}`: routing, rendering, validation, encrypted
snapshot submission, queue choice, and enqueue classification stay the same.
Workers acknowledge no-op snapshots with `StatusSuppressed`/`ReasonSuppressed`
without calling the provider. `SendNow` rejects this option before effects.
Suppressor behavior is unchanged.

Snapshot schema 2 requires `disposition: "deliver"` or `"noop"`. Missing/unknown
dispositions and other versions are rejected before provider calls. Coordinate
producer/worker upgrades and recreate version-1 development jobs; no migration or
automatic replay is provided. Original expiry is checked on every worker attempt.

Shared application cache and queue are optional. Injected resources remain caller-owned. Synchronous delivery needs no shared cache or queue. Queued delivery declares `plugin.QueueRequirer` and preserves `queue.ErrQueueRequired` through readiness errors.

The core application and job testing helpers are demonstrated by
[`TestTestingHelpersNotificationIsolation`](testing_helpers_test.go). It starts
the real notification plugin through `apptest`, wraps the mail adapter with
`notificationtest.Recorder` for immediate delivery, and checks encrypted queued
submissions through `Harness.Jobs`. No worker starts and no production transport
runs. Parallel cases retain their own notification content and dispatch history.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.

## SQL row identities during development

Framework and bundled example tables use a database-generated signed 64-bit `id`
primary key. PostgreSQL uses `BIGINT GENERATED ALWAYS AS IDENTITY`, MySQL uses
`BIGINT AUTO_INCREMENT`, and SQLite uses `INTEGER PRIMARY KEY AUTOINCREMENT`.
Public UUIDs and opaque record identifiers remain unique secondary identifiers
(`public_id`); derived hashes use named lookup columns. Internal relationships
use numeric foreign keys. Standalone authorization subjects and notification
recipients remain external strings. Public Go fields, routes, and JSON IDs keep
their existing meaning. Notification pagination still orders by public delivery ID.

These initial schemas replace the development schemas; no backfill is provided.
Before using them with an existing development database, deliberately reset or
recreate that disposable database and reapply migrations and seeders. Back up any
needed data first. Startup does not automatically erase or convert existing data.
Generated IDs increase for successful sequential inserts, but need not be gapless
or reflect transaction commit order. Upserts retain the existing numeric identity.

## Developer workbench

Call `RegisterInspector(inspector)` before application setup to register this
module's typed event adapter. Construct the inspector before the app and call
`inspector.Attach(app)` before `Setup`. The workbench requires an application
redactor and explicit route authorization; see the core `inspect` package.

Preparation, enqueue and delivery share delivery identities; nested dispatch and
mail/SMS submissions inherit activity correlation. The adapter includes channel,
phase, suppression/expiry reason and safe failure classification, and excludes
recipient objects and queued snapshots. Follow a request's dispatch message link
to its job attempt, then the execution timeline to notification and mail activity.
