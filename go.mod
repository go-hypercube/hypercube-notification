module github.com/go-hypercube/hypercube-notification

go 1.27.3

require (
	filippo.io/edwards25519 v1.1.0 // indirect
	github.com/go-co-op/gocron/v2 v2.22.0 // indirect
	github.com/go-hypercube/hypercube-cache-memory v0.1.1-0.20261228102121-4894a570f2d4 // indirect
	github.com/go-jose/go-jose/v4 v4.1.4 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/jonboulle/clockwork v0.5.0 // indirect
	github.com/nicksnyder/go-i18n/v2 v2.7.0 // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/yuin/goldmark v1.8.7 // indirect
	golang.org/x/mod v0.41.0 // indirect
	golang.org/x/sync v0.24.0 // indirect
)

replace github.com/go-hypercube/go-hypercube => ../go-hypercube

replace github.com/go-hypercube/hypercube-mail => ../hypercube-mail

replace github.com/go-hypercube/hypercube-sms => ../hypercube-sms

replace github.com/go-hypercube/hypercube-broadcast => ../hypercube-broadcast

replace github.com/go-hypercube/hypercube-queue-memory => ../hypercube-queue-memory

replace github.com/go-hypercube/hypercube-cache-memory => ../hypercube-cache-memory

replace github.com/go-hypercube/hypercube-queue-sql => ../hypercube-queue-sql

replace github.com/go-hypercube/hypercube-broadcast-memory => ../hypercube-broadcast-memory

require (
	github.com/go-hypercube/go-hypercube v0.0.0
	github.com/go-hypercube/hypercube-broadcast v0.0.0
	github.com/go-hypercube/hypercube-broadcast-memory v0.0.0
	github.com/go-hypercube/hypercube-mail v0.0.0
	github.com/go-hypercube/hypercube-queue-memory v0.0.0-20261003003617-851cf943d034
	github.com/go-hypercube/hypercube-queue-sql v0.0.0
	github.com/go-hypercube/hypercube-sms v0.0.0
	github.com/go-sql-driver/mysql v1.9.3
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/mattn/go-sqlite3 v1.14.52
	golang.org/x/text v0.43.0
)
