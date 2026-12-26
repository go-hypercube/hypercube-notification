package notification

import (
	"reflect"
	"regexp"
	"strconv"
	"time"

	"github.com/go-hypercube/go-hypercube/config"
	"github.com/go-hypercube/go-hypercube/job"
	"github.com/google/uuid"
)

// namePattern implements the foundation's ASCII name grammar.
var (
	namePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]*$`)
	// channelPattern bounds registry identifiers independently of application names.
	channelPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
)

// nilValue recognizes typed nil collaborators.
func nilValue(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Map, reflect.Slice, reflect.Chan:
		return r.IsNil()
	}
	return false
}

// validName checks the shared ASCII grammar and byte bound.
func validName(s string, max int) bool { return len(s) <= max && namePattern.MatchString(s) }

// safeID prevents caller-created errors from printing arbitrary metadata.
func safeID(s string) string {
	if _, err := uuid.Parse(s); err != nil || len(s) != 36 {
		return "invalid"
	}
	return s
}

// DefaultOptions supplies finite operation bounds without enabling queues.
func DefaultOptions() Options {
	return Options{Timeout: 10 * time.Second, MaxSnapshotBytes: 32 << 20, Clock: time.Now, Queue: QueueOptions{QueueName: "notifications", VisibilityTimeout: 2 * time.Minute, RetryPolicy: job.DefaultRetryPolicy{}}}
}

// OptionsFromConfig reads explicit NOTIFICATION_* values and preserves the supplied base.
func OptionsFromConfig(c config.Config, o Options) (Options, error) {
	if nilValue(c) {
		return o, ErrInvalidOptions
	}
	for _, v := range []struct {
		key string
		dst *time.Duration
	}{{"NOTIFICATION_TIMEOUT", &o.Timeout}, {"NOTIFICATION_VISIBILITY_TIMEOUT", &o.Queue.VisibilityTimeout}} {
		if raw, ok := c.Lookup(v.key); ok {
			d, e := time.ParseDuration(raw)
			if e != nil || d <= 0 {
				return o, ErrInvalidOptions
			}
			*v.dst = d
		}
	}
	if raw, ok := c.Lookup("NOTIFICATION_MAX_SNAPSHOT_BYTES"); ok {
		v, e := strconv.Atoi(raw)
		if e != nil || v <= 0 {
			return o, ErrInvalidOptions
		}
		o.MaxSnapshotBytes = v
	}
	if raw, ok := c.Lookup("NOTIFICATION_QUEUE_ENABLED"); ok {
		v, e := strconv.ParseBool(raw)
		if e != nil {
			return o, ErrInvalidOptions
		}
		o.Queue.Enabled = v
	}
	if raw, ok := c.Lookup("NOTIFICATION_QUEUE_NAME"); ok {
		if !validName(raw, 128) {
			return o, ErrInvalidOptions
		}
		o.Queue.QueueName = raw
	}
	s, err := NewService(o)
	if err != nil {
		return o, err
	}
	return s.options, nil
}
