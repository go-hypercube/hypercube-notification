package notification

import (
	"reflect"
	"regexp"
	"time"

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
