package notification

import (
	"context"
	"time"

	"github.com/go-hypercube/go-hypercube/event"
	"github.com/go-hypercube/go-hypercube/inspect"
)

// RegisterInspector installs the typed notification adapter before application Setup.
// It captures safe lifecycle metadata only; recipient objects and snapshots are omitted.
func RegisterInspector(i *inspect.Inspector) error {
	return inspect.Register(i, func(_ context.Context, e LifecycleEvent) inspect.Observation {
		o := inspect.Observation{ID: e.Operation.ID, Category: "notifications", Title: e.Type, Status: string(e.Operation.Status), Phase: string(e.Phase), Duration: e.Operation.Duration, Data: map[string]string{"notification": e.NotificationID, "delivery": e.DeliveryID, "channel": string(e.Channel), "phase": string(e.Phase), "outcome": string(e.DeliveryStatus), "reason": string(e.Reason), "failure": string(e.Failure)}}
		if e.Failure != "" {
			o.Error = string(e.Failure)
		}
		return o
	})
}

// deliveryStartedKey retains the monotonic start of one delivery invocation.
type deliveryStartedKey struct{}

// deliveryContext links preparation, dispatch and channel sends to a delivery identity.
func deliveryContext(ctx context.Context, id string) context.Context {
	parent := event.ActivityFrom(ctx)
	if parent.ID == id {
		return ctx
	}
	root := parent.RootID
	if root == "" {
		root = id
	}
	return context.WithValue(event.WithActivity(ctx, event.Activity{ID: id, ParentID: parent.ID, RootID: root}), deliveryStartedKey{}, time.Now())
}
