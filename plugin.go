package notification

import (
	"context"

	"github.com/go-hypercube/go-hypercube/migration"
	"github.com/go-hypercube/go-hypercube/plugin"
)

// PluginOptions configures optional host integration without auth dependencies.
type PluginOptions struct {
	// Service supplies typed service configuration.
	Service Options
	// DatabaseInbox adds one database adapter and binds Store.
	DatabaseInbox bool
	// Store overrides the default SQL inbox when enabled.
	Store Store
}

// Plugin binds notification delivery to one host lifecycle without owning workers.
type Plugin struct {
	// options contains detached constructor configuration.
	options PluginOptions
	// service is assigned by successful registration.
	service *Service
}

// New validates plugin configuration without I/O.
func New(o PluginOptions) (*Plugin, error) {
	s, err := NewService(o.Service)
	if err != nil {
		return nil, err
	}
	if o.DatabaseInbox && s.channels[ChannelDatabase] != nil {
		return nil, ErrInvalidOptions
	}
	o.Service = s.options
	return &Plugin{options: o}, nil
}

// Name returns the framework namespace.
func (*Plugin) Name() string { return "notification" }

// Version returns the module API version.
func (*Plugin) Version() string { return "v0.1.0" }

// Dependencies is empty because collaborators are injected.
func (*Plugin) Dependencies() []plugin.DependencyDesc { return nil }

// Register inherits host localization, observations and scoped dispatch and binds services.
func (p *Plugin) Register(ctx context.Context, a *plugin.App) (*plugin.Registration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a == nil {
		return nil, ErrInvalidOptions
	}
	o := p.options.Service
	if o.Instrumentation == nil {
		o.Instrumentation = a.Instrumentation()
	}
	if o.Translator == nil {
		o.Translator = a.Translator()
	}
	if o.Events == nil {
		o.Events = a.Events
	}
	o.Dispatcher = a
	var migrations []*migration.Migration
	if p.options.DatabaseInbox {
		store := p.options.Store
		if nilValue(store) {
			var err error
			store, err = NewSQLStore(a.DB, a.Dialect, SQLStoreOptions{})
			if err != nil {
				return nil, err
			}
			migrations, err = Migrations(a.Dialect)
			if err != nil {
				return nil, err
			}
		}
		c, err := NewDatabaseChannel(store)
		if err != nil {
			return nil, err
		}
		o.Channels = append(append([]Channel(nil), o.Channels...), c)
		plugin.Bind[Store](*a, store)
	}
	s, err := NewService(o)
	if err != nil {
		return nil, err
	}
	p.service = s
	plugin.Bind[*Service](*a, s)
	plugin.Bind[Sender](*a, s)
	return &plugin.Registration{Jobs: s.Jobs(), Migrations: migrations}, nil
}

// Boot validates registration and starts no workers or cleanup tasks.
func (p *Plugin) Boot(ctx context.Context, _ *plugin.App) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.service == nil {
		return ErrInvalidOptions
	}
	return nil
}

// Compile time contracts keep host and public service integration aligned.
var (
	_ plugin.Plugin = (*Plugin)(nil)
	_ Sender        = (*Service)(nil)
	_ Store         = (*SQLStore)(nil)
)

// RequiresQueue declares shared queue use when queued delivery is enabled.
func (p *Plugin) RequiresQueue() bool { return p.options.Service.Queue.Enabled }
