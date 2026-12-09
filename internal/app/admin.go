package app

import (
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/bulwark-rms/bulwark/internal/admin"
	"github.com/bulwark-rms/bulwark/internal/observability"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
	"github.com/bulwark-rms/bulwark/internal/store"
	"github.com/bulwark-rms/bulwark/internal/store/cache"
)

// RunAdmin serves the admin API and runs the outbox relay.
func RunAdmin(ctx context.Context, rt *Runtime, st store.Store, snaps cache.Snapshots) error {
	var keys []admin.Key
	for _, k := range rt.Cfg.Admin.APIKeys {
		role := admin.Viewer
		if k.Role == "operator" {
			role = admin.Operator
		}
		keys = append(keys, admin.Key{Secret: k.Key, Name: k.Name, Role: role})
	}
	api := admin.New(admin.Options{Store: st, Cache: snaps, Bus: rt.Bus, Registry: rt.Reg, VaR: posttrade.NewVaRModel(rt.Reg, 0.8, 0.999), Keys: keys, Log: rt.Log, Debug: rt.Cfg.Admin.DebugEndpoints})
	mux := observability.NewMux(rt.Ready)
	api.Routes(mux)
	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error { return observability.Serve(ctx, rt.Log, rt.Cfg.Admin.HTTPAddr, mux) })
	eg.Go(func() error { return admin.RunRelay(ctx, st, rt.Bus, rt.Log, api.Wake()) })
	rt.Ready.Set(true)
	return eg.Wait()
}
