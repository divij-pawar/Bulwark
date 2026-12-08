package main

import (
	"context"
	"flag"
	"fmt"

	"github.com/bulwark-rms/bulwark/internal/app"
	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/store/cache"
	"github.com/bulwark-rms/bulwark/internal/store/pgstore"
)

func loadConfig(name string, args []string) (config.Config, error) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	path := fs.String("config", "", "YAML config file (defaults are used for anything missing)")
	if err := fs.Parse(args); err != nil {
		return config.Config{}, err
	}
	return config.Load(*path)
}

func runtimeFor(ctx context.Context, service string, args []string) (*app.Runtime, error) {
	cfg, err := loadConfig(service, args)
	if err != nil {
		return nil, err
	}
	return app.NewRuntime(ctx, cfg, service, nil)
}

func runGateway(ctx context.Context, args []string) error {
	rt, err := runtimeFor(ctx, "gateway", args)
	if err != nil {
		return err
	}
	defer rt.Close()
	var src interface {
		Take(context.Context, int) (int, error)
	}
	if gl := rt.Cfg.Gateway.GlobalRateLimit; gl.Enabled {
		r := cache.NewRedis(rt.Cfg.Redis.Addr)
		if err := r.Ping(ctx); err != nil {
			return fmt.Errorf("redis: %w", err)
		}
		defer r.Close()
		src = r.NewTokenBucket("orders", gl.PerSecond, gl.Burst)
	}
	return app.RunGateway(ctx, rt, app.NewGateway(rt, src))
}

func runEngine(ctx context.Context, args []string) error {
	rt, err := runtimeFor(ctx, "engine", args)
	if err != nil {
		return err
	}
	defer rt.Close()
	st, err := pgstore.Open(ctx, rt.Cfg.Postgres.DSN, rt.Cfg.Postgres.MaxConns, rt.Reg)
	if err != nil {
		return err
	}
	defer st.Close()
	r := cache.NewRedis(rt.Cfg.Redis.Addr)
	defer r.Close()
	return app.RunEngine(ctx, rt, st, r)
}

func runAdmin(ctx context.Context, args []string) error {
	rt, err := runtimeFor(ctx, "admin", args)
	if err != nil {
		return err
	}
	defer rt.Close()
	st, err := pgstore.Open(ctx, rt.Cfg.Postgres.DSN, rt.Cfg.Postgres.MaxConns, rt.Reg)
	if err != nil {
		return err
	}
	defer st.Close()
	r := cache.NewRedis(rt.Cfg.Redis.Addr)
	defer r.Close()
	return app.RunAdmin(ctx, rt, st, r)
}

func runSimulator(ctx context.Context, args []string) error {
	rt, err := runtimeFor(ctx, "simulator", args)
	if err != nil {
		return err
	}
	defer rt.Close()
	return app.RunSimulator(ctx, rt)
}
