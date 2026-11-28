// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package webui implements the `idu webui` command.
package webui

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/cli/stats"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmd/idu/webui"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/logging/ctxlog"
	"cloudeng.io/webapp/webassets"
	"cloudeng.io/webapp/webauth/jwtutil"
	"cloudeng.io/webapp/websec"
)

// Flags are the flags for `idu webui`.
type Flags struct {
	Address     string        `subcmd:"address,,listen address overriding webui.listen_address (default 127.0.0.1:8080)"`
	VerifyJWT   bool          `subcmd:"verify-jwt,true,require a valid JWT cookie on all requests"`
	KeyFile     string        `subcmd:"key-file,,comma-separated key files to load into the keystore"`
	OpenTimeout time.Duration `subcmd:"open-timeout,5s,how long a request waits for a locked database"`
	ReloadDir   string        `subcmd:"reload-dir,,directory to reload frontend assets from during development"`
}

// Commands implements the `idu webui` command.
type Commands struct {
	env    *cli.Env
	stderr io.Writer
}

// New returns Commands for env.
func New(env *cli.Env) *Commands {
	return &Commands{env: env, stderr: os.Stderr}
}

// Serve runs the web UI HTTP server until ctx is canceled.
func (c *Commands) Serve(ctx context.Context, values any, _ []string) error {
	fl := values.(*Flags)
	if fl.KeyFile != "" {
		if err := cli.LoadKeyFiles(ctx, fl.KeyFile); err != nil {
			return err
		}
	}

	cfg := c.env.Config
	if err := cfg.WebUI.Validate(); err != nil {
		return err
	}

	addr := cmp.Or(fl.Address, cfg.WebUI.ListenAddress, "127.0.0.1:8080")
	handler, err := c.buildHandler(ctx, cfg, fl, addr)
	if err != nil {
		return err
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %q: %w", addr, err)
	}
	defer func() { _ = ln.Close() }()

	_, _ = fmt.Fprintf(c.stderr, "idu webui listening on http://%s\n", ln.Addr().String())

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (c *Commands) buildHandler(ctx context.Context, cfg iduconfig.T, fl *Flags, addr string) (http.Handler, error) {
	logger := ctxlog.Logger(ctx)
	assetOpts := cfg.WebUI.Reload.Options()
	if fl.ReloadDir != "" {
		assetOpts = append(assetOpts, webassets.WithReloading(fl.ReloadDir, time.Now(), true))
	}

	srv := webui.NewServer(
		cfg,
		webui.WithAssets(webui.FrontendAssets(assetOpts...)),
		webui.WithOpenOptions(idudb.WithBackendFactory(c.env.DatabaseFactory)),
		webui.WithOpenTimeout(fl.OpenTimeout),
		webui.WithAnalyzer(c.analyzer()),
		webui.WithDefaultFilesystem(c.env.FS),
		webui.WithLogger(logger),
	)

	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}

	secOpts := []websec.Option{
		websec.WithLogger(logger),
		websec.WithAllowedHosts("127.0.0.1", "localhost", "::1", host),
	}

	if fl.VerifyJWT {
		if cfg.WebUI.JWTVerification == nil {
			return nil, fmt.Errorf("webui.jwt_verification must be configured when --verify-jwt is enabled")
		}
		pubKeys, err := keys.KeyInfosFromContext(ctx, cfg.WebUI.JWTVerification.VerificationKeys...)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve verification keys: %w", err)
		}
		validator, err := jwtutil.ValidatorForKeys(ctx, pubKeys...)
		if err != nil {
			return nil, fmt.Errorf("failed to create JWT validator: %w", err)
		}
		secOpts = append(secOpts, websec.WithJWTCookie(cfg.WebUI.JWTVerification.Name, validator))
	}

	return websec.NewLocalHost(srv.Handler(), secOpts...), nil
}

func (c *Commands) analyzer() webui.AnalyzeRunner {
	return func(runCtx context.Context, f iduconfig.Filesystem, p analyze.Progress, out io.Writer, force bool) error {
		env := c.env.ForFS(f.Config().Name)
		quiet := *env
		quiet.OpenProgress = io.Discard
		opts := []analyze.Option{
			analyze.WithOutput(out),
			analyze.WithSnapshot(stats.New(&quiet).Snapshot),
		}
		if p != nil {
			opts = append(opts, analyze.WithProgress(func(context.Context, bool) analyze.Progress { return p }))
		}
		flags := &analyze.Flags{
			FSFlag:    cli.FSFlag{FS: f.Config().Name},
			Progress:  true,
			Force:     force,
			Snapshot:  f.Config().SnapshotDir != "",
			SlowScans: idudb.DefaultSlowScanThreshold,
		}
		return analyze.New(&quiet, opts...).Analyze(runCtx, flags, []string{f.Location()})
	}
}
