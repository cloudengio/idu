// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package webui implements the `idu webui` command.
package webui

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime/debug"
	"time"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/cli/stats"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmd/idu/webui"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/logging/ctxlog"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/webassets"
	"cloudeng.io/webapp/websec"
)

// Flags are the flags for `idu webui`.
type Flags struct {
	Address     string        `subcmd:"address,,listen address overriding webui.listen_address (default 127.0.0.1:8080)"`
	VerifyJWT   bool          `subcmd:"verify-jwt,true,require a valid JWT cookie on all requests"`
	KeyFile     string        `subcmd:"key-file,,comma-separated key files to load into the keystore"`
	OpenTimeout time.Duration `subcmd:"open-timeout,5s,how long a request waits for a locked database"`
	ReloadDir   string        `subcmd:"reload-dir,,directory to reload frontend assets from during development"`
	OpenBrowser bool          `subcmd:"open-browser,true,open the web UI in the default browser"`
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
	if !isLoopbackAddress(addr) {
		ctxlog.Warn(ctx, "the web UI only accepts requests from loopback addresses", "address", addr)
	}
	// The web UI's exit button cancels ctx, which shuts the server down.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	exit := func() {
		ctxlog.Info(ctx, "exit requested from the web UI")
		cancel()
	}
	uiSrv, handler, err := c.buildHandler(ctx, cfg, fl, addr, exit)
	if err != nil {
		return err
	}
	// Wait for any analysis started from the web UI to finish, and close
	// its database, before returning.
	defer uiSrv.Close()

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %q: %w", addr, err)
	}
	defer func() { _ = ln.Close() }()

	url := browserURL(ln.Addr())
	_, _ = fmt.Fprintf(c.stderr, "idu webui listening on %s\n", url)
	if fl.OpenBrowser {
		if err := webapp.OpenLink(url); err != nil {
			ctxlog.Warn(ctx, "failed to open browser", "url", url, "error", err)
		}
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return webapp.ServeWithShutdown(ctx, ln, srv, 2*time.Second)
}

// browserURL returns the URL for the web UI listening on addr. An
// unspecified address, eg. 0.0.0.0 or [::], is replaced with the loopback
// address since the web UI only accepts requests from loopback clients.
func browserURL(addr net.Addr) string {
	host, port, err := net.SplitHostPort(addr.String())
	if err != nil {
		return "http://" + addr.String() + "/"
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		if ip.To4() != nil {
			host = "127.0.0.1"
		} else {
			host = "::1"
		}
	}
	return "http://" + net.JoinHostPort(host, port) + "/"
}

// isLoopbackAddress reports whether addr's host is a loopback address or
// localhost.
func isLoopbackAddress(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// securityHeaders are the response headers set for all responses, they
// extend websec's defaults with a content security policy that prevents
// the execution of any script other than the UI's own.
var securityHeaders = map[string]string{
	"X-Frame-Options":              "DENY",
	"X-Content-Type-Options":       "nosniff",
	"Content-Security-Policy":      "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
	"Cross-Origin-Resource-Policy": "same-origin",
	"Cross-Origin-Opener-Policy":   "same-origin",
	"Cache-Control":                "no-store",
}

func (c *Commands) buildHandler(ctx context.Context, cfg iduconfig.T, fl *Flags, addr string, exit func()) (*webui.Server, http.Handler, error) {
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
		webui.WithVersion(buildVersion()),
		webui.WithLogger(logger),
		webui.WithExit(exit),
	)

	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}

	secOpts := []websec.Option{
		websec.WithLogger(logger),
		websec.WithAllowedHosts("127.0.0.1", "localhost", "::1", host),
		websec.WithCustomResponseHeaders(securityHeaders),
	}

	if fl.VerifyJWT {
		if cfg.WebUI.JWTVerification == nil {
			return nil, nil, fmt.Errorf("webui.jwt_verification must be configured when --verify-jwt is enabled")
		}
		pubKeys, err := keys.KeyInfosFromContext(ctx, cfg.WebUI.JWTVerification.VerificationKeys...)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to resolve verification keys: %w", err)
		}
		validator, err := cfg.WebUI.JWTVerification.NewCookieValidator(ctx, pubKeys...)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create JWT validator: %w", err)
		}
		secOpts = append(secOpts, websec.WithJWTCookie(validator.Name(), validator))
	}

	return srv, websec.NewLocalHost(srv.Handler(), secOpts...), nil
}

func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	return info.Main.Version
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
