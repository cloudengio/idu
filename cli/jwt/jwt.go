// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package jwt implements the `idu jwt create` and `idu jwt issue` commands.
package jwt

import (
	"cmp"
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/user"
	"slices"
	"strings"
	"sync"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/cmdutil/keys/keyscmd"
	"cloudeng.io/logging/ctxlog"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/cookies"
	"cloudeng.io/webapp/webauth/jwtutil"
	"cloudeng.io/webapp/websec"
)

// CreateFlags are the flags for `idu jwt create`. Key identity and algorithm
// are read from jwt_issuer in the configuration file.
type CreateFlags struct {
	PrivateKeyFile string `subcmd:"private-key,,file to write the private signing key JSON to"`
	PublicKeyFile  string `subcmd:"public-key,,file to write the public verification key JSON to"`
	Update         bool   `subcmd:"update,false,overwrite existing private and public key files"`
}

// IssueFlags are the flags for `idu jwt issue`. JWT claims, cookie settings,
// and signing key spec are read from jwt_issuer in the configuration file.
type IssueFlags struct {
	Address        string `subcmd:"address,127.0.0.1:0,address to listen on for the JWT issuer"`
	PrivateKeyFile string `subcmd:"private-key,,file containing the private signing key (defaults to keys in config)"`
	OneShot        bool   `subcmd:"one-shot,true,shut down after issuing a single token"`
	OpenBrowser    bool   `subcmd:"open-browser,true,open the issuer URL in the default browser"`
	FixedURLPath   bool   `subcmd:"fixed-url-path,false,use a fixed /auth path instead of a random one"`
	IssueRedirect  bool   `subcmd:"issue-redirect,true,redirect to jwt_issuer.redirect after issuing the cookie"`
	cli.TLSCertFlags
}

// Commands implements the `idu jwt` subcommands.
type Commands struct {
	env    *cli.Env
	stdout io.Writer
	stderr io.Writer
}

// New returns Commands for env.
func New(env *cli.Env) *Commands {
	return &Commands{env: env, stdout: os.Stdout, stderr: os.Stderr}
}

// Create generates a new signing key pair using jwt_issuer.jwt_signing_key
// and jwt_issuer.jwt_algorithm (defaulting to ML-DSA-44 so the signed JWT
// fits inside the 4096-byte browser cookie limit) from the configuration file
// and writes the private and public key files in cloudeng.io/cmdutil/keys.Info
// JSON format.
func (c *Commands) Create(ctx context.Context, values any, _ []string) error {
	fl := values.(*CreateFlags)
	if fl.PrivateKeyFile == "" {
		return fmt.Errorf("--private-key is required")
	}
	if fl.PublicKeyFile == "" {
		return fmt.Errorf("--public-key is required")
	}
	cfg := c.env.Config.JWTIssuer
	if cfg == nil {
		return fmt.Errorf("jwt_issuer is not configured")
	}
	if cfg.SigningKey.User == "" || cfg.SigningKey.ID == "" {
		return fmt.Errorf("jwt_issuer.jwt_signing_key user and key_id are required in the configuration")
	}
	if !fl.Update {
		for _, p := range []string{fl.PrivateKeyFile, fl.PublicKeyFile} {
			if err := checkNewFile(p); err != nil {
				return err
			}
		}
	}

	privKey, err := newSigningKeyInfo(cfg.SigningKey.User, cfg.SigningKey.ID, cfg.Algorithm)
	if err != nil {
		return err
	}
	if err := keyscmd.SafeWriteKeyInfoJSON(ctx, privKey, fl.PrivateKeyFile, 0o600); err != nil {
		return fmt.Errorf("failed to write private key %q: %w", fl.PrivateKeyFile, err)
	}
	pubKey := jwtutil.CloneKeyInfoForPublicKey(privKey)
	if err := keyscmd.SafeWriteKeyInfoJSON(ctx, pubKey, fl.PublicKeyFile, 0o644); err != nil {
		return fmt.Errorf("failed to write public key %q: %w", fl.PublicKeyFile, err)
	}
	return nil
}

func checkNewFile(path string) error {
	if keyscmd.IsStdoutStdin(path) {
		return nil
	}
	if _, err := os.Stat(path); err == nil {
		return fmt.Errorf("%q already exists, use --update to overwrite it", path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("failed to check %q: %w", path, err)
	}
	return nil
}

func newSigningKeyInfo(user, id, algorithm string) (keys.Info, error) {
	switch strings.ToLower(strings.TrimSpace(algorithm)) {
	case "", "mldsa44", "ml-dsa-44":
		return jwtutil.NewMLDSAKeyInfo(user, id, mldsa.MLDSA44())
	case "mldsa65", "ml-dsa-65":
		return jwtutil.NewMLDSAKeyInfo(user, id, mldsa.MLDSA65())
	case "mldsa87", "ml-dsa-87":
		return jwtutil.NewMLDSAKeyInfo(user, id, mldsa.MLDSA87())
	case "ed25519", "eddsa":
		return jwtutil.NewED25519KeyInfo(user, id)
	default:
		return keys.Info{}, fmt.Errorf("unsupported signing algorithm %q: must be one of mldsa44, mldsa65, mldsa87, or ed25519", algorithm)
	}
}

// Issue runs an HTTP server that issues a signed JWT authentication cookie
// at an ephemeral (or fixed) URL path.
func (c *Commands) Issue(ctx context.Context, values any, _ []string) error {
	fl := values.(*IssueFlags)
	if fl.PrivateKeyFile != "" {
		if err := cli.LoadKeyFiles(ctx, fl.PrivateKeyFile); err != nil {
			return err
		}
	}
	cfg := c.env.Config.JWTIssuer
	if cfg == nil {
		return fmt.Errorf("jwt_issuer is not configured")
	}
	setup, err := newIssuerSetup(ctx, *cfg, c.env.Config.WebUI, fl)
	if err != nil {
		return err
	}
	urlPath, err := issuerPath(fl.FixedURLPath)
	if err != nil {
		return err
	}

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", fl.Address)
	if err != nil {
		return fmt.Errorf("failed to listen on %q: %w", fl.Address, err)
	}
	defer func() { _ = ln.Close() }()

	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	mux := http.NewServeMux()
	if fl.OneShot {
		mux.Handle(urlPath, oneShotHandler(setup.handler, cancel))
	} else {
		mux.Handle(urlPath, setup.handler)
	}

	host, _, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		return fmt.Errorf("failed to determine the host of %v: %w", ln.Addr(), err)
	}
	tlsCerts := cli.MergeTLSCertConfig(cfg.TLSCerts, fl.TLSCertFlags)
	tlsCfg, err := cli.NewServerTLSConfig(ctx, tlsCerts, host)
	if err != nil {
		return err
	}
	// The issuer hands out signed tokens and so is protected in the same
	// way as the web UI: only loopback clients and expected Host headers
	// are accepted, and cross-site requests are blocked.
	srv := &http.Server{
		Handler: websec.NewLocalHost(mux,
			websec.WithLogger(ctxlog.Logger(ctx)),
			websec.WithAllowedHosts("127.0.0.1", "localhost", "::1", host)),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
	}
	// Disable HTTP keep-alives so one-shot shutdown does not wait on idle
	// client connections (including rejected probes or browser sockets).
	srv.SetKeepAlivesEnabled(false)

	if err := checkCookieSize(ctx, setup); err != nil {
		return err
	}
	issuerURL := formatIssuerURL(ln.Addr(), tlsCfg != nil, urlPath, cfg.Domain, setup.redirectURL)
	c.warnCookieCompatibility(ctx, *cfg, tlsCfg != nil, issuerURL, setup)

	_, _ = fmt.Fprintf(c.stdout, "%s\n", issuerURL)
	if fl.OpenBrowser {
		if err := webapp.OpenLink(issuerURL); err != nil {
			ctxlog.Warn(ctx, "failed to open browser", "url", issuerURL, "error", err)
		}
	}

	return cli.ServeHTTPOrTLS(serveCtx, ln, srv, 2*time.Second)
}

type issuerSetup struct {
	handler     http.Handler
	signer      jwtutil.Signer
	opts        []jwtutil.JWTIssuerOption
	redirectURL string
}

func newIssuerSetup(ctx context.Context, cfg iduconfig.JWTIssuerConfig, webCfg iduconfig.WebUIConfig, fl *IssueFlags) (issuerSetup, error) {
	if err := cfg.Validate(); err != nil {
		return issuerSetup{}, err
	}
	subject, err := resolveSubject(cfg)
	if err != nil {
		return issuerSetup{}, err
	}
	signer, err := jwtutil.SignerForKey(ctx, cfg.SigningKey)
	if err != nil {
		return issuerSetup{}, fmt.Errorf("failed to load signing key %v: %w", cfg.SigningKey, err)
	}
	opts := cfg.IssuerOptions(false)
	var redirectURL string
	if fl.IssueRedirect {
		redirectURL = resolveRedirectURL(cfg, webCfg)
		if redirectURL != "" {
			opts = append(opts, jwtutil.WithRedirect(redirectURL))
		}
	}
	opts = append(opts, jwtutil.WithSubject(subject), jwtutil.WithLogger(ctxlog.Logger(ctx)))
	issuerHandler, err := jwtutil.NewJWTIssuer(signer, opts...)
	if err != nil {
		return issuerSetup{}, fmt.Errorf("failed to create JWT issuer: %w", err)
	}
	return issuerSetup{
		handler:     issuerHandler,
		signer:      signer,
		opts:        opts,
		redirectURL: redirectURL,
	}, nil
}

func resolveRedirectURL(cfg iduconfig.JWTIssuerConfig, webCfg iduconfig.WebUIConfig) string {
	if cfg.Redirect != "" {
		return cfg.Redirect
	}
	listenAddr := cmp.Or(webCfg.ListenAddress, "127.0.0.1:8080")
	return cli.LoopbackURL(listenAddr, webCfg.TLSCerts.Enabled())
}

func formatIssuerURL(addr net.Addr, tlsEnabled bool, urlPath, cookieDomain, redirectURL string) string {
	base := strings.TrimSuffix(cli.LoopbackURL(addr.String(), tlsEnabled), "/")
	if cookieDomain == "" && redirectURL != "" {
		if ru, err := url.Parse(redirectURL); err == nil && strings.EqualFold(ru.Hostname(), "localhost") {
			if bu, err := url.Parse(base); err == nil {
				if ip := net.ParseIP(bu.Hostname()); ip != nil && ip.IsLoopback() {
					base = bu.Scheme + "://" + net.JoinHostPort("localhost", bu.Port())
				}
			}
		}
	}
	return base + urlPath
}

type headerRecorder struct {
	header http.Header
}

func (r *headerRecorder) Header() http.Header         { return r.header }
func (r *headerRecorder) Write(p []byte) (int, error) { return len(p), nil }
func (r *headerRecorder) WriteHeader(int)             {}

// errorRecorder is a slog.Handler that records the first error logged via
// an "error" attribute.
type errorRecorder struct {
	mu  sync.Mutex
	err error
}

func (r *errorRecorder) Enabled(context.Context, slog.Level) bool { return true }
func (r *errorRecorder) WithAttrs([]slog.Attr) slog.Handler       { return r }
func (r *errorRecorder) WithGroup(string) slog.Handler            { return r }
func (r *errorRecorder) Handle(_ context.Context, rec slog.Record) error {
	rec.Attrs(func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok && a.Key == "error" {
			r.mu.Lock()
			if r.err == nil {
				r.err = err
			}
			r.mu.Unlock()
			return false
		}
		return true
	})
	return nil
}

func (r *errorRecorder) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

// checkCookieSize issues a token without serving it to find out whether
// the cookie is too large for browsers, in which case the issuer refuses to
// issue it and an error is returned since no token could ever be issued.
func checkCookieSize(ctx context.Context, setup issuerSetup) error {
	probeErrs := &errorRecorder{}
	probeOpts := append(slices.Clone(setup.opts), jwtutil.WithLogger(slog.New(probeErrs)))
	probeHandler, err := jwtutil.NewJWTIssuer(setup.signer, probeOpts...)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	if err != nil {
		return err
	}
	probeHandler.ServeHTTP(&headerRecorder{header: make(http.Header)}, req)
	if err := probeErrs.Err(); errors.Is(err, cookies.ErrCookieTooLarge) {
		return fmt.Errorf("the JWT cookie exceeds the %d-byte browser cookie limit and so cannot be issued (%w); recreate the key with jwt_algorithm: mldsa44 or ed25519", cookies.MaxCookieSize, err)
	}
	return nil
}

func (c *Commands) warnCookieCompatibility(ctx context.Context, cfg iduconfig.JWTIssuerConfig, tlsEnabled bool, issuerURL string, setup issuerSetup) {
	warn := func(msg string, args ...any) {
		ctxlog.Warn(ctx, msg, args...)
		if c.stderr != nil {
			_, _ = fmt.Fprintf(c.stderr, "warning: %s\n", msg)
		}
	}
	if !tlsEnabled && !cfg.Insecure {
		warn("issuing a Secure cookie over plain http:// (cookie.insecure is false); browsers such as Safari will ignore it unless TLS is enabled or cookie.insecure is true")
	}
	if setup.redirectURL != "" {
		iu, ierr := url.Parse(issuerURL)
		ru, rerr := url.Parse(setup.redirectURL)
		if ierr == nil && rerr == nil {
			if iu.Scheme != ru.Scheme && !cfg.Insecure {
				warn(fmt.Sprintf("issuer scheme (%s) differs from redirect scheme (%s) while cookie.insecure is false; Secure/SameSite=Strict cookies will not be sent across http/https", iu.Scheme, ru.Scheme))
			}
			if cfg.Domain == "" && !strings.EqualFold(iu.Hostname(), ru.Hostname()) {
				warn(fmt.Sprintf("issuer host (%s) differs from redirect host (%s); host-only cookies will not be sent after redirect", iu.Hostname(), ru.Hostname()))
			}
		}
	}
}

func resolveSubject(cfg iduconfig.JWTIssuerConfig) (string, error) {
	if cfg.Subject != "" {
		return cfg.Subject, nil
	}
	if cfg.SigningKey.User != "" {
		return cfg.SigningKey.User, nil
	}
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("failed to determine current user (set jwt_issuer.jwt_subject): %w", err)
	}
	return u.Username, nil
}

func issuerPath(fixed bool) (string, error) {
	if fixed {
		return "/auth", nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("failed to generate random issuer path: %w", err)
	}
	return "/auth/" + hex.EncodeToString(buf[:]), nil
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// oneShotHandler issues a single token: once a token has been issued,
// cancel is called to shut down the server, and any other requests,
// including concurrent ones, are rejected.
func oneShotHandler(next http.Handler, cancel context.CancelFunc) http.Handler {
	var mu sync.Mutex
	issued := false
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "close")
		mu.Lock()
		if issued {
			mu.Unlock()
			http.Error(w, "a token has already been issued", http.StatusGone)
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		didIssue := rec.status >= 200 && rec.status < 400
		if didIssue {
			issued = true
		}
		mu.Unlock()
		if didIssue {
			cancel()
		}
	})
}
