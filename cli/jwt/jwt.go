// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package jwt implements the `idu jwt create` and `idu jwt issue` commands.
package jwt

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/user"
	"sync"
	"time"

	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/cmdutil/keys/keyscmd"
	"cloudeng.io/logging/ctxlog"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/webauth/jwtutil"
	"cloudeng.io/webapp/websec"
)

// CreateFlags are the flags for `idu jwt create`.
type CreateFlags struct {
	User           string `subcmd:"user,,user associated with the signing key"`
	ID             string `subcmd:"id,,key identifier"`
	PrivateKeyFile string `subcmd:"private-key,,file to write the private signing key JSON to"`
	PublicKeyFile  string `subcmd:"public-key,,file to write the public verification key JSON to"`
}

// IssueFlags are the flags for `idu jwt issue`.
type IssueFlags struct {
	Address       string `subcmd:"address,127.0.0.1:0,address to listen on for the JWT issuer"`
	Subject       string `subcmd:"subject,,JWT subject claim (defaults to current OS user)"`
	SigningKey    string `subcmd:"signing-key,,key spec (user:id or id) overriding jwt_issuer.signing_key"`
	KeyFile       string `subcmd:"key-file,,comma-separated key files to load into the keystore"`
	OneShot       bool   `subcmd:"one-shot,true,shut down after issuing a single token"`
	OpenBrowser   bool   `subcmd:"open-browser,false,open the issuer URL in the default browser"`
	FixedURLPath  bool   `subcmd:"fixed-url-path,false,use a fixed /auth path instead of a random one"`
	IssueRedirect bool   `subcmd:"issue-redirect,true,redirect to jwt_issuer.redirect after issuing the cookie"`
}

// Commands implements the `idu jwt` subcommands.
type Commands struct {
	env    *cli.Env
	stdout io.Writer
}

// New returns Commands for env.
func New(env *cli.Env) *Commands {
	return &Commands{env: env, stdout: os.Stdout}
}

// Create generates a new Ed25519 key pair and writes the private and public
// key files in cloudeng.io/cmdutil/keys.Info JSON format.
func (c *Commands) Create(ctx context.Context, values any, _ []string) error {
	fl := values.(*CreateFlags)
	if fl.User == "" {
		return fmt.Errorf("--user is required")
	}
	if fl.ID == "" {
		return fmt.Errorf("--id is required")
	}
	if fl.PrivateKeyFile == "" {
		return fmt.Errorf("--private-key is required")
	}
	if fl.PublicKeyFile == "" {
		return fmt.Errorf("--public-key is required")
	}

	privKey, err := jwtutil.NewED25519KeyInfo(fl.User, fl.ID)
	if err != nil {
		return fmt.Errorf("failed to create Ed25519 key: %w", err)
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

// Issue runs an HTTP server that issues a signed JWT authentication cookie
// at an ephemeral (or fixed) URL path.
func (c *Commands) Issue(ctx context.Context, values any, _ []string) error {
	fl := values.(*IssueFlags)
	if fl.KeyFile != "" {
		if err := cli.LoadKeyFiles(ctx, fl.KeyFile); err != nil {
			return err
		}
	}
	cfg := c.env.Config.JWTIssuer
	if fl.SigningKey != "" {
		cfg.SigningKey = keys.ParseKeySpecValue(fl.SigningKey)
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	subject, err := resolveSubject(fl.Subject)
	if err != nil {
		return err
	}

	signer, err := jwtutil.SignerForKey(ctx, cfg.SigningKey)
	if err != nil {
		return fmt.Errorf("failed to load signing key %v: %w", cfg.SigningKey, err)
	}

	opts := cfg.IssuerOptions(fl.IssueRedirect)
	opts = append(opts, jwtutil.WithSubject(subject), jwtutil.WithLogger(ctxlog.Logger(ctx)))
	issuerHandler, err := jwtutil.NewJWTIssuer(signer, opts...)
	if err != nil {
		return fmt.Errorf("failed to create JWT issuer: %w", err)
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
		mux.Handle(urlPath, oneShotHandler(issuerHandler, cancel))
	} else {
		mux.Handle(urlPath, issuerHandler)
	}

	host, _, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		return fmt.Errorf("failed to determine the host of %v: %w", ln.Addr(), err)
	}
	// The issuer hands out signed tokens and so is protected in the same
	// way as the web UI: only loopback clients and expected Host headers
	// are accepted, and cross-site requests are blocked.
	srv := &http.Server{
		Handler: websec.NewLocalHost(mux,
			websec.WithLogger(ctxlog.Logger(ctx)),
			websec.WithAllowedHosts("127.0.0.1", "localhost", "::1", host)),
		ReadHeaderTimeout: 10 * time.Second,
	}
	// Disable HTTP keep-alives so one-shot shutdown does not wait on idle
	// client connections (including rejected probes or browser sockets).
	srv.SetKeepAlivesEnabled(false)

	url := fmt.Sprintf("http://%s%s", ln.Addr().String(), urlPath)
	_, _ = fmt.Fprintf(c.stdout, "%s\n", url)
	if fl.OpenBrowser {
		if err := webapp.OpenLink(url); err != nil {
			ctxlog.Warn(ctx, "failed to open browser", "url", url, "error", err)
		}
	}

	return webapp.ServeWithShutdown(serveCtx, ln, srv, 2*time.Second)
}

func resolveSubject(explicit string) (string, error) {
	if explicit != "" {
		return explicit, nil
	}
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("failed to determine current user (use --subject): %w", err)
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
