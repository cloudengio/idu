// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package jwt_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/cli/jwt"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/cmdutil/keys/keyscmd"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/cookies"
	"cloudeng.io/webapp/webauth/jwtutil"
)

func TestJWTCreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, tc := range []struct {
		name    string
		alg     string
		wantAlg string
	}{
		{"default", "", "ML-DSA-44"},
		{"mldsa44", "mldsa44", "ML-DSA-44"},
		{"mldsa65", "ML-DSA-65", "ML-DSA-65"},
		{"mldsa87", "mldsa87", "ML-DSA-87"},
		{"ed25519", "ed25519", "Ed25519"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testJWTCreateAlgorithm(ctx, t, tc.alg, tc.wantAlg)
		})
	}

	env := cli.NewEnv()
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
		Algorithm:  "rsa2048",
	}
	dir := t.TempDir()
	if err := jwt.New(env).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: filepath.Join(dir, "priv.json"),
		PublicKeyFile:  filepath.Join(dir, "pub.json"),
	}, nil); err == nil {
		t.Fatalf("expected error for unsupported algorithm")
	}

	// Missing jwt_issuer in configuration returns an error.
	if err := jwt.New(cli.NewEnv()).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: filepath.Join(dir, "priv.json"),
		PublicKeyFile:  filepath.Join(dir, "pub.json"),
	}, nil); err == nil {
		t.Fatalf("expected error when jwt_issuer is nil")
	}
}

func testJWTCreateAlgorithm(ctx context.Context, t *testing.T, alg, wantAlg string) {
	t.Helper()
	env := cli.NewEnv()
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
		Algorithm:  alg,
	}
	cmd := jwt.New(env)
	dir := t.TempDir()
	privPath := filepath.Join(dir, "priv.json")
	pubPath := filepath.Join(dir, "pub.json")

	if err := cmd.Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	privInfo, err := keyscmd.ReadKeyInfoFromLocalJSON(ctx, privPath)
	if err != nil {
		t.Fatalf("ReadKeyInfoFromLocalJSON(priv): %v", err)
	}
	if privInfo.User != "alice" || privInfo.ID != "k1" || len(privInfo.Token().Value()) == 0 {
		t.Fatalf("unexpected private key info: %+v", privInfo)
	}

	pubInfo, err := keyscmd.ReadKeyInfoFromLocalJSON(ctx, pubPath)
	if err != nil {
		t.Fatalf("ReadKeyInfoFromLocalJSON(pub): %v", err)
	}
	if pubInfo.User != "alice" || pubInfo.ID != "k1" {
		t.Fatalf("unexpected public key info: %+v", pubInfo)
	}
	var extra jwtutil.KeyExtra
	if err := pubInfo.UnmarshalExtra(&extra); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(extra.Algorithm), strings.ToLower(wantAlg)) {
		t.Fatalf("algorithm = %q, want %q", extra.Algorithm, wantAlg)
	}

	// Without --update, overwriting existing key files fails.
	if err := cmd.Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err == nil {
		t.Fatalf("expected error overwriting existing key files without --update")
	}

	// With --update, existing key files are overwritten.
	if err := cmd.Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
		Update:         true,
	}, nil); err != nil {
		t.Fatalf("Create with --update failed: %v", err)
	}
}

func TestJWTIssue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dir := t.TempDir()
	privPath := filepath.Join(dir, "priv.json")
	pubPath := filepath.Join(dir, "pub.json")

	env := cli.NewEnv()
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		JWTCookieSignerConfig: jwtutil.JWTCookieSignerConfig{
			JWTCookieConfig: jwtutil.JWTCookieConfig{
				Name:     "idu_auth",
				Insecure: true,
				ScopeAndDuration: cookies.ScopeAndDuration{
					Duration: time.Hour,
				},
			},
			JWTSignerConfig: jwtutil.JWTSignerConfig{
				Issuer:   "idu-test",
				Audience: []string{"idu-webui"},
				Duration: time.Hour,
			},
		},
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
	}
	if err := jwt.New(env).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	issueCtx := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())

	var out syncBuffer
	issueCmd := jwt.NewForTest(env, &out)
	errCh := make(chan error, 1)
	go func() {
		errCh <- issueCmd.Issue(issueCtx, &jwt.IssueFlags{
			Address:        "127.0.0.1:0",
			PrivateKeyFile: privPath,
			OneShot:        true,
		}, nil)
	}()

	url := waitForURL(t, &out, errCh)

	client := &http.Client{
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()

	// A request with an unexpected Host header, as used by DNS rebinding,
	// is rejected and does not use up the one-shot token.
	rebind, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	rebind.Host = "attacker.example"
	if resp, err := client.Do(rebind); err != nil {
		t.Fatal(err)
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode < 400 || len(resp.Cookies()) > 0 {
			t.Fatalf("expected the request to be denied, got %v %v", resp.Status, resp.Cookies())
		}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s failed: %v", url, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	var authCookie *http.Cookie
	for _, c := range resp.Cookies() {
		if c.Name == "idu_auth" {
			authCookie = c
			break
		}
	}
	if authCookie == nil || authCookie.Value == "" {
		t.Fatalf("expected idu_auth cookie in response, got %+v", resp.Cookies())
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}

func TestJWTIssueTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	privInfo, err := jwtutil.NewMLDSAKeyInfo("alice", "k1", mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	pubInfo := jwtutil.CloneKeyInfoForPublicKey(privInfo)

	ks := keys.NewInMemoryKeyStore()
	ks.Add(privInfo)
	issueCtx := keys.ContextWithKeyStore(ctx, ks)

	env := cli.NewEnv()
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		JWTCookieSignerConfig: jwtutil.JWTCookieSignerConfig{
			JWTCookieConfig: jwtutil.JWTCookieConfig{
				Name: "idu_auth",
				ScopeAndDuration: cookies.ScopeAndDuration{
					Duration: time.Hour,
				},
			},
			JWTSignerConfig: jwtutil.JWTSignerConfig{
				Issuer:   "idu-test",
				Audience: []string{"idu-webui"},
				Subject:  "alice",
				Duration: time.Hour,
			},
		},
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
	}

	var out syncBuffer
	issueCmd := jwt.NewForTest(env, &out)
	errCh := make(chan error, 1)
	go func() {
		errCh <- issueCmd.Issue(issueCtx, &jwt.IssueFlags{
			Address:      "127.0.0.1:0",
			OneShot:      true,
			TLSCertFlags: cli.TLSCertFlags{TLSPolicy: webapp.TLSPolicyStrict, SelfSignedTLS: true},
		}, nil)
	}()

	url := waitForPrefix(t, &out, "https://", errCh)

	client := &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, //nolint:gosec // ephemeral self-signed test cert
				MinVersion:         tls.VersionTLS13,
			},
		},
	}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTPS GET %s failed: %v", url, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 {
		t.Fatalf("missing TLS peer certificates")
	}
	if got := resp.TLS.PeerCertificates[0].SignatureAlgorithm; got != x509.MLDSA65 {
		t.Errorf("server cert signature algorithm = %v, want %v", got, x509.MLDSA65)
	}

	var authCookie *http.Cookie
	for _, c := range resp.Cookies() {
		if c.Name == "idu_auth" {
			authCookie = c
			break
		}
	}
	if authCookie == nil || authCookie.Value == "" || !authCookie.Secure {
		t.Fatalf("expected secure idu_auth cookie, got %+v", resp.Cookies())
	}

	validator, err := jwtutil.ValidatorForKeys(ctx, pubInfo)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validator.ParseAndValidate(ctx, []byte(authCookie.Value)); err != nil {
		t.Fatalf("ParseAndValidate ML-DSA JWT failed: %v", err)
	}

	if err := <-errCh; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}

func waitForURL(t *testing.T, out *syncBuffer, errCh <-chan error) string {
	t.Helper()
	return waitForPrefix(t, out, "http://", errCh)
}

func waitForPrefix(t *testing.T, out *syncBuffer, prefix string, errCh <-chan error) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if line := strings.TrimSpace(out.String()); strings.HasPrefix(line, prefix) {
			return line
		}
		select {
		case err := <-errCh:
			t.Fatalf("Issue exited early: %v", err)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("issuer did not print URL with prefix %q in time; output=%q", prefix, out.String())
	return ""
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestOneShotHandler(t *testing.T) {
	var issued atomic.Int64
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		issued.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	var cancels atomic.Int64
	h := jwt.OneShotHandlerForTest(next, func() { cancels.Add(1) })

	var wg sync.WaitGroup
	codes := make([]int, 10)
	for i := range codes {
		wg.Go(func() {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/auth", nil))
			codes[i] = rec.Code
		})
	}
	wg.Wait()
	ok, gone := 0, 0
	for _, c := range codes {
		switch c {
		case http.StatusOK:
			ok++
		case http.StatusGone:
			gone++
		}
	}
	if ok != 1 || gone != len(codes)-1 || issued.Load() != 1 || cancels.Load() != 1 {
		t.Errorf("ok %v, gone %v, issued %v, cancels %v", ok, gone, issued.Load(), cancels.Load())
	}
}

func TestJWTIssueRedirectAndCookieSize(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dir := t.TempDir()
	privPath := filepath.Join(dir, "priv.json")
	pubPath := filepath.Join(dir, "pub.json")

	env := newTestJWTEnv(t, "")
	if err := jwt.New(env).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	t.Run("redirect_delivers_cookie", func(t *testing.T) {
		testJWTIssueRedirectDeliversCookie(ctx, t, env, privPath)
	})
	t.Run("default_redirect_and_cookie_size", func(t *testing.T) {
		testJWTIssueDefaultRedirectAndSize(ctx, t, env, privPath)
	})
	t.Run("oversized_mldsa65_warns", func(t *testing.T) {
		testJWTIssueOversizedCookieWarns(ctx, t, dir)
	})
	t.Run("config_self_signed_tls_redirect", func(t *testing.T) {
		testJWTIssueConfigSelfSignedTLS(ctx, t, privPath)
	})
}

func newTestJWTEnv(_ *testing.T, alg string) *cli.Env {
	env := cli.NewEnv()
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		JWTCookieSignerConfig: jwtutil.JWTCookieSignerConfig{
			JWTCookieConfig: jwtutil.JWTCookieConfig{
				Name:     "idu_auth",
				Insecure: true,
				ScopeAndDuration: cookies.ScopeAndDuration{
					Duration: time.Hour,
				},
			},
			JWTSignerConfig: jwtutil.JWTSignerConfig{
				Issuer:   "idu-test",
				Audience: []string{"idu-webui"},
				Duration: time.Hour,
			},
		},
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
		Algorithm:  alg,
	}
	return env
}

func testJWTIssueRedirectDeliversCookie(ctx context.Context, t *testing.T, env *cli.Env, privPath string) {
	t.Helper()
	var gotCookieVal, gotPath string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if ck, err := r.Cookie("idu_auth"); err == nil {
			gotCookieVal = ck.Value
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	cfgEnv := *env
	cfgEnv.Config.WebUI = iduconfig.WebUIConfig{
		ListenAddress: strings.TrimPrefix(target.URL, "http://"),
	}

	issueCtx := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	var out, errOut syncBuffer
	issueCmd := jwt.NewWithStderrForTest(&cfgEnv, &out, &errOut)
	errCh := make(chan error, 1)
	go func() {
		errCh <- issueCmd.Issue(issueCtx, &jwt.IssueFlags{
			Address:        "127.0.0.1:0",
			PrivateKeyFile: privPath,
			OneShot:        true,
			IssueRedirect:  true,
		}, nil)
	}()

	issueURL := waitForURL(t, &out, errCh)
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{
		Jar:       jar,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, issueURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s failed: %v", issueURL, err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK || gotPath != "/" {
		t.Fatalf("expected redirect to /, got status %d path %q", resp.StatusCode, gotPath)
	}
	if gotCookieVal == "" {
		t.Fatalf("expected target webui server to receive idu_auth cookie after redirect")
	}
	if strings.Contains(errOut.String(), "warning:") {
		t.Fatalf("unexpected cookie warnings for default ML-DSA-44 insecure cookie: %s", errOut.String())
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}

func testJWTIssueDefaultRedirectAndSize(ctx context.Context, t *testing.T, env *cli.Env, privPath string) {
	t.Helper()
	issueCtx := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	var out, errOut syncBuffer
	issueCmd := jwt.NewWithStderrForTest(env, &out, &errOut)
	errCh := make(chan error, 1)
	go func() {
		errCh <- issueCmd.Issue(issueCtx, &jwt.IssueFlags{
			Address:        "127.0.0.1:0",
			PrivateKeyFile: privPath,
			OneShot:        true,
			IssueRedirect:  true,
		}, nil)
	}()

	issueURL := waitForURL(t, &out, errCh)
	noFollow := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer noFollow.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, issueURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "http://127.0.0.1:8080/" {
		t.Fatalf("expected 303 redirect to http://127.0.0.1:8080/, got %d location %q", resp.StatusCode, resp.Header.Get("Location"))
	}
	if sc := resp.Header.Get("Set-Cookie"); len(sc) == 0 || len(sc) > 4096 {
		t.Fatalf("Set-Cookie header length = %d, want (0, 4096]", len(sc))
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}

func testJWTIssueOversizedCookieWarns(ctx context.Context, t *testing.T, dir string) {
	t.Helper()
	mldsa65Env := newTestJWTEnv(t, "mldsa65")
	mldsa65Priv := filepath.Join(dir, "priv65.json")
	mldsa65Pub := filepath.Join(dir, "pub65.json")
	if err := jwt.New(mldsa65Env).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: mldsa65Priv,
		PublicKeyFile:  mldsa65Pub,
	}, nil); err != nil {
		t.Fatal(err)
	}

	var out65, errOut65 syncBuffer
	mldsa65Cmd := jwt.NewWithStderrForTest(mldsa65Env, &out65, &errOut65)
	errCh65 := make(chan error, 1)
	ctx65 := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	go func() {
		errCh65 <- mldsa65Cmd.Issue(ctx65, &jwt.IssueFlags{
			Address:        "127.0.0.1:0",
			PrivateKeyFile: mldsa65Priv,
			OneShot:        true,
		}, nil)
	}()

	u65 := waitForURL(t, &out65, errCh65)
	noFollow := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer noFollow.CloseIdleConnections()

	req65, err := http.NewRequestWithContext(ctx, http.MethodGet, u65, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp65, err := noFollow.Do(req65)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp65.Body)
	_ = resp65.Body.Close()

	if !strings.Contains(errOut65.String(), "exceeding the 4096-byte browser cookie limit") {
		t.Fatalf("expected 4096-byte cookie warning for mldsa65, got %q", errOut65.String())
	}
	if err := <-errCh65; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}

func testJWTIssueConfigSelfSignedTLS(ctx context.Context, t *testing.T, privPath string) {
	t.Helper()
	tlsEnv := newTestJWTEnv(t, "")
	tlsEnv.Config.JWTIssuer.Insecure = false
	tlsEnv.Config.JWTIssuer.TLSCerts = iduconfig.TLSCertConfig{SelfSigned: true}
	tlsEnv.Config.WebUI = iduconfig.WebUIConfig{
		ListenAddress: "127.0.0.1:9443",
		TLSCerts:      iduconfig.TLSCertConfig{SelfSigned: true},
	}

	issueCtx := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	var out, errOut syncBuffer
	cmd := jwt.NewWithStderrForTest(tlsEnv, &out, &errOut)
	errCh := make(chan error, 1)
	go func() {
		errCh <- cmd.Issue(issueCtx, &jwt.IssueFlags{
			Address:        "127.0.0.1:0",
			PrivateKeyFile: privPath,
			OneShot:        true,
			IssueRedirect:  true,
		}, nil)
	}()

	u := waitForPrefix(t, &out, "https://", errCh)
	noFollow := &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, //nolint:gosec // ephemeral self-signed test cert
				MinVersion:         tls.VersionTLS13,
			},
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer noFollow.CloseIdleConnections()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther || resp.Header.Get("Location") != "https://127.0.0.1:9443/" {
		t.Fatalf("expected 303 redirect to https://127.0.0.1:9443/, got %d location %q", resp.StatusCode, resp.Header.Get("Location"))
	}
	if strings.Contains(errOut.String(), "warning:") {
		t.Fatalf("unexpected warnings for config self_signed TLS: %s", errOut.String())
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Issue returned error: %v", err)
	}
}
