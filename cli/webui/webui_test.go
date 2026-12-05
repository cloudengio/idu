// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/cli/jwt"
	cliwebui "cloudeng.io/cmd/idu/cli/webui"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmd/idu/internal/cli/clitest"
	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/webauth/jwtutil"
)

func TestWebUIJWTAuth(t *testing.T) {
	ctx := context.Background()
	tmpDir, root := clitest.NewHardlinkTree(t)
	cfg := clitest.WriteHardlinkConfig(t, tmpDir, root, iduconfig.HardlinkDedupSummaries)

	env := cli.NewEnv()
	env.Config = cfg
	env.OpenProgress = io.Discard
	if err := analyze.New(env, analyze.WithOutput(io.Discard)).Analyze(ctx, &analyze.Flags{}, []string{root}); err != nil {
		t.Fatal(err)
	}

	pubCtx, signCtx := setupTestJWTKeys(ctx, t, env, tmpDir)
	ctx = pubCtx

	env.Config.WebUI = iduconfig.WebUIConfig{
		JWTVerification: &iduconfig.JWTValidatorConfig{
			JWTCookieValidatorConfig: jwtutil.JWTCookieValidatorConfig{
				JWTCookieConfig: jwtutil.JWTCookieConfig{
					Name:     "idu_auth",
					Insecure: true,
				},
				JWTValidatorConfig: jwtutil.JWTValidatorConfig{
					Issuer:   "idu-test",
					Audience: []string{"idu-webui"},
				},
			},
			VerificationKeys: []keys.KeySpec{{User: "alice", ID: "k1"}},
		},
	}

	cmd := cliwebui.New(env)
	var exits atomic.Int32
	handler, err := cmd.BuildHandlerForTest(ctx, &cliwebui.Flags{
		VerifyJWT:   true,
		OpenTimeout: time.Second,
	}, "127.0.0.1:8080", func() { exits.Add(1) })
	if err != nil {
		t.Fatal(err)
	}

	// Unauthenticated request should be rejected with 401.
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/api/v1/health", nil)
	req.Host = "127.0.0.1:8080"
	req.RemoteAddr = "127.0.0.1:12345"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without JWT cookie, got %d", rec.Code)
	}

	// Issue a signed JWT cookie using the private key.
	signer, err := jwtutil.SignerForKey(signCtx, keys.KeySpec{User: "alice", ID: "k1"})
	if err != nil {
		t.Fatal(err)
	}

	// A token with a mismatched audience must be rejected with 401.
	wrongIssuer, err := jwtutil.NewJWTIssuer(signer,
		jwtutil.WithSubject("alice"),
		jwtutil.WithIssuer("idu-test"),
		jwtutil.WithAudience("other-app"),
		jwtutil.WithExpiration(time.Hour),
		jwtutil.WithInsecureCookie("idu_auth", jwtutil.JWTCookieConfig{}.ScopeAndDuration),
	)
	if err != nil {
		t.Fatal(err)
	}
	wrongRec := httptest.NewRecorder()
	wrongIssuer.ServeHTTP(wrongRec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/auth", nil))
	wrongReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/api/v1/filesystems", nil)
	wrongReq.Host = "127.0.0.1:8080"
	wrongReq.RemoteAddr = "127.0.0.1:12345"
	wrongReq.AddCookie(wrongRec.Result().Cookies()[0])
	wrongAuthRec := httptest.NewRecorder()
	handler.ServeHTTP(wrongAuthRec, wrongReq)
	if wrongAuthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for mismatched audience, got %d", wrongAuthRec.Code)
	}

	issuer, err := jwtutil.NewJWTIssuer(signer,
		jwtutil.WithSubject("alice"),
		jwtutil.WithIssuer("idu-test"),
		jwtutil.WithAudience("idu-webui"),
		jwtutil.WithExpiration(time.Hour),
		jwtutil.WithInsecureCookie("idu_auth", jwtutil.JWTCookieConfig{}.ScopeAndDuration),
	)
	if err != nil {
		t.Fatal(err)
	}
	issueReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/auth", nil)
	issueRec := httptest.NewRecorder()
	issuer.ServeHTTP(issueRec, issueReq)
	cookies := issueRec.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatalf("expected issued cookie, got none (status %d)", issueRec.Code)
	}

	// Authenticated request with JWT cookie should succeed.
	authReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8080/api/v1/filesystems", nil)
	authReq.Host = "127.0.0.1:8080"
	authReq.RemoteAddr = "127.0.0.1:12345"
	authReq.AddCookie(cookies[0])
	authRec := httptest.NewRecorder()
	handler.ServeHTTP(authRec, authReq)
	if authRec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid JWT cookie, got %d: %s", authRec.Code, authRec.Body.String())
	}
	if csp := authRec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") || !strings.Contains(csp, "frame-ancestors 'none'") {
		t.Errorf("unexpected Content-Security-Policy: %q", csp)
	}

	checkExitRequiresAuth(t, handler, cookies[0], &exits)
}

// checkExitRequiresAuth verifies that exiting requires a valid JWT cookie
// and a same-origin request.
func checkExitRequiresAuth(t *testing.T, handler http.Handler, cookie *http.Cookie, exits *atomic.Int32) {
	t.Helper()
	exitReq := func(c *http.Cookie, fetchSite string) int {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8080/api/v1/exit", nil)
		req.Host = "127.0.0.1:8080"
		req.RemoteAddr = "127.0.0.1:12345"
		if c != nil {
			req.AddCookie(c)
		}
		if fetchSite != "" {
			req.Header.Set("Sec-Fetch-Site", fetchSite)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := exitReq(nil, "same-origin"); code != http.StatusUnauthorized {
		t.Errorf("exit without a cookie: got %d, want %d", code, http.StatusUnauthorized)
	}
	if code := exitReq(cookie, "cross-site"); code != http.StatusForbidden {
		t.Errorf("cross-site exit: got %d, want %d", code, http.StatusForbidden)
	}
	if n := exits.Load(); n != 0 {
		t.Fatalf("exit called %d times by rejected requests", n)
	}
	if code := exitReq(cookie, "same-origin"); code != http.StatusAccepted {
		t.Errorf("exit: got %d, want %d", code, http.StatusAccepted)
	}
	if n := exits.Load(); n != 1 {
		t.Errorf("exit called %d times, want 1", n)
	}
}

func TestBrowserURL(t *testing.T) {
	for _, tc := range []struct {
		addr *net.TCPAddr
		tls  bool
		want string
	}{
		{&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080}, false, "http://127.0.0.1:8080/"},
		{&net.TCPAddr{IP: net.IPv4zero, Port: 8080}, false, "http://127.0.0.1:8080/"},
		{&net.TCPAddr{IP: net.IPv6unspecified, Port: 9000}, false, "http://[::1]:9000/"},
		{&net.TCPAddr{IP: net.IPv6loopback, Port: 9000}, false, "http://[::1]:9000/"},
		{&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8443}, true, "https://127.0.0.1:8443/"},
		{&net.TCPAddr{IP: net.IPv6unspecified, Port: 8443}, true, "https://[::1]:8443/"},
	} {
		if got := cliwebui.BrowserURLForTest(tc.addr, tc.tls); got != tc.want {
			t.Errorf("%v (tls=%v): got %v, want %v", tc.addr, tc.tls, got, tc.want)
		}
	}
}

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWebUIServeTLS(t *testing.T) {
	t.Run("flag", func(t *testing.T) {
		testWebUIServeTLS(t, true, iduconfig.TLSCertConfig{})
	})
	t.Run("config", func(t *testing.T) {
		testWebUIServeTLS(t, false, iduconfig.TLSCertConfig{
			TLSCertConfig: webapp.TLSCertConfig{TLSPolicy: webapp.TLSPolicyStrict},
			SelfSigned:    true,
		})
	})
}

func testWebUIServeTLS(t *testing.T, flagSelfSigned bool, tlsCfg iduconfig.TLSCertConfig) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tmpDir, root := clitest.NewHardlinkTree(t)
	cfg := clitest.WriteHardlinkConfig(t, tmpDir, root, iduconfig.HardlinkDedupSummaries)
	env := cli.NewEnv()
	env.Config = cfg
	env.OpenProgress = io.Discard
	if err := analyze.New(env, analyze.WithOutput(io.Discard)).Analyze(ctx, &analyze.Flags{}, []string{root}); err != nil {
		t.Fatal(err)
	}

	pubCtx, signCtx := setupTestJWTKeys(ctx, t, env, tmpDir)

	env.Config.WebUI = iduconfig.WebUIConfig{
		TLSCerts: tlsCfg,
		JWTVerification: &iduconfig.JWTValidatorConfig{
			JWTCookieValidatorConfig: jwtutil.JWTCookieValidatorConfig{
				JWTCookieConfig: jwtutil.JWTCookieConfig{
					Name: "idu_auth",
				},
				JWTValidatorConfig: jwtutil.JWTValidatorConfig{
					Issuer:   "idu-test",
					Audience: []string{"idu-webui"},
				},
			},
			VerificationKeys: []keys.KeySpec{{User: "alice", ID: "k1"}},
		},
	}

	var stderr syncBuf
	cmd := cliwebui.NewForTest(env, &stderr)
	serveCtx, serveCancel := context.WithCancel(pubCtx)
	defer serveCancel()
	errCh := make(chan error, 1)
	fl := &cliwebui.Flags{
		Address:     "127.0.0.1:0",
		VerifyJWT:   true,
		OpenTimeout: time.Second,
	}
	if flagSelfSigned {
		fl.TLSCertFlags = cli.TLSCertFlags{
			TLSPolicy:     webapp.TLSPolicyStrict,
			SelfSignedTLS: true,
		}
	}
	go func() {
		errCh <- cmd.Serve(serveCtx, fl, nil)
	}()

	baseURL := waitForWebUIURL(t, &stderr, errCh)

	signer, err := jwtutil.SignerForKey(signCtx, keys.KeySpec{User: "alice", ID: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := jwtutil.NewJWTIssuer(signer,
		jwtutil.WithSubject("alice"),
		jwtutil.WithIssuer("idu-test"),
		jwtutil.WithAudience("idu-webui"),
		jwtutil.WithExpiration(time.Hour),
		jwtutil.WithSecureCookie("idu_auth", jwtutil.JWTCookieConfig{}.ScopeAndDuration),
	)
	if err != nil {
		t.Fatal(err)
	}
	issueRec := httptest.NewRecorder()
	issuer.ServeHTTP(issueRec, httptest.NewRequest(http.MethodGet, baseURL+"auth", nil))
	cookie := issueRec.Result().Cookies()[0]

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

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"api/v1/filesystems", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.AddCookie(cookie)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("HTTPS GET failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got status %d, want 200", resp.StatusCode)
	}
	if resp.TLS == nil || len(resp.TLS.PeerCertificates) == 0 {
		t.Fatalf("missing TLS peer certificates")
	}
	if got := resp.TLS.PeerCertificates[0].SignatureAlgorithm; got != x509.MLDSA65 {
		t.Errorf("server cert signature algorithm = %v, want %v", got, x509.MLDSA65)
	}

	serveCancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Serve: %v", err)
	}
}

func setupTestJWTKeys(ctx context.Context, t *testing.T, env *cli.Env, tmpDir string) (pubCtx, signCtx context.Context) {
	t.Helper()
	privPath := filepath.Join(tmpDir, "priv.json")
	pubPath := filepath.Join(tmpDir, "pub.json")
	env.Config.JWTIssuer = &iduconfig.JWTIssuerConfig{
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
	}
	if err := jwt.New(env).Create(ctx, &jwt.CreateFlags{
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err != nil {
		t.Fatal(err)
	}
	env.Config.Keys = []string{pubPath}
	pubCtx = keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	if err := cli.LoadKeyFiles(pubCtx, env.Config.Keys...); err != nil {
		t.Fatal(err)
	}
	signCtx = keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	if err := cli.LoadKeyFiles(signCtx, privPath); err != nil {
		t.Fatal(err)
	}
	return pubCtx, signCtx
}

func waitForWebUIURL(t *testing.T, stderr *syncBuf, errCh <-chan error) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, rest, ok := strings.Cut(stderr.String(), "listening on "); ok {
			baseURL := strings.TrimSpace(rest)
			if !strings.HasPrefix(baseURL, "https://") {
				t.Fatalf("expected https URL, got %q", baseURL)
			}
			return baseURL
		}
		select {
		case err := <-errCh:
			t.Fatalf("Serve exited early: %v", err)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("webui did not print listening URL in time (stderr=%q)", stderr.String())
	return ""
}
