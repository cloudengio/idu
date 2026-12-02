// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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

	privPath := filepath.Join(tmpDir, "priv.json")
	pubPath := filepath.Join(tmpDir, "pub.json")
	if err := jwt.New(env).Create(ctx, &jwt.CreateFlags{
		User:           "alice",
		ID:             "k1",
		PrivateKeyFile: privPath,
		PublicKeyFile:  pubPath,
	}, nil); err != nil {
		t.Fatal(err)
	}

	ks := keys.NewInMemoryKeyStore()
	ctx = keys.ContextWithKeyStore(ctx, ks)
	if err := cli.LoadKeyFiles(ctx, pubPath); err != nil {
		t.Fatal(err)
	}

	signCtx := keys.ContextWithKeyStore(ctx, keys.NewInMemoryKeyStore())
	if err := cli.LoadKeyFiles(signCtx, privPath); err != nil {
		t.Fatal(err)
	}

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
		want string
	}{
		{&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8080}, "http://127.0.0.1:8080/"},
		{&net.TCPAddr{IP: net.IPv4zero, Port: 8080}, "http://127.0.0.1:8080/"},
		{&net.TCPAddr{IP: net.IPv6unspecified, Port: 9000}, "http://[::1]:9000/"},
		{&net.TCPAddr{IP: net.IPv6loopback, Port: 9000}, "http://[::1]:9000/"},
	} {
		if got := cliwebui.BrowserURLForTest(tc.addr); got != tc.want {
			t.Errorf("%v: got %v, want %v", tc.addr, got, tc.want)
		}
	}
}
