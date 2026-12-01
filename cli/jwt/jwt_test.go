// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package jwt_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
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
	"cloudeng.io/webapp/webauth/jwtutil"
)

func TestJWTCreate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dir := t.TempDir()
	privPath := filepath.Join(dir, "priv.json")
	pubPath := filepath.Join(dir, "pub.json")

	cmd := jwt.New(cli.NewEnv())
	if err := cmd.Create(ctx, &jwt.CreateFlags{
		User:           "alice",
		ID:             "k1",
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
}

func TestJWTIssue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	privInfo, err := jwtutil.NewED25519KeyInfo("alice", "k1")
	if err != nil {
		t.Fatal(err)
	}

	ks := keys.NewInMemoryKeyStore()
	ks.Add(privInfo)
	issueCtx := keys.ContextWithKeyStore(ctx, ks)

	env := cli.NewEnv()
	env.Config.JWTIssuer = iduconfig.JWTIssuerConfig{
		JWTCookieSignerConfig: jwtutil.JWTCookieSignerConfig{
			JWTCookieConfig: jwtutil.JWTCookieConfig{
				Name:     "idu_auth",
				Insecure: true,
			},
			JWTSignerConfig: jwtutil.JWTSignerConfig{
				Issuer:   "idu-test",
				Audience: []string{"idu-webui"},
				Duration: time.Hour,
			},
		},
		SigningKey: keys.KeySpec{User: "alice", ID: "k1"},
	}
	env.Config.JWTIssuer.JWTCookieConfig.Duration = time.Hour

	var out syncBuffer
	issueCmd := jwt.NewForTest(env, &out)
	errCh := make(chan error, 1)
	go func() {
		errCh <- issueCmd.Issue(issueCtx, &jwt.IssueFlags{
			Address: "127.0.0.1:0",
			Subject: "alice",
			OneShot: true,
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

func waitForURL(t *testing.T, out *syncBuffer, errCh <-chan error) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if line := strings.TrimSpace(out.String()); strings.HasPrefix(line, "http://") {
			return line
		}
		select {
		case err := <-errCh:
			t.Fatalf("Issue exited early: %v", err)
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("issuer did not print URL in time; output=%q", out.String())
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
