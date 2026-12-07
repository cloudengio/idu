// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package cli_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/file"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/devtest"
)

func TestMergeTLSCertConfig(t *testing.T) {
	cfg := iduconfig.TLSCertConfig{
		TLSCertConfig: webapp.TLSCertConfig{CertFile: "a.crt", KeyFile: "a.key", TLSPolicy: webapp.TLSPolicyTransitional},
	}
	flags := cli.TLSCertFlags{TLSPolicy: webapp.TLSPolicyStrict}
	merged := cli.MergeTLSCertConfig(cfg, flags)
	if merged.CertFile != "a.crt" || merged.KeyFile != "a.key" || merged.TLSPolicy != webapp.TLSPolicyTransitional || merged.SelfSigned {
		t.Fatalf("unexpected merged config preserving transitional: %+v", merged)
	}

	flags = cli.TLSCertFlags{CertFile: "b.crt", KeyFile: "b.key", TLSPolicy: webapp.TLSPolicyTransitional, SelfSignedTLS: true}
	merged = cli.MergeTLSCertConfig(iduconfig.TLSCertConfig{
		TLSCertConfig: webapp.TLSCertConfig{TLSPolicy: webapp.TLSPolicyStrict},
	}, flags)
	if merged.CertFile != "b.crt" || merged.KeyFile != "b.key" || merged.TLSPolicy != webapp.TLSPolicyTransitional || !merged.SelfSigned {
		t.Fatalf("unexpected merged config with flag overrides: %+v", merged)
	}
}

func TestNewServerTLSConfig(t *testing.T) {
	ctx := context.Background()

	if cfg, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{}); err != nil || cfg != nil {
		t.Fatalf("unconfigured NewServerTLSConfig = (%v, %v), want (nil, nil)", cfg, err)
	}

	if _, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{
		TLSCertConfig: webapp.TLSCertConfig{CertFile: "c", KeyFile: "k"},
		SelfSigned:    true,
	}); err == nil || !strings.Contains(err.Error(), "both") {
		t.Fatalf("expected error for selfSigned + files, got %v", err)
	}

	testSelfSignedMLDSAStrict(ctx, t)
	testSelfSignedCache(ctx, t)
	testCertFileTLS(ctx, t)
}

func testSelfSignedMLDSAStrict(ctx context.Context, t *testing.T) {
	t.Helper()
	// Empty TLSPolicy defaults to strict in NewServerTLSConfig.
	tlsCfg, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{
		SelfSigned: true,
	}, "127.0.0.1:8443")
	if err != nil {
		t.Fatalf("NewServerTLSConfig self-signed: %v", err)
	}
	leaf, err := x509.ParseCertificate(tlsCfg.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if leaf.SignatureAlgorithm != x509.MLDSA65 {
		t.Fatalf("signature algorithm = %v, want %v", leaf.SignatureAlgorithm, x509.MLDSA65)
	}

	rootPool := x509.NewCertPool()
	rootPool.AddCert(leaf)

	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	srv := &http.Server{
		Handler:           http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: time.Second,
	}
	errCh := make(chan error, 1)
	go func() { errCh <- cli.ServeHTTPOrTLS(serveCtx, ln, srv, time.Second) }()

	// Classical X25519 only must be rejected under strict policy.
	classicalClient := &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:          rootPool,
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.X25519},
			},
		},
	}
	if resp, err := classicalClient.Get("https://" + ln.Addr().String()); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("expected strict TLS policy to reject classical X25519 client")
	}

	// Post-quantum X25519MLKEM768 succeeds and negotiates ML-DSA-65.
	pqClient := &http.Client{
		Transport: &http.Transport{
			DisableKeepAlives: true,
			TLSClientConfig: &tls.Config{
				RootCAs:          rootPool,
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
			},
		},
	}
	resp, err := pqClient.Get("https://" + ln.Addr().String())
	if err != nil {
		t.Fatalf("PQ HTTPS GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "ok" {
		t.Fatalf("got body %q, want ok", body)
	}
	if resp.TLS.CurveID != tls.X25519MLKEM768 {
		t.Errorf("negotiated curve = %v, want %v", resp.TLS.CurveID, tls.X25519MLKEM768)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("ServeHTTPOrTLS: %v", err)
	}
}

func testCertFileTLS(ctx context.Context, t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	certFile := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := devtest.NewSelfSignedCert(certFile, keyFile); err != nil {
		t.Fatal(err)
	}
	fileCfg, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{
		TLSCertConfig: webapp.TLSCertConfig{CertFile: certFile, KeyFile: keyFile},
	})
	if err != nil {
		t.Fatalf("NewServerTLSConfig files: %v", err)
	}
	if fileCfg == nil || len(fileCfg.Certificates) != 1 {
		t.Fatalf("unexpected file TLS config: %+v", fileCfg)
	}
}

func testSelfSignedCache(ctx context.Context, t *testing.T) {
	t.Helper()
	cacheFile := filepath.Join(t.TempDir(), "sub", "self-signed.pem")
	cfg := iduconfig.TLSCertConfig{SelfSignedCache: cacheFile}

	first, err := cli.NewServerTLSConfig(ctx, cfg, "127.0.0.1:8443")
	if err != nil {
		t.Fatalf("first NewServerTLSConfig: %v", err)
	}
	second, err := cli.NewServerTLSConfig(ctx, cfg, "127.0.0.1:8443")
	if err != nil {
		t.Fatalf("second NewServerTLSConfig: %v", err)
	}
	if !bytes.Equal(first.Certificates[0].Certificate[0], second.Certificates[0].Certificate[0]) {
		t.Fatalf("expected cached cert to be reused without regeneration")
	}

	testSelfSignedCacheSANExpansion(ctx, t, cfg, first.Certificates[0].Certificate[0])
	testSelfSignedCacheInvalidation(ctx, t, cfg, cacheFile)
}

func testSelfSignedCacheSANExpansion(ctx context.Context, t *testing.T, cfg iduconfig.TLSCertConfig, prevDER []byte) {
	t.Helper()
	expanded, err := cli.NewServerTLSConfig(ctx, cfg, "idu.local")
	if err != nil {
		t.Fatalf("NewServerTLSConfig with new host: %v", err)
	}
	if bytes.Equal(prevDER, expanded.Certificates[0].Certificate[0]) {
		t.Fatalf("expected regeneration when extra host is not in cached SANs")
	}
	expandedLeaf, err := x509.ParseCertificate(expanded.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := expandedLeaf.VerifyHostname("idu.local"); err != nil {
		t.Fatalf("regenerated cert missing idu.local SAN: %v", err)
	}

	// Selecting ECDSA P-256 or RSA-2048 regenerates with that algorithm independently of tls_policy.
	ecdsaCfg, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{
		TLSCertConfig:       webapp.TLSCertConfig{TLSPolicy: webapp.TLSPolicyStrict},
		SelfSignedCache:     cfg.SelfSignedCache,
		SelfSignedAlgorithm: "ecdsa-p256",
	}, "idu.local")
	if err != nil {
		t.Fatalf("NewServerTLSConfig ecdsa-p256: %v", err)
	}
	ecdsaLeaf, err := x509.ParseCertificate(ecdsaCfg.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if ecdsaLeaf.SignatureAlgorithm != x509.ECDSAWithSHA256 {
		t.Fatalf("ecdsa-p256 signature algorithm = %v, want %v", ecdsaLeaf.SignatureAlgorithm, x509.ECDSAWithSHA256)
	}

	rsaCfg, err := cli.NewServerTLSConfig(ctx, iduconfig.TLSCertConfig{
		TLSCertConfig:       webapp.TLSCertConfig{TLSPolicy: webapp.TLSPolicyTransitional},
		SelfSignedCache:     cfg.SelfSignedCache,
		SelfSignedAlgorithm: "rsa-2048",
	}, "idu.local")
	if err != nil {
		t.Fatalf("NewServerTLSConfig rsa-2048: %v", err)
	}
	rsaLeaf, err := x509.ParseCertificate(rsaCfg.Certificates[0].Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if rsaLeaf.SignatureAlgorithm != x509.SHA256WithRSA {
		t.Fatalf("rsa-2048 signature algorithm = %v, want %v", rsaLeaf.SignatureAlgorithm, x509.SHA256WithRSA)
	}
}

func testSelfSignedCacheInvalidation(ctx context.Context, t *testing.T, cfg iduconfig.TLSCertConfig, cacheFile string) {
	t.Helper()
	// Corrupt or unrecognized existing cache files must not be silently overwritten.
	if err := os.WriteFile(cacheFile, []byte("not a pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.NewServerTLSConfig(ctx, cfg); err == nil || !strings.Contains(err.Error(), "refusing to replace") {
		t.Fatalf("expected refusing to replace error after corruption, got %v", err)
	}

	// A CA certificate in cacheFile must also not be overwritten.
	writeTestSelfSignedCertPEM(t, cacheFile, 7*24*time.Hour, true)
	if _, err := cli.NewServerTLSConfig(ctx, cfg); err == nil || !strings.Contains(err.Error(), "refusing to replace") {
		t.Fatalf("expected refusing to replace error for CA cert, got %v", err)
	}

	// Near-expiry non-CA cached cert (<24h remaining) triggers regeneration.
	writeTestSelfSignedCertPEM(t, cacheFile, time.Hour, false)
	shortPEM, err := os.ReadFile(cacheFile)
	if err != nil {
		t.Fatal(err)
	}
	refreshed, err := cli.NewServerTLSConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("NewServerTLSConfig near expiry: %v", err)
	}
	newPEM, err := os.ReadFile(cacheFile)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(shortPEM, newPEM) || len(refreshed.Certificates) != 1 {
		t.Fatalf("expected near-expiry cached cert to be regenerated")
	}
}

func writeTestSelfSignedCertPEM(t *testing.T, path string, ttl time.Duration, isCA bool) {
	t.Helper()
	priv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	keyUsage := x509.KeyUsageDigitalSignature
	if isCA {
		keyUsage |= x509.KeyUsageCertSign
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(ttl),
		KeyUsage:              keyUsage,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  isCA,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, priv.Public(), priv)
	if err != nil {
		t.Fatal(err)
	}
	privBytes, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	_ = pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: der})
	_ = pem.Encode(&buf, &pem.Block{Type: "PRIVATE KEY", Bytes: privBytes})
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

// memFS is an in-memory file.ReadWriteFileFS.
type memFS struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (m *memFS) ReadFile(name string) ([]byte, error) {
	return m.ReadFileCtx(context.Background(), name)
}

func (m *memFS) ReadFileCtx(_ context.Context, name string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.files[name]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return bytes.Clone(data), nil
}

func (m *memFS) WriteFile(name string, data []byte, perm fs.FileMode) error {
	return m.WriteFileCtx(context.Background(), name, data, perm)
}

func (m *memFS) WriteFileCtx(_ context.Context, name string, data []byte, _ fs.FileMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[name] = bytes.Clone(data)
	return nil
}

// TestSelfSignedCacheFromContext verifies that the self-signed certificate
// is cached in the file.ReadWriteFileFS in the context, if any.
func TestSelfSignedCacheFromContext(t *testing.T) {
	store := &memFS{files: map[string][]byte{}}
	ctx := file.ContextWithReadWriteFileFS(context.Background(), store)
	cacheFile := filepath.Join(t.TempDir(), "self-signed.pem")
	cfg := iduconfig.TLSCertConfig{SelfSignedCache: cacheFile}

	first, err := cli.NewServerTLSConfig(ctx, cfg, "127.0.0.1:8443")
	if err != nil {
		t.Fatal(err)
	}
	cached, err := store.ReadFileCtx(ctx, cacheFile)
	if err != nil || !bytes.Contains(cached, []byte("BEGIN CERTIFICATE")) {
		t.Fatalf("certificate not cached in the context's store: %v", err)
	}
	if _, err := os.Stat(cacheFile); !os.IsNotExist(err) {
		t.Errorf("certificate unexpectedly written to the local filesystem: %v", err)
	}
	second, err := cli.NewServerTLSConfig(ctx, cfg, "127.0.0.1:8443")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Certificates[0].Certificate[0], second.Certificates[0].Certificate[0]) {
		t.Errorf("expected the cached certificate to be reused")
	}
}
