// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package iduconfig_test

import (
	"strings"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/webapp"
)

const webUIConfig = `
filesystems:
  - root: /
    database: /tmp/db
web_ui:
  listen_address: 127.0.0.1:9000
  reload:
    reload_enable: true
  tls_certs:
    cert_file: /tmp/webui.crt
    key_file: /tmp/webui.key
    tls_policy: strict
  jwt_verifier:
    cookie:
      name: idu_auth
      duration: 1h
    jwt_issuer: idu
    jwt_audience: [idu-webui]
    jwt_verification_keys:
      - user: alice
        key_id: k1
jwt_issuer:
  cookie:
    name: idu_auth
    duration: 1h
  jwt_issuer: idu
  jwt_audience: [idu-webui]
  jwt_signing_key:
    user: alice
    key_id: k1
  jwt_algorithm: mldsa87
  tls_certs:
    cert_file: /tmp/jwt.crt
    key_file: /tmp/jwt.key
    tls_policy: transitional
`

func TestWebUIConfig(t *testing.T) {
	cfg, err := iduconfig.ParseConfig([]byte(webUIConfig))
	if err != nil {
		t.Fatal(err)
	}
	assertWebUIConfig(t, cfg.WebUI)
	assertJWTIssuerConfig(t, cfg.JWTIssuer)
}

func assertWebUIConfig(t *testing.T, w iduconfig.WebUIConfig) {
	t.Helper()
	if got, want := w.ListenAddress, "127.0.0.1:9000"; got != want {
		t.Errorf("got %v, want %v", got, want)
	}
	if !w.Reload.ReloadEnable {
		t.Errorf("reload_enable not set")
	}
	wantCerts := iduconfig.TLSCertConfig{
		TLSCertConfig: webapp.TLSCertConfig{CertFile: "/tmp/webui.crt", KeyFile: "/tmp/webui.key", TLSPolicy: webapp.TLSPolicyStrict},
	}
	if w.TLSCerts != wantCerts {
		t.Errorf("unexpected webui tls_certs: got %+v, want %+v", w.TLSCerts, wantCerts)
	}
	if !w.TLSCerts.Enabled() {
		t.Errorf("expected webui tls_certs.Enabled() to be true")
	}
	if err := w.Validate(); err != nil {
		t.Errorf("unexpected webui error: %v", err)
	}
	jv := w.JWTVerification
	if jv == nil {
		t.Fatalf("expected jwt_verifier to be set")
	}
	if jv.Name != "idu_auth" || jv.Duration != time.Hour {
		t.Errorf("unexpected jwt_verifier cookie: %+v", jv)
	}
	if len(jv.VerificationKeys) != 1 || jv.VerificationKeys[0].ID != "k1" {
		t.Errorf("unexpected jwt_verifier keys: %+v", jv.VerificationKeys)
	}
}

func assertJWTIssuerConfig(t *testing.T, ji *iduconfig.JWTIssuerConfig) {
	t.Helper()
	if ji == nil {
		t.Fatalf("expected jwt_issuer to be set")
	}
	if ji.Name != "idu_auth" || ji.Issuer != "idu" || ji.SigningKey.User != "alice" || ji.Algorithm != "mldsa87" {
		t.Errorf("unexpected jwt_issuer: %+v", ji)
	}
	if ji.TLSCerts.TLSPolicy != webapp.TLSPolicyTransitional {
		t.Errorf("unexpected jwt_issuer tls_policy: %v", ji.TLSCerts.TLSPolicy)
	}
	if err := ji.Validate(); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestWebUIConfigErrors(t *testing.T) {
	for _, tc := range []struct {
		from, to, want string
	}{
		{"listen_address:", "listen_addr:", "listen_addr not found in type iduconfig.WebUIConfig"},
		{"reload_enable:", "reload_enabled:", "reload_enabled not found in type webassets.Config"},
		{"    cert_file: /tmp/webui.crt", "    cert_path: /tmp/webui.crt", "cert_path not found in type iduconfig.TLSCertConfig"},
		{"    cert_file: /tmp/jwt.crt", "    cert_path: /tmp/jwt.crt", "cert_path not found in type iduconfig.TLSCertConfig"},
		{"jwt_verification_keys:", "verification_kyes:", "verification_kyes not found in type iduconfig.JWTValidatorConfig"},
		{"    cookie:\n      name:", "    cookie:\n      nam:", "nam not found in type jwtutil.JWTCookieConfig"},
		{"jwt_signing_key:", "signing-key:", "signing-key not found in type iduconfig.JWTIssuerConfig"},
		{"  jwt_algorithm: mldsa87", "  jwt_algorithm: rsa", "unsupported signing algorithm"},
		{"  cookie:\n    name: idu_auth\n    duration: 1h\n  jwt_issuer", "  cookie:\n    name: idu_auth\n    durration: 1h\n  jwt_issuer", "durration not found in type jwtutil.JWTCookieConfig"},
		{"    tls_policy: strict", "    tls_policy: bogus", "unknown TLS policy"},
		{"    tls_policy: transitional", "    tls_policy: bogus", "unknown TLS policy"},
	} {
		spec := strings.Replace(webUIConfig, tc.from, tc.to, 1)
		if spec == webUIConfig {
			t.Fatalf("%q not found in the config", tc.from)
		}
		if _, err := iduconfig.ParseConfig([]byte(spec)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: got %v, want an error containing %q", tc.to, err, tc.want)
		}
	}

	// Missing key_file when cert_file is set is rejected.
	spec := strings.Replace(webUIConfig, "    key_file: /tmp/webui.key\n", "", 1)
	if _, err := iduconfig.ParseConfig([]byte(spec)); err == nil || !strings.Contains(err.Error(), "cert_file and key_file") {
		t.Errorf("unexpected error: %v", err)
	}

	// A jwt_verifier section without keys is reported when the
	// configuration is validated.
	spec = strings.Replace(webUIConfig, "    jwt_verification_keys:\n      - user: alice\n        key_id: k1\n", "", 1)
	if _, err := iduconfig.ParseConfig([]byte(spec)); err == nil || !strings.Contains(err.Error(), "jwt_verification_keys") {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestWebUISelfSignedTLSConfig(t *testing.T) {
	// Self-signed TLS in config parses cleanly and cannot be combined with cert_file/key_file.
	selfSignedSpec := strings.Replace(webUIConfig, "    cert_file: /tmp/webui.crt\n    key_file: /tmp/webui.key\n", "    self_signed: true\n", 1)
	parsed, err := iduconfig.ParseConfig([]byte(selfSignedSpec))
	if err != nil {
		t.Fatalf("unexpected self_signed config error: %v", err)
	}
	if !parsed.WebUI.TLSCerts.SelfSigned || !parsed.WebUI.TLSCerts.Enabled() {
		t.Fatalf("expected web_ui.tls_certs.self_signed to be enabled: %+v", parsed.WebUI.TLSCerts)
	}
	// When tls_policy is omitted under an enabled tls_certs block, it defaults to strict.
	defaultPolicySpec := strings.Replace(selfSignedSpec, "    tls_policy: strict\n", "", 1)
	parsedDefault, err := iduconfig.ParseConfig([]byte(defaultPolicySpec))
	if err != nil {
		t.Fatalf("unexpected error with default tls_policy: %v", err)
	}
	if got := parsedDefault.WebUI.TLSCerts.TLSPolicy; got != webapp.TLSPolicyStrict {
		t.Fatalf("default web_ui.tls_certs.tls_policy = %q, want %q", got, webapp.TLSPolicyStrict)
	}
	cacheSpec := strings.Replace(webUIConfig, "    cert_file: /tmp/webui.crt\n    key_file: /tmp/webui.key\n    tls_policy: strict\n", "    self_signed_cache: /tmp/webui-self.pem\n", 1)
	parsedCache, err := iduconfig.ParseConfig([]byte(cacheSpec))
	if err != nil {
		t.Fatalf("unexpected self_signed_cache config error: %v", err)
	}
	if parsedCache.WebUI.TLSCerts.SelfSignedCache != "/tmp/webui-self.pem" || !parsedCache.WebUI.TLSCerts.Enabled() || parsedCache.WebUI.TLSCerts.TLSPolicy != webapp.TLSPolicyStrict {
		t.Fatalf("unexpected parsed self_signed_cache config: %+v", parsedCache.WebUI.TLSCerts)
	}
	badAlgSpec := strings.Replace(selfSignedSpec, "    tls_policy: strict\n", "    self_signed_algorithm: bad-alg\n", 1)
	if _, err := iduconfig.ParseConfig([]byte(badAlgSpec)); err == nil || !strings.Contains(err.Error(), "unknown self-signed certificate key algorithm") {
		t.Fatalf("expected error for invalid self_signed_algorithm, got %v", err)
	}
	bothSpec := strings.Replace(webUIConfig, "    tls_policy: strict\n", "    self_signed: true\n    tls_policy: strict\n", 1)
	if _, err := iduconfig.ParseConfig([]byte(bothSpec)); err == nil || !strings.Contains(err.Error(), "self_signed cannot be combined") {
		t.Fatalf("expected error combining self_signed and cert_file/key_file, got %v", err)
	}
}
