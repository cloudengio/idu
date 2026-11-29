// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package iduconfig_test

import (
	"strings"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
)

const webUIConfig = `
filesystems:
  - root: /
    database: /tmp/db
webui:
  listen_address: 127.0.0.1:9000
  reload:
    reload_enable: true
  jwt_verification:
    cookie:
      name: idu_auth
      duration: 1h
    jwt_issuer: idu
    jwt_audience: [idu-webui]
    verification_keys:
      - user: alice
        key_id: k1
jwt_issuer:
  cookie:
    name: idu_auth
    duration: 1h
  jwt_issuer: idu
  jwt_audience: [idu-webui]
  signing_key:
    user: alice
    key_id: k1
`

func TestWebUIConfig(t *testing.T) {
	cfg, err := iduconfig.ParseConfig([]byte(webUIConfig))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := cfg.WebUI.ListenAddress, "127.0.0.1:9000"; got != want {
		t.Errorf("got %v, want %v", got, want)
	}
	if !cfg.WebUI.Reload.ReloadEnable {
		t.Errorf("reload_enable not set")
	}
	jv := cfg.WebUI.JWTVerification
	if jv == nil || jv.Name != "idu_auth" || jv.Duration != time.Hour || len(jv.VerificationKeys) != 1 || jv.VerificationKeys[0].ID != "k1" {
		t.Errorf("unexpected jwt_verification: %+v", jv)
	}
	ji := cfg.JWTIssuer
	if ji.Name != "idu_auth" || ji.Issuer != "idu" || ji.SigningKey.User != "alice" {
		t.Errorf("unexpected jwt_issuer: %+v", ji)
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
		{"verification_keys:", "verification_kyes:", "verification_kyes not found in type iduconfig.JWTValidatorConfig"},
		{"    cookie:\n      name:", "    cookie:\n      nam:", "nam not found in type jwtutil.JWTCookieConfig"},
		{"signing_key:", "signing-key:", "signing-key not found in type iduconfig.JWTIssuerConfig"},
		{"  cookie:\n    name: idu_auth\n    duration: 1h\n  jwt_issuer", "  cookie:\n    name: idu_auth\n    durration: 1h\n  jwt_issuer", "durration not found in type jwtutil.JWTCookieConfig"},
	} {
		spec := strings.Replace(webUIConfig, tc.from, tc.to, 1)
		if spec == webUIConfig {
			t.Fatalf("%q not found in the config", tc.from)
		}
		if _, err := iduconfig.ParseConfig([]byte(spec)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: got %v, want an error containing %q", tc.to, err, tc.want)
		}
	}

	// A jwt_verification section without keys is reported when the
	// configuration is validated.
	spec := strings.Replace(webUIConfig, "    verification_keys:\n      - user: alice\n        key_id: k1\n", "", 1)
	if _, err := iduconfig.ParseConfig([]byte(spec)); err == nil || !strings.Contains(err.Error(), "verification_keys") {
		t.Errorf("unexpected error: %v", err)
	}
}
