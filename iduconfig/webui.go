// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package iduconfig

import (
	"fmt"
	"strings"

	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/webapp"
	"cloudeng.io/webapp/webassets"
	"cloudeng.io/webapp/webauth/jwtutil"
	"gopkg.in/yaml.v3"
)

// ValidateSigningAlgorithm returns an error if algorithm is not empty or one
// of the supported JWT signing algorithms (mldsa44, mldsa65, mldsa87, ed25519).
func ValidateSigningAlgorithm(algorithm string) error {
	switch strings.ToLower(strings.TrimSpace(algorithm)) {
	case "", "mldsa44", "ml-dsa-44", "mldsa65", "ml-dsa-65", "mldsa87", "ml-dsa-87", "ed25519", "eddsa":
		return nil
	default:
		return fmt.Errorf("unsupported signing algorithm %q: must be one of mldsa44, mldsa65, mldsa87, or ed25519", algorithm)
	}
}

// TLSCertConfig configures TLS certificates and policy for an HTTP server.
// When TLS is enabled and tls_policy is omitted, idu defaults tls_policy to strict.
type TLSCertConfig struct {
	webapp.TLSCertConfig `yaml:",inline"`
	SelfSigned           bool                          `yaml:"self_signed,omitempty" doc:"generate a self-signed certificate in memory on each run (or cache it in self_signed_cache if set)"`
	SelfSignedCache      string                        `yaml:"self_signed_cache,omitempty" doc:"file path to cache the self-signed certificate and private key PEM across runs"`
	SelfSignedAlgorithm  webapp.SelfSignedKeyAlgorithm `yaml:"self_signed_algorithm,omitempty" doc:"key algorithm for self-signed TLS certificates (ecdsa-p256, ecdsa-p384, ed25519, rsa-2048, rsa-4096, mldsa44, mldsa65 (default), mldsa87); independent of tls_policy"`
}

// Enabled reports whether TLS is configured via cert_file/key_file,
// self_signed, or self_signed_cache.
func (c TLSCertConfig) Enabled() bool {
	return c.SelfSigned || c.SelfSignedCache != "" || (c.CertFile != "" && c.KeyFile != "")
}

// JWTIssuerConfig configures the JWT cookie issuer used by `idu jwt create`
// and `idu jwt issue`.
type JWTIssuerConfig struct {
	jwtutil.JWTCookieSignerConfig `yaml:",inline"`
	SigningKey                    keys.KeySpec  `yaml:"jwt_signing_key" doc:"key spec (user and key_id) of the private signing key"`
	Algorithm                     string        `yaml:"jwt_algorithm,omitempty" doc:"signing algorithm for jwt create: mldsa44 (default), mldsa65, mldsa87, or ed25519"`
	Redirect                      string        `yaml:"redirect,omitempty" doc:"URL to redirect to after issuing the JWT cookie"`
	TLSCerts                      TLSCertConfig `yaml:"tls_certs,omitempty" doc:"TLS certificate and policy configuration for serving HTTPS"`
}

// Validate checks that JWTIssuerConfig is valid.
func (c JWTIssuerConfig) Validate() error {
	if c.SigningKey.ID == "" && c.SigningKey.User == "" {
		return fmt.Errorf("jwt_issuer.jwt_signing_key is required")
	}
	if err := ValidateSigningAlgorithm(c.Algorithm); err != nil {
		return fmt.Errorf("jwt_issuer.jwt_algorithm: %w", err)
	}
	if err := c.JWTCookieSignerConfig.Validate(); err != nil {
		return err
	}
	if err := c.JWTCookieConfig.Validate(); err != nil {
		return err
	}
	return validateTLSCerts("jwt_issuer.tls_certs.", c.TLSCerts)
}

// IssuerOptions returns the jwtutil.JWTIssuerOption values derived from c.
func (c JWTIssuerConfig) IssuerOptions(issueRedirect bool) []jwtutil.JWTIssuerOption {
	tokenDuration := c.JWTSignerConfig.Duration //nolint:staticcheck // explicit fallback below
	if tokenDuration <= 0 {
		tokenDuration = c.JWTCookieConfig.Duration
	}
	issuerOpts := []jwtutil.JWTIssuerOption{
		jwtutil.WithExpiration(tokenDuration),
	}
	if c.Insecure {
		issuerOpts = append(issuerOpts, jwtutil.WithInsecureCookie(c.Name, c.ScopeAndDuration))
	} else {
		issuerOpts = append(issuerOpts, jwtutil.WithSecureCookie(c.Name, c.ScopeAndDuration))
	}
	if c.Issuer != "" {
		issuerOpts = append(issuerOpts, jwtutil.WithIssuer(c.Issuer))
	}
	if len(c.Audience) > 0 {
		issuerOpts = append(issuerOpts, jwtutil.WithAudience(c.Audience...))
	}
	if c.Redirect != "" && issueRedirect {
		issuerOpts = append(issuerOpts, jwtutil.WithRedirect(c.Redirect))
	}
	if len(c.Claims) > 0 {
		claims := make(map[string]any, len(c.Claims))
		for k, v := range c.Claims {
			claims[k] = v
		}
		issuerOpts = append(issuerOpts, jwtutil.WithClaims(claims))
	}
	return issuerOpts
}

// JWTValidatorConfig configures JWT cookie verification for the web UI.
type JWTValidatorConfig struct {
	jwtutil.JWTCookieValidatorConfig `yaml:",inline"`
	VerificationKeys                 []keys.KeySpec `yaml:"jwt_verification_keys" doc:"key specs of the public keys used to verify JWTs"`
}

// Validate checks that JWTValidatorConfig is valid.
func (c JWTValidatorConfig) Validate() error {
	if len(c.VerificationKeys) == 0 {
		return fmt.Errorf("web_ui.jwt_verifier.jwt_verification_keys must contain at least one key")
	}
	return c.JWTCookieValidatorConfig.Validate()
}

// WebUIConfig configures the web UI HTTP server.
type WebUIConfig struct {
	ListenAddress   string              `yaml:"listen_address,omitempty" doc:"address to listen on for the web UI, e.g. 127.0.0.1:8080"`
	Reload          webassets.Config    `yaml:"reload,omitempty" doc:"development asset reload configuration"`
	JWTVerification *JWTValidatorConfig `yaml:"jwt_verifier,omitempty" doc:"JWT cookie verification configuration"`
	TLSCerts        TLSCertConfig       `yaml:"tls_certs,omitempty" doc:"TLS certificate and policy configuration for serving HTTPS"`
}

// Validate checks that WebUIConfig is valid.
func (c WebUIConfig) Validate() error {
	if c.JWTVerification != nil {
		if err := c.JWTVerification.Validate(); err != nil {
			return fmt.Errorf("web_ui.jwt_verifier: %w", err)
		}
	}
	return validateTLSCerts("web_ui.tls_certs.", c.TLSCerts)
}

func validateTLSCerts(prefix string, tc TLSCertConfig) error {
	if err := tc.TLSPolicy.Validate(); err != nil {
		return fmt.Errorf("%stls_policy: %w", prefix, err)
	}
	if err := tc.SelfSignedAlgorithm.Validate(); err != nil {
		return fmt.Errorf("%sself_signed_algorithm: %w", prefix, err)
	}
	if (tc.CertFile == "") != (tc.KeyFile == "") {
		return fmt.Errorf("%scert_file and key_file must both be specified", prefix)
	}
	if (tc.SelfSigned || tc.SelfSignedCache != "") && (tc.CertFile != "" || tc.KeyFile != "") {
		return fmt.Errorf("%sself_signed cannot be combined with cert_file or key_file", prefix)
	}
	return nil
}

type sectionFields struct {
	typeName string
	allowed  map[string]bool
}

var (
	jwtCookieYAMLFields    = structYAMLFields(jwtutil.JWTCookieConfig{})
	jwtIssuerYAMLFields    = structYAMLFields(JWTIssuerConfig{})
	jwtValidatorYAMLFields = structYAMLFields(JWTValidatorConfig{})
	webUIYAMLFields        = structYAMLFields(WebUIConfig{})
	webAssetsYAMLFields    = structYAMLFields(webassets.Config{})
	tlsCertYAMLFields      = structYAMLFields(TLSCertConfig{})
)

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the cookie and tls_certs sections.
func (c *JWTIssuerConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, jwtIssuerYAMLFields, "iduconfig.JWTIssuerConfig", map[string]sectionFields{
		"cookie":    {"jwtutil.JWTCookieConfig", jwtCookieYAMLFields},
		"tls_certs": {"iduconfig.TLSCertConfig", tlsCertYAMLFields},
	}); err != nil {
		return err
	}
	type raw JWTIssuerConfig
	if err := node.Decode((*raw)(c)); err != nil {
		return err
	}
	if err := ValidateSigningAlgorithm(c.Algorithm); err != nil {
		return fmt.Errorf("jwt_issuer.jwt_algorithm: %w", err)
	}
	return nil
}

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the cookie section.
func (c *JWTValidatorConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, jwtValidatorYAMLFields, "iduconfig.JWTValidatorConfig", map[string]sectionFields{
		"cookie": {"jwtutil.JWTCookieConfig", jwtCookieYAMLFields},
	}); err != nil {
		return err
	}
	type raw JWTValidatorConfig
	return node.Decode((*raw)(c))
}

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the reload and tls_certs sections; the keys of
// jwt_verifier are checked by JWTValidatorConfig.UnmarshalYAML.
func (c *WebUIConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, webUIYAMLFields, "iduconfig.WebUIConfig", map[string]sectionFields{
		"reload":    {"webassets.Config", webAssetsYAMLFields},
		"tls_certs": {"iduconfig.TLSCertConfig", tlsCertYAMLFields},
	}); err != nil {
		return err
	}
	type raw WebUIConfig
	return node.Decode((*raw)(c))
}

// validateSectionKeys checks the keys of node and any nested mappings named
// in sections.
func validateSectionKeys(node *yaml.Node, allowed map[string]bool, typeName string, sections map[string]sectionFields) error {
	if err := validateMappingKeys(node, allowed, typeName); err != nil {
		return err
	}
	for node.Kind == yaml.AliasNode && node.Alias != nil {
		node = node.Alias
	}
	if node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if sec, ok := sections[node.Content[i].Value]; ok {
			if err := validateMappingKeys(node.Content[i+1], sec.allowed, sec.typeName); err != nil {
				return err
			}
		}
	}
	return nil
}
