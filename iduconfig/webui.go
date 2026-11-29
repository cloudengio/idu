// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package iduconfig

import (
	"fmt"

	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/webapp/webassets"
	"cloudeng.io/webapp/webauth/jwtutil"
	"gopkg.in/yaml.v3"
)

// JWTIssuerConfig configures the JWT cookie issuer used by `idu jwt issue`.
type JWTIssuerConfig struct {
	jwtutil.JWTCookieSignerConfig `yaml:",inline"`
	SigningKey                    keys.KeySpec `yaml:"signing_key" doc:"key spec (user:id or id) of the private signing key"`
	Redirect                      string       `yaml:"redirect,omitempty" doc:"URL to redirect to after issuing the JWT cookie"`
}

// Validate checks that JWTIssuerConfig is valid.
func (c JWTIssuerConfig) Validate() error {
	if c.SigningKey.ID == "" && c.SigningKey.User == "" {
		return fmt.Errorf("jwt_issuer.signing_key is required")
	}
	if err := c.JWTCookieSignerConfig.Validate(); err != nil {
		return err
	}
	return c.JWTCookieConfig.Validate()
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
	VerificationKeys                 []keys.KeySpec `yaml:"verification_keys" doc:"key specs of the public keys used to verify JWTs"`
}

// Validate checks that JWTValidatorConfig is valid.
func (c JWTValidatorConfig) Validate() error {
	if len(c.VerificationKeys) == 0 {
		return fmt.Errorf("webui.jwt_verification.verification_keys must contain at least one key")
	}
	return c.JWTCookieValidatorConfig.Validate()
}

// WebUIConfig configures the web UI HTTP server.
type WebUIConfig struct {
	ListenAddress   string              `yaml:"listen_address,omitempty" doc:"address to listen on for the web UI, e.g. 127.0.0.1:8080"`
	Reload          webassets.Config    `yaml:"reload,omitempty" doc:"development asset reload configuration"`
	JWTVerification *JWTValidatorConfig `yaml:"jwt_verification,omitempty" doc:"JWT cookie verification configuration"`
}

// Validate checks that WebUIConfig is valid.
func (c WebUIConfig) Validate() error {
	if c.JWTVerification != nil {
		if err := c.JWTVerification.Validate(); err != nil {
			return fmt.Errorf("webui.jwt_verification: %w", err)
		}
	}
	return nil
}

var (
	jwtCookieYAMLFields    = structYAMLFields(jwtutil.JWTCookieConfig{})
	jwtIssuerYAMLFields    = structYAMLFields(JWTIssuerConfig{})
	jwtValidatorYAMLFields = structYAMLFields(JWTValidatorConfig{})
	webUIYAMLFields        = structYAMLFields(WebUIConfig{})
	webAssetsYAMLFields    = structYAMLFields(webassets.Config{})
)

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the cookie section.
func (c *JWTIssuerConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, jwtIssuerYAMLFields, "iduconfig.JWTIssuerConfig",
		"cookie", jwtCookieYAMLFields, "jwtutil.JWTCookieConfig"); err != nil {
		return err
	}
	type raw JWTIssuerConfig
	return node.Decode((*raw)(c))
}

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the cookie section.
func (c *JWTValidatorConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, jwtValidatorYAMLFields, "iduconfig.JWTValidatorConfig",
		"cookie", jwtCookieYAMLFields, "jwtutil.JWTCookieConfig"); err != nil {
		return err
	}
	type raw JWTValidatorConfig
	return node.Decode((*raw)(c))
}

// UnmarshalYAML implements yaml.Unmarshaler, rejecting unknown keys,
// including those of the reload section; the keys of jwt_verification
// are checked by JWTValidatorConfig.UnmarshalYAML.
func (c *WebUIConfig) UnmarshalYAML(node *yaml.Node) error {
	if err := validateSectionKeys(node, webUIYAMLFields, "iduconfig.WebUIConfig",
		"reload", webAssetsYAMLFields, "webassets.Config"); err != nil {
		return err
	}
	type raw WebUIConfig
	return node.Decode((*raw)(c))
}

// validateSectionKeys checks the keys of node, and those of its nested
// mapping called section, if any.
func validateSectionKeys(node *yaml.Node, allowed map[string]bool, typeName, section string, sectionAllowed map[string]bool, sectionType string) error {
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
		if node.Content[i].Value == section {
			return validateMappingKeys(node.Content[i+1], sectionAllowed, sectionType)
		}
	}
	return nil
}
