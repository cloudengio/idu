// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package cli

import (
	"cmp"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/file"
	"cloudeng.io/file/localfs"
	"cloudeng.io/webapp"
)

// TLSCertFlags are the CLI flags for configuring TLS certificates and policy
// in idu, defaulting tls-policy to strict.
type TLSCertFlags struct {
	CertFile            string                        `subcmd:"tls-cert,,tls certificate file"`
	KeyFile             string                        `subcmd:"tls-key,,tls private key file"`
	TLSPolicy           webapp.TLSPolicy              `subcmd:"tls-policy,strict,'tls policy, one of transitional or strict, strict requires post-quantum or P-384 key exchange'"`
	SelfSignedTLS       bool                          `subcmd:"tls-self-signed,false,serve HTTPS using a self-signed certificate"`
	SelfSignedAlgorithm webapp.SelfSignedKeyAlgorithm `subcmd:"tls-self-signed-algorithm,,'key algorithm for self-signed TLS certificates (ecdsa-p256, ecdsa-p384, ed25519, rsa-2048, rsa-4096, mldsa44, mldsa65, mldsa87; defaults to mldsa65)'"`
}

// MergeTLSCertConfig returns cfg with non-empty fields from flags applied.
// Because TLSCertFlags defaults TLSPolicy to strict, transitional in flags
// overrides cfg and strict/empty in flags fills an unset policy in cfg. If
// flags.SelfSignedTLS is true, cfg.SelfSigned is enabled.
func MergeTLSCertConfig(cfg iduconfig.TLSCertConfig, flags TLSCertFlags) iduconfig.TLSCertConfig {
	if flags.CertFile != "" {
		cfg.CertFile = flags.CertFile
	}
	if flags.KeyFile != "" {
		cfg.KeyFile = flags.KeyFile
	}
	if flags.TLSPolicy == webapp.TLSPolicyTransitional || cfg.TLSPolicy == "" {
		cfg.TLSPolicy = flags.TLSPolicy
	}
	if flags.SelfSignedTLS {
		cfg.SelfSigned = true
	}
	if flags.SelfSignedAlgorithm != "" {
		cfg.SelfSignedAlgorithm = flags.SelfSignedAlgorithm
	}
	return cfg
}

// NewServerTLSConfig builds a server *tls.Config from cfg using either
// cert_file/key_file or, when cfg.SelfSigned or cfg.SelfSignedCache is set,
// webapp.TLSConfigUsingSelfSignedCert (defaulting SelfSignedAlgorithm to
// webapp.SelfSignedKeyMLDSA65). The self-signed certificate is cached, when
// cfg.SelfSignedCache is set, in the file.ReadWriteFileFS stored in ctx via
// file.ContextWithReadWriteFileFS, or in localfs.New(localfs.WithFileLocking())
// if there is none. If cfg.TLSPolicy is empty, it defaults to
// webapp.TLSPolicyStrict. It installs webapp.LogNonStrictClients and returns
// (nil, nil) when neither cert/key files nor self-signed TLS are configured.
func NewServerTLSConfig(ctx context.Context, cfg iduconfig.TLSCertConfig, hosts ...string) (*tls.Config, error) {
	if cfg.TLSPolicy == "" {
		cfg.TLSPolicy = webapp.TLSPolicyStrict
	}
	if err := cfg.TLSPolicy.Validate(); err != nil {
		return nil, err
	}
	hasFiles := cfg.CertFile != "" || cfg.KeyFile != ""
	useSelfSigned := cfg.SelfSigned || cfg.SelfSignedCache != ""
	if useSelfSigned && hasFiles {
		return nil, fmt.Errorf("cannot specify both self-signed TLS and TLS certificate/key files")
	}
	var tlsCfg *tls.Config
	var err error
	switch {
	case hasFiles:
		tlsCfg, err = cfg.TLSConfig()
		if err != nil {
			return nil, err
		}
	case useSelfSigned:
		alg := cmp.Or(cfg.SelfSignedAlgorithm, webapp.SelfSignedKeyMLDSA65)
		store, ok := file.ReadWriteFileFSFromContext(ctx)
		if !ok || store == nil {
			store = localfs.New(localfs.WithFileLocking())
		}
		tlsCfg, err = webapp.TLSConfigUsingSelfSignedCert(ctx, store,
			cfg.SelfSignedCache,
			webapp.WithSelfSignedHosts(hosts...),
			webapp.WithSelfSignedOrganizations("idu"),
			webapp.WithSelfSignedKeyAlgorithm(alg),
			webapp.WithSelfSignedTLSPolicy(cfg.TLSPolicy),
		)
		if err != nil {
			return nil, err
		}
	default:
		return nil, nil
	}
	webapp.LogNonStrictClients(ctx, tlsCfg)
	return tlsCfg, nil
}

// LoopbackURL formats addr as an http or https base URL ending in "/",
// replacing an empty or unspecified host (0.0.0.0 or ::) with 127.0.0.1 or ::1.
func LoopbackURL(addr string, tlsEnabled bool) string {
	scheme := "http"
	if tlsEnabled {
		scheme = "https"
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return scheme + "://" + addr + "/"
	}
	if host == "" {
		host = "127.0.0.1"
	} else if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		if ip.To4() != nil {
			host = "127.0.0.1"
		} else {
			host = "::1"
		}
	}
	return scheme + "://" + net.JoinHostPort(host, port) + "/"
}

// ServeHTTPOrTLS runs srv on ln until ctx is canceled, using TLS when
// srv.TLSConfig is non-nil.
func ServeHTTPOrTLS(ctx context.Context, ln net.Listener, srv *http.Server, grace time.Duration) error {
	// Set BaseContext here using a dedicated binding so webapp.ServeWithShutdown
	// does not capture a reassigned ctx variable in its default BaseContext closure.
	if srv.BaseContext == nil {
		baseCtx := ctx
		srv.BaseContext = func(net.Listener) context.Context { return baseCtx }
	}
	if srv.TLSConfig != nil {
		return webapp.ServeTLSWithShutdown(ctx, ln, srv, grace)
	}
	return webapp.ServeWithShutdown(ctx, ln, srv, grace)
}
