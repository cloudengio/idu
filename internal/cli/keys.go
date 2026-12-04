// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/cmdutil/keys/keyscmd"
	"cloudeng.io/file"
	"cloudeng.io/file/localfs"
	"gopkg.in/yaml.v3"
)

// LoadKeyFiles reads each non-empty entry into the InMemoryKeyStore in ctx.
// Each entry may be an inline keys.Info/keystore JSON or YAML document, or a
// comma-separated list of paths to files containing a single keys.Info
// (JSON or YAML, as written by `idu jwt create`) or a keystore document
// (YAML or JSON).
func LoadKeyFiles(ctx context.Context, paths ...string) error {
	ks, ok := keys.KeyStoreFromContext(ctx)
	if !ok || ks == nil {
		return fmt.Errorf("no key store in context")
	}
	lfs := localfs.New()
	for _, raw := range paths {
		if looksLikeInlineKey(raw) {
			if err := parseKeyFile(ks, "config", []byte(raw)); err != nil {
				return err
			}
			continue
		}
		for p := range strings.SplitSeq(raw, ",") {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			if err := loadSingleKeyFile(ctx, ks, lfs, p); err != nil {
				return err
			}
		}
	}
	return nil
}

func looksLikeInlineKey(s string) bool {
	trimmed := strings.TrimSpace(s)
	return strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") || strings.Contains(trimmed, "\n")
}

func loadSingleKeyFile(ctx context.Context, ks *keys.InMemoryKeyStore, lfs file.ReadFileFS, path string) error {
	var data []byte
	var err error
	if keyscmd.IsStdoutStdin(path) {
		data, err = io.ReadAll(os.Stdin)
	} else {
		data, err = lfs.ReadFileCtx(ctx, path)
	}
	if err != nil {
		return fmt.Errorf("failed to read key file %q: %w", path, err)
	}
	return parseKeyFile(ks, path, data)
}

// parseKeyFile adds the key, or keys, in data to ks. data may be a single
// keys.Info or a keystore, in either JSON or YAML; the error for a file
// that is none of these explains why each format was rejected.
func parseKeyFile(ks *keys.InMemoryKeyStore, path string, data []byte) error {
	var errs []error
	for _, format := range []struct {
		name      string
		unmarshal func([]byte, any) error
	}{
		{"keys.Info JSON", json.Unmarshal},
		{"keys.Info YAML", yaml.Unmarshal},
	} {
		var ki keys.Info
		err := format.unmarshal(data, &ki)
		if err == nil && (ki.ID != "" || ki.User != "") {
			ks.Add(ki)
			return nil
		}
		if err == nil {
			err = errors.New("no user or id")
		}
		errs = append(errs, fmt.Errorf("%v: %w", format.name, err))
	}
	err := ks.UnmarshalJSON(data)
	if err == nil {
		return nil
	}
	errs = append(errs, fmt.Errorf("keystore JSON: %w", err))
	if err = yaml.Unmarshal(data, ks); err == nil {
		return nil
	}
	errs = append(errs, fmt.Errorf("keystore YAML: %w", err))
	return fmt.Errorf("failed to load key file %q as keys.Info or keystore JSON/YAML: %w", path, errors.Join(errs...))
}
