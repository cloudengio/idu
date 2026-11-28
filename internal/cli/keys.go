// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package cli

import (
	"context"
	"fmt"
	"strings"

	"cloudeng.io/cmdutil/keys"
	"cloudeng.io/cmdutil/keys/keyscmd"
	"cloudeng.io/file"
	"cloudeng.io/file/localfs"
)

// LoadKeyFiles reads each non-empty path (supporting comma-separated entries)
// into the InMemoryKeyStore in ctx. Each file may contain either a single
// keys.Info (JSON or YAML, as written by `idu jwt create`) or a keystore
// document (YAML or JSON).
func LoadKeyFiles(ctx context.Context, paths ...string) error {
	ks, ok := keys.KeyStoreFromContext(ctx)
	if !ok || ks == nil {
		return fmt.Errorf("no key store in context")
	}
	lfs := localfs.New()
	for _, raw := range paths {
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

func loadSingleKeyFile(ctx context.Context, ks *keys.InMemoryKeyStore, lfs file.ReadFileFS, path string) error {
	if ki, err := keyscmd.ReadKeyInfoFromLocalJSON(ctx, path); err == nil && (ki.ID != "" || ki.User != "") {
		ks.Add(ki)
		return nil
	}
	if ki, err := keyscmd.ReadKeyInfoFromLocalYAML(ctx, path); err == nil && (ki.ID != "" || ki.User != "") {
		ks.Add(ki)
		return nil
	}
	if err := ks.ReadYAML(ctx, lfs, path); err == nil {
		return nil
	}
	if err := ks.ReadJSON(ctx, lfs, path); err == nil {
		return nil
	}
	return fmt.Errorf("failed to load key file %q as keys.Info or keystore JSON/YAML", path)
}
