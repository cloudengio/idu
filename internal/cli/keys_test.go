// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package cli_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmdutil/keys"
)

func TestLoadKeyFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, contents string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	infoJSON := write("info.json", `{"user":"alice","key_id":"k1","token":"t1"}`)
	infoYAML := write("info.yaml", "user: bob\nkey_id: k2\ntoken: t2\n")
	storeYAML := write("store.yaml", "- user: carol\n  key_id: k3\n  token: t3\n- user: dave\n  key_id: k4\n  token: t4\n")
	garbage := write("garbage.txt", "not a key")

	ks := keys.NewInMemoryKeyStore()
	ctx := keys.ContextWithKeyStore(context.Background(), ks)
	if err := cli.LoadKeyFiles(ctx, infoJSON+", "+infoYAML, storeYAML); err != nil {
		t.Fatal(err)
	}
	want := []keys.KeySpec{{User: "alice", ID: "k1"}, {User: "bob", ID: "k2"}, {User: "carol", ID: "k3"}, {User: "dave", ID: "k4"}}
	if got := ks.KeySpecs(); !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}

	// A file in no supported format reports why each format was rejected.
	err := cli.LoadKeyFiles(ctx, garbage)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%q", garbage)) {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, format := range []string{"keys.Info JSON", "keys.Info YAML", "keystore JSON", "keystore YAML"} {
		if !strings.Contains(err.Error(), format) {
			t.Errorf("error does not mention %q: %v", format, err)
		}
	}

	// A missing file is reported as such, not as a format error.
	err = cli.LoadKeyFiles(ctx, filepath.Join(dir, "missing.json"))
	if !errors.Is(err, fs.ErrNotExist) || strings.Contains(err.Error(), "keystore") {
		t.Errorf("unexpected error: %v", err)
	}

	if err := cli.LoadKeyFiles(context.Background(), infoJSON); err == nil {
		t.Errorf("expected an error without a key store in the context")
	}

	// Inline JSON and YAML key entries are loaded without hitting the filesystem.
	inlineKS := keys.NewInMemoryKeyStore()
	inlineCtx := keys.ContextWithKeyStore(context.Background(), inlineKS)
	if err := cli.LoadKeyFiles(inlineCtx,
		`{"user":"eve","key_id":"k5","token":"t5"}`,
		"user: frank\nkey_id: k6\ntoken: t6\n",
	); err != nil {
		t.Fatalf("inline LoadKeyFiles: %v", err)
	}
	wantInline := []keys.KeySpec{{User: "eve", ID: "k5"}, {User: "frank", ID: "k6"}}
	if got := inlineKS.KeySpecs(); !reflect.DeepEqual(got, wantInline) {
		t.Errorf("inline keys = %v, want %v", got, wantInline)
	}
}
