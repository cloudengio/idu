// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/summary"
)

// TestDBLockTimeout verifies that waiting for a database that is in use
// is bounded by the open timeout and abandoned when the request is done.
func TestDBLockTimeout(t *testing.T) {
	dir := t.TempDir()
	cfg, err := iduconfig.ParseConfig(fmt.Appendf(nil, "filesystems:\n  - root: %v\n    database: %v\n", dir, filepath.Join(dir, "db")))
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(cfg, WithOpenTimeout(50*time.Millisecond))
	f := cfg.Filesystems[0]

	// Hold the lock, as a concurrent request would.
	l := srv.dbLock(f)
	l <- struct{}{}
	defer func() { <-l }()

	called := false
	fn := func(idudb.Reader, *summary.Reader) error {
		called = true
		return nil
	}

	start := time.Now()
	if err := srv.withDB(context.Background(), f, fn); !errors.Is(err, ErrLocked) {
		t.Errorf("expected ErrLocked, got %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("waited too long: %v", took)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := srv.withDB(ctx, f, fn); err == nil || errors.Is(err, ErrLocked) {
		t.Errorf("expected a cancellation error, got %v", err)
	}
	if called {
		t.Errorf("fn was called without the lock")
	}

	// The status for a locked database is 503.
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/usage?prefix="+dir, nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d: %s", rec.Code, rec.Body.String())
	}
}
