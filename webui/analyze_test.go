// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/idudb/defaultdb"
	"cloudeng.io/cmd/idu/webui"
)

func postJSON(t *testing.T, h http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAnalyzeUnsupported(t *testing.T) {
	srv := webui.NewServer(iduconfig.T{})
	h := srv.Handler()

	var st webui.AnalyzeStatus
	rec := getJSON(t, h, "/api/v1/analyze/status", &st)
	if rec.Code != http.StatusOK || st.Supported {
		t.Fatalf("expected supported=false, got %d %+v", rec.Code, st)
	}

	if rec = postJSON(t, h, "/api/v1/analyze/start", map[string]any{}); rec.Code != http.StatusNotImplemented {
		t.Fatalf("expected 501 when analyzer not configured, got %d", rec.Code)
	}
}

func TestAnalyzeLifecycleAndCancel(t *testing.T) {
	cfg, _ := analyzedConfig(t)

	started := make(chan struct{})
	release := make(chan struct{})
	var seenForce bool

	runner := func(ctx context.Context, _ iduconfig.Filesystem, p analyze.Progress, out io.Writer, force bool) error {
		seenForce = force
		p.Phase(idudb.PhaseScan)
		p.PrefixStarted()
		ts := p.Before()
		p.After(ts)
		p.PrefixDone(1, 5)
		p.ParentUnchanged()
		p.SlowScan()
		p.SyncScans(2)
		p.Restated(3, 1)
		p.Error()
		_, _ = fmt.Fprintln(out, "scanning tree...")
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}

	srv := webui.NewServer(cfg,
		webui.WithOpenOptions(defaultdb.OpenOptions()...),
		webui.WithAnalyzer(runner),
	)
	h := srv.Handler()

	rec := postJSON(t, h, "/api/v1/analyze/start", map[string]any{"force": true})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on start, got %d: %s", rec.Code, rec.Body.String())
	}

	<-started

	// Concurrent start must return 409 Conflict.
	if dup := postJSON(t, h, "/api/v1/analyze/start", map[string]any{}); dup.Code != http.StatusConflict {
		t.Fatalf("expected 409 on concurrent start, got %d", dup.Code)
	}

	var st webui.AnalyzeStatus
	if rec = getJSON(t, h, "/api/v1/analyze/status", &st); rec.Code != http.StatusOK {
		t.Fatalf("status failed: %d", rec.Code)
	}
	assertRunningStatus(t, st, seenForce)

	// Cancel and wait for completion.
	if rec = postJSON(t, h, "/api/v1/analyze/cancel", nil); rec.Code != http.StatusOK {
		t.Fatalf("cancel failed: %d: %s", rec.Code, rec.Body.String())
	}

	st = waitForAnalyzeDone(t, h)
	if !st.Done || st.Running || st.Error == "" {
		t.Fatalf("expected canceled done state with error, got %+v", st)
	}

	// ElapsedSeconds and PhaseForSeconds must remain frozen once stopped.
	time.Sleep(30 * time.Millisecond)
	var st2 webui.AnalyzeStatus
	getJSON(t, h, "/api/v1/analyze/status", &st2)
	if st2.ElapsedSeconds != st.ElapsedSeconds || st2.PhaseForSeconds != st.PhaseForSeconds {
		t.Fatalf("timers continued ticking after Stop: got (%v, %v), want (%v, %v)",
			st2.ElapsedSeconds, st2.PhaseForSeconds, st.ElapsedSeconds, st.PhaseForSeconds)
	}
}

func assertRunningStatus(t *testing.T, st webui.AnalyzeStatus, seenForce bool) {
	t.Helper()
	if !st.Running || !st.Previous.Known || st.PrefixesFinished != 1 || st.Files != 5 || !strings.Contains(st.Output, "scanning tree...") {
		t.Fatalf("unexpected running status: %+v", st)
	}
	if !seenForce || !strings.Contains(st.Kind, "--force") {
		t.Fatalf("expected --force run, got kind=%q seenForce=%v", st.Kind, seenForce)
	}
}

func waitForAnalyzeDone(t *testing.T, h http.Handler) webui.AnalyzeStatus {
	t.Helper()
	var st webui.AnalyzeStatus
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		getJSON(t, h, "/api/v1/analyze/status", &st)
		if st.Done && !st.Running {
			return st
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for analyze completion; last status: %+v", st)
	return st
}

func TestAnalyzeStartErrors(t *testing.T) {
	cfg, _ := analyzedConfig(t)
	ran := false
	srv := webui.NewServer(cfg,
		webui.WithOpenOptions(defaultdb.OpenOptions()...),
		webui.WithAnalyzer(func(context.Context, iduconfig.Filesystem, analyze.Progress, io.Writer, bool) error {
			ran = true
			return nil
		}),
	)
	h := srv.Handler()

	// A malformed body must not start an analysis.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/analyze/start", strings.NewReader(`{"force": tru`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for a malformed body, got %d: %s", rec.Code, rec.Body.String())
	}

	// An unknown filesystem is a bad request.
	if rec := postJSON(t, h, "/api/v1/analyze/start", map[string]any{"fs": "nonesuch"}); rec.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for an unknown filesystem, got %d: %s", rec.Code, rec.Body.String())
	}
	srv.Close()
	if ran {
		t.Errorf("an analysis was started")
	}
}

func TestServerClose(t *testing.T) {
	cfg, _ := analyzedConfig(t)
	started := make(chan struct{})
	finished := false
	srv := webui.NewServer(cfg,
		webui.WithOpenOptions(defaultdb.OpenOptions()...),
		webui.WithAnalyzer(func(ctx context.Context, _ iduconfig.Filesystem, _ analyze.Progress, _ io.Writer, _ bool) error {
			close(started)
			<-ctx.Done()
			time.Sleep(50 * time.Millisecond) // simulate closing the database.
			finished = true
			return ctx.Err()
		}),
	)
	h := srv.Handler()
	if rec := postJSON(t, h, "/api/v1/analyze/start", nil); rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on start, got %d: %s", rec.Code, rec.Body.String())
	}
	<-started

	// Close cancels the analysis and waits for it to finish.
	srv.Close()
	if !finished {
		t.Errorf("Close returned before the analysis finished")
	}
	if rec := postJSON(t, h, "/api/v1/analyze/start", nil); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 after Close, got %d: %s", rec.Code, rec.Body.String())
	}
}
