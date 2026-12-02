// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"cloudeng.io/cmd/idu/cli/analyze"
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb/defaultdb"
	"cloudeng.io/cmd/idu/internal/cli"
	"cloudeng.io/cmd/idu/internal/cli/clitest"
	"cloudeng.io/cmd/idu/webui"
)

func analyzedConfig(t *testing.T) (iduconfig.T, string) {
	t.Helper()
	ctx := context.Background()
	tmpDir, root := clitest.NewHardlinkTree(t)
	cfg := clitest.WriteHardlinkConfig(t, tmpDir, root, iduconfig.HardlinkDedupSummaries)
	env := cli.NewEnv()
	env.Config = cfg
	env.OpenProgress = io.Discard
	if err := analyze.New(env, analyze.WithOutput(io.Discard)).Analyze(ctx, &analyze.Flags{}, []string{root}); err != nil {
		t.Fatal(err)
	}
	return cfg, root
}

func getJSON(t *testing.T, h http.Handler, path string, dst any) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if dst != nil && rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), dst); err != nil {
			t.Fatalf("GET %s: invalid JSON (%v): %s", path, err, rec.Body.String())
		}
	}
	return rec
}

func TestWebUIAPIUsageAndChildren(t *testing.T) {
	cfg, root := analyzedConfig(t)
	srv := webui.NewServer(cfg,
		webui.WithOpenOptions(defaultdb.OpenOptions()...),
		webui.WithVersion("test-1.0"),
	)
	h := srv.Handler()

	var health webui.Health
	rec := getJSON(t, h, "/api/v1/health", &health)
	if rec.Code != http.StatusOK || health.Status != "ok" || health.Version != "test-1.0" || health.CanExit {
		t.Fatalf("unexpected health response: %d %+v", rec.Code, health)
	}

	var fsResp struct {
		Filesystems []webui.Filesystem `json:"filesystems"`
	}
	rec = getJSON(t, h, "/api/v1/filesystems", &fsResp)
	if rec.Code != http.StatusOK || len(fsResp.Filesystems) != 1 {
		t.Fatalf("unexpected filesystems response: %d %+v", rec.Code, fsResp)
	}
	if fsResp.Filesystems[0].Location != root || fsResp.Filesystems[0].Status != "ok" {
		t.Fatalf("unexpected filesystem entry: %+v", fsResp.Filesystems[0])
	}

	var usage webui.Usage
	rec = getJSON(t, h, "/api/v1/usage", &usage)
	if rec.Code != http.StatusOK || usage.Path != root || usage.Recursive == nil || usage.Recursive.Files == 0 {
		t.Fatalf("unexpected usage response: %d %+v", rec.Code, usage)
	}

	var children webui.Children
	rec = getJSON(t, h, "/api/v1/children?metric=storage-bytes&n=10", &children)
	if rec.Code != http.StatusOK || len(children.Children) == 0 {
		t.Fatalf("unexpected children response: %d %+v", rec.Code, children)
	}
}

func TestWebUIAPITopAndErrors(t *testing.T) {
	cfg, root := analyzedConfig(t)
	srv := webui.NewServer(cfg, webui.WithOpenOptions(defaultdb.OpenOptions()...))
	h := srv.Handler()

	for _, by := range []string{"subtree", "prefix", "user", "group", "hotspot"} {
		var top webui.TopResult
		rec := getJSON(t, h, "/api/v1/top?by="+by+"&n=10", &top)
		if rec.Code != http.StatusOK || top.By != by {
			t.Fatalf("unexpected top(%s) response: %d %+v", by, rec.Code, top)
		}
	}

	if rec := getJSON(t, h, "/api/v1/top?by=invalid", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid by, got %d", rec.Code)
	}

	var errs webui.ErrorsResult
	rec := getJSON(t, h, "/api/v1/errors", &errs)
	if rec.Code != http.StatusOK || errs.Path != root {
		t.Fatalf("unexpected errors response: %d %+v", rec.Code, errs)
	}
}

func TestWebUIAPIBadRequests(t *testing.T) {
	cfg, root := analyzedConfig(t)
	h := webui.NewServer(cfg, webui.WithOpenOptions(defaultdb.OpenOptions()...)).Handler()
	for _, path := range []string{
		"/api/v1/usage?fs=nonesuch",
		"/api/v1/usage?prefix=/not/within/any/configured/filesystem",
		// A user or group is only valid with by=prefix.
		"/api/v1/top?by=user&user=root&prefix=" + root,
		"/api/v1/top?by=subtree&user=root&prefix=" + root,
		"/api/v1/top?user=root&prefix=" + root,
		"/api/v1/top?by=hotspot&user=root&prefix=" + root,
		"/api/v1/top?by=nonesuch&prefix=" + root,
		"/api/v1/children?metric=nonesuch&prefix=" + root,
	} {
		if rec := getJSON(t, h, path, nil); rec.Code != http.StatusBadRequest {
			t.Errorf("%v: expected 400, got %d: %s", path, rec.Code, rec.Body.String())
		}
	}
}

func TestWebUISPA(t *testing.T) {
	srv := webui.NewServer(iduconfig.T{})
	h := srv.Handler()

	for _, tc := range []struct {
		path string
		code int
		sub  string
	}{
		{"/", http.StatusOK, "Disk Usage Explorer"},
		{"/some/client/route", http.StatusOK, "Disk Usage Explorer"},
		{"/style.css", http.StatusOK, "color-scheme"},
		{"/app.js", http.StatusOK, "apiGet"},
		{"/missing.js", http.StatusNotFound, ""},
	} {
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		r := httptest.NewRecorder()
		h.ServeHTTP(r, req)
		if r.Code != tc.code {
			t.Fatalf("GET %s: got %d, want %d", tc.path, r.Code, tc.code)
		}
		if tc.sub != "" && !strings.Contains(r.Body.String(), tc.sub) {
			t.Fatalf("GET %s: body missing %q", tc.path, tc.sub)
		}
	}
}

func TestWebUIExit(t *testing.T) {
	// Without WithExit, exiting is not supported.
	h := webui.NewServer(iduconfig.T{}).Handler()
	if rec := postJSON(t, h, "/api/v1/exit", nil); rec.Code != http.StatusNotImplemented {
		t.Errorf("got %d, want %d", rec.Code, http.StatusNotImplemented)
	}

	calls := 0
	h = webui.NewServer(iduconfig.T{}, webui.WithExit(func() { calls++ })).Handler()
	var health webui.Health
	if rec := getJSON(t, h, "/api/v1/health", &health); rec.Code != http.StatusOK || !health.CanExit {
		t.Fatalf("unexpected health response: %d %+v", rec.Code, health)
	}
	if rec := getJSON(t, h, "/api/v1/exit", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET: got %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
	for range 2 {
		rec := postJSON(t, h, "/api/v1/exit", nil)
		if rec.Code != http.StatusAccepted || !strings.Contains(rec.Body.String(), `"status":"exiting"`) {
			t.Errorf("unexpected response: %d %s", rec.Code, rec.Body.String())
		}
	}
	if calls != 1 {
		t.Errorf("exit called %d times, want 1", calls)
	}
}
