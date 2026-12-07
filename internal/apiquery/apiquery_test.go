// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package apiquery_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/internal/apiquery"
	"cloudeng.io/cmd/idu/query"
	"cloudeng.io/cmd/idu/stats"
)

func testConfig(t *testing.T) (iduconfig.T, string, string) {
	t.Helper()
	vol := filepath.VolumeName(t.TempDir())
	rootLoc := vol + string(filepath.Separator)
	dataLoc := filepath.Join(vol+string(filepath.Separator), "data")
	cfg, err := iduconfig.ParseConfig([]byte(`
filesystems:
  - name: local
    root: ` + rootLoc + `
    database: /tmp/local.db
  - name: data
    root: ` + dataLoc + `
    database: /tmp/data.db
  - name: range
    start_prefix: /archive
    database: /tmp/range.db
`))
	if err != nil {
		t.Fatalf("ParseConfig failed: %v", err)
	}
	return cfg, rootLoc, dataLoc
}

func TestLookupAndSelectFS(t *testing.T) {
	cfg, rootLoc, dataLoc := testConfig(t)

	// Named lookup + relative prefix cleaning.
	fs, cleaned, err := apiquery.Lookup(cfg, "", "data", "sub/../leaf")
	if err != nil {
		t.Fatalf("Lookup by name: %v", err)
	}
	wantLeaf := filepath.Join(dataLoc, "leaf")
	if fs.Config().Name != "data" || cleaned != wantLeaf {
		t.Fatalf("Lookup = (%q, %q), want (data, %q)", fs.Config().Name, cleaned, wantLeaf)
	}

	// Lookup by location path (with trailing separator).
	fs, err = apiquery.SelectFS(cfg, "", dataLoc+string(filepath.Separator), "")
	if err != nil || fs.Config().Name != "data" {
		t.Fatalf("SelectFS by location = (%v, %v), want data", fs, err)
	}

	// Absolute prefix selects longest matching root.
	wantProjects := filepath.Join(dataLoc, "projects")
	fs, cleaned, err = apiquery.Lookup(cfg, "", "", wantProjects)
	if err != nil {
		t.Fatalf("Lookup by prefix: %v", err)
	}
	if fs.Config().Name != "data" || cleaned != wantProjects {
		t.Fatalf("Lookup by prefix = (%q, %q), want (data, %q)", fs.Config().Name, cleaned, wantProjects)
	}

	// Unknown fsName and unmatched absolute prefix return ErrUnknownFilesystem.
	if _, _, err := apiquery.Lookup(cfg, "", "missing", ""); !errors.Is(err, apiquery.ErrUnknownFilesystem) {
		t.Fatalf("expected ErrUnknownFilesystem for missing fsName, got %v", err)
	}
	if _, err := apiquery.SelectFS(iduconfig.T{}, "", "", filepath.Join(rootLoc, "foo")); !errors.Is(err, apiquery.ErrUnknownFilesystem) {
		t.Fatalf("expected ErrUnknownFilesystem for unmatched prefix, got %v", err)
	}

	// Empty fsName and relative prefix falls back to DefaultFS.
	fs, err = apiquery.SelectFS(cfg, "data", "", "rel")
	if err != nil || fs.Config().Name != "data" {
		t.Fatalf("SelectFS defaultFS fallback = (%v, %v), want data", fs, err)
	}
}

func TestDefaultFSAndLabels(t *testing.T) {
	cfg, _, dataLoc := testConfig(t)

	wantLabels := iduconfig.Label(cfg.Filesystems[0]) + ", " + iduconfig.Label(cfg.Filesystems[1]) + ", " + iduconfig.Label(cfg.Filesystems[2])
	if got := apiquery.Labels(cfg); got != wantLabels {
		t.Fatalf("Labels = %q, want %q", got, wantLabels)
	}

	// No filesystems configured.
	if _, _, err := apiquery.DefaultFS(iduconfig.T{}, ""); !errors.Is(err, apiquery.ErrUnknownFilesystem) {
		t.Fatalf("expected ErrUnknownFilesystem for empty config, got %v", err)
	}

	// Single filesystem configured.
	single := iduconfig.T{Filesystems: iduconfig.Filesystems{cfg.Filesystems[1]}}
	fs, desc, err := apiquery.DefaultFS(single, "")
	if err != nil || fs.Config().Name != "data" || !strings.Contains(desc, "only filesystem") {
		t.Fatalf("DefaultFS(single) = (%v, %q, %v)", fs, desc, err)
	}

	// Explicit defaultFS takes priority.
	fs, desc, err = apiquery.DefaultFS(cfg, "range")
	if err != nil || fs.Config().Name != "range" || !strings.Contains(desc, "default") {
		t.Fatalf("DefaultFS(explicit) = (%v, %q, %v)", fs, desc, err)
	}

	// Multiple filesystems pick local volume root when defaultFS is empty.
	fs, desc, err = apiquery.DefaultFS(cfg, "")
	if err != nil || fs.Config().Name != "local" || !strings.Contains(desc, "local filesystem") {
		t.Fatalf("DefaultFS(multi with root) = (%v, %q, %v)", fs, desc, err)
	}

	// Multiple filesystems without a volume root require explicit fs.
	noRoot, err := iduconfig.ParseConfig([]byte(`
filesystems:
  - name: a
    root: ` + dataLoc + `
    database: /tmp/a.db
  - name: b
    start_prefix: /b
    database: /tmp/b.db
`))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := apiquery.DefaultFS(noRoot, ""); !errors.Is(err, iduconfig.ErrFilesystemNameRequired) {
		t.Fatalf("expected ErrFilesystemNameRequired, got %v", err)
	}
}

func TestParseMetric(t *testing.T) {
	m, err := apiquery.ParseMetric("")
	if err != nil || m != stats.MetricStorageBytes {
		t.Fatalf("ParseMetric(\"\") = (%v, %v), want MetricStorageBytes", m, err)
	}
	m, err = apiquery.ParseMetric("storage_bytes")
	if err != nil || m != stats.MetricStorageBytes {
		t.Fatalf("ParseMetric(\"storage_bytes\") = (%v, %v)", m, err)
	}
	if _, err := apiquery.ParseMetric("no_such_metric"); err == nil {
		t.Fatalf("expected error for unknown metric")
	}
}

func TestLookupIDs(t *testing.T) {
	uid, gid, err := apiquery.LookupIDs("", "")
	if err != nil || uid != nil || gid != nil {
		t.Fatalf("LookupIDs empty = (%v, %v, %v)", uid, gid, err)
	}
	uid, gid, err = apiquery.LookupIDs("42", "99")
	if err != nil || uid == nil || *uid != 42 || gid == nil || *gid != 99 {
		t.Fatalf("LookupIDs numeric = (%v, %v, %v)", uid, gid, err)
	}
	if _, _, err := apiquery.LookupIDs("idu_nonexistent_user_xyz_12345", ""); err == nil {
		t.Fatalf("expected error for unknown user")
	}
	if _, _, err := apiquery.LookupIDs("", "idu_nonexistent_group_xyz_12345"); err == nil {
		t.Fatalf("expected error for unknown group")
	}
}

func TestResolvePrincipal(t *testing.T) {
	var u, g string
	id := int64(42)
	apiquery.ResolvePrincipal(query.Users, nil, &u, &g)
	if u != "" || g != "" {
		t.Fatalf("ResolvePrincipal(nil) modified strings: %q %q", u, g)
	}
	apiquery.ResolvePrincipal(query.Users, &id, &u, &g)
	if u == "" || g != "" {
		t.Fatalf("ResolvePrincipal(Users) = (%q, %q)", u, g)
	}
	u = ""
	apiquery.ResolvePrincipal(query.Groups, &id, &u, &g)
	if u != "" || g == "" {
		t.Fatalf("ResolvePrincipal(Groups) = (%q, %q)", u, g)
	}
}

func TestBuildTopQuery(t *testing.T) {
	for _, tc := range []struct {
		by    string
		table query.Table
		order query.Column
	}{
		{"", query.Prefixes, query.Total(stats.MetricStorageBytes)},
		{"subtree", query.Prefixes, query.Total(stats.MetricStorageBytes)},
		{"prefix", query.Prefixes, query.Direct(stats.MetricStorageBytes)},
		{"user", query.Users, query.Total(stats.MetricStorageBytes)},
		{"group", query.Groups, query.Total(stats.MetricStorageBytes)},
		{"hotspot", query.Hotspots, query.Total(stats.MetricStorageBytes)},
	} {
		q, err := apiquery.BuildTopQuery(tc.by, stats.MetricStorageBytes, "7", "8", 25)
		if err != nil {
			t.Fatalf("BuildTopQuery(%q): %v", tc.by, err)
		}
		if q.Table != tc.table || q.Scope != query.Subtree || q.OrderBy == nil || *q.OrderBy != tc.order || q.Limit != 25 || *q.UID != 7 || *q.GID != 8 {
			t.Fatalf("BuildTopQuery(%q) = %+v", tc.by, q)
		}
	}
	if _, err := apiquery.BuildTopQuery("bad", stats.MetricStorageBytes, "", "", 10); err == nil {
		t.Fatalf("expected error for invalid by")
	}
	if _, err := apiquery.BuildTopQuery("subtree", stats.MetricStorageBytes, "idu_nonexistent_user_xyz_12345", "", 10); err == nil {
		t.Fatalf("expected error for invalid user")
	}
}

func TestRunChildren(t *testing.T) {

	ctx := context.Background()
	calls := 0
	res, path, note, err := apiquery.RunChildren(ctx, func(_ context.Context, q query.Query) (query.Result, string, error) {
		calls++
		if q.Scope != query.Children || *q.OrderBy != query.Total(stats.MetricStorageBytes) {
			t.Fatalf("unexpected query: %+v", q)
		}
		return query.Result{OrderBy: "total_storage_bytes"}, "/root", nil
	}, stats.MetricStorageBytes)
	if err != nil || calls != 1 || note != "" || path != "/root" || res.OrderBy != "total_storage_bytes" {
		t.Fatalf("RunChildren normal = (%+v, %q, %q, %v, calls=%d)", res, path, note, err, calls)
	}

	sentinel := errors.New("boom")
	calls = 0
	_, _, _, err = apiquery.RunChildren(ctx, func(context.Context, query.Query) (query.Result, string, error) {
		calls++
		return query.Result{}, "", sentinel
	}, stats.MetricStorageBytes)
	if !errors.Is(err, sentinel) || calls != 1 {
		t.Fatalf("RunChildren error = (%v, calls=%d), want (boom, 1)", err, calls)
	}
}

func TestRunChildrenStaleFallback(t *testing.T) {
	ctx := context.Background()
	calls := 0
	var orders []query.Column
	res, path, note, err := apiquery.RunChildren(ctx, func(_ context.Context, q query.Query) (query.Result, string, error) {
		calls++
		orders = append(orders, *q.OrderBy)
		if calls == 1 {
			return query.Result{}, "", idudb.ErrStaleSubtrees
		}
		return query.Result{OrderBy: "direct_storage_bytes"}, "/root/sub", nil
	}, stats.MetricStorageBytes)
	if err != nil || calls != 2 || !strings.Contains(note, "own files only") || path != "/root/sub" || res.OrderBy != "direct_storage_bytes" {
		t.Fatalf("RunChildren stale fallback = (%+v, %q, %q, %v, calls=%d)", res, path, note, err, calls)
	}
	if orders[0] != query.Total(stats.MetricStorageBytes) || orders[1] != query.Direct(stats.MetricStorageBytes) {
		t.Fatalf("unexpected fallback order sequence: %+v", orders)
	}
}
