// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/internal"
	"cloudeng.io/cmd/idu/query"
	"cloudeng.io/cmd/idu/stats"
	"cloudeng.io/cmd/idu/summary"
)

const (
	defaultN = 50
	maxN     = 1000
)

// Totals represents disk usage totals for a prefix, user, or group.
type Totals struct {
	Files        int64 `json:"files"`
	Prefixes     int64 `json:"prefixes"`
	Bytes        int64 `json:"bytes"`
	StorageBytes int64 `json:"storage_bytes"`
	PrefixBytes  int64 `json:"prefix_bytes"`
	Hardlinks    int64 `json:"hardlinks"`
	SparseFiles  int64 `json:"sparse_files"`
	SparseBytes  int64 `json:"sparse_bytes"`
}

func newTotals(t stats.Totals) Totals {
	return Totals{
		Files:        t.Files,
		Prefixes:     t.SubPrefixes,
		Bytes:        t.Bytes,
		StorageBytes: t.StorageBytes,
		PrefixBytes:  t.PrefixBytes,
		Hardlinks:    t.Hardlinks,
		SparseFiles:  t.SparseFiles,
		SparseBytes:  t.SparseBytes,
	}
}

// Filesystem describes a configured filesystem and its latest analysis status.
type Filesystem struct {
	Name         string    `json:"name,omitempty"`
	Location     string    `json:"location"`
	Database     string    `json:"database"`
	Separator    string    `json:"separator"`
	LastAnalyzed time.Time `json:"last_analyzed,omitzero"`
	Status       string    `json:"status"`
	Default      string    `json:"default,omitempty"`
}

// Usage is returned by GET /api/v1/usage.
type Usage struct {
	Path      string  `json:"path"`
	Recursive *Totals `json:"recursive,omitempty"`
	Direct    Totals  `json:"direct"`
	Note      string  `json:"note,omitempty"`
}

// Child is a single child directory entry in Children.
type Child struct {
	Path      string  `json:"path"`
	Recursive *Totals `json:"recursive,omitempty"`
	Direct    Totals  `json:"direct"`
}

// Children is returned by GET /api/v1/children.
type Children struct {
	Path     string  `json:"path"`
	Metric   string  `json:"metric"`
	Total    int     `json:"total"`
	Children []Child `json:"children"`
	Note     string  `json:"note,omitempty"`
}

// TopEntry is a single ranked item in TopResult.
type TopEntry struct {
	Path    string `json:"path,omitempty"`
	User    string `json:"user,omitempty"`
	Group   string `json:"group,omitempty"`
	ID      *int64 `json:"id,omitempty"`
	Value   int64  `json:"value"`
	Hotspot string `json:"hotspot,omitempty"`
}

// TopResult is returned by GET /api/v1/top.
type TopResult struct {
	Path    string     `json:"path"`
	Metric  string     `json:"metric"`
	By      string     `json:"by"`
	Exact   bool       `json:"exact"`
	Source  string     `json:"source"`
	Entries []TopEntry `json:"entries"`
}

// ErrorEntry is an analyze error recorded in the database.
type ErrorEntry struct {
	Path    string    `json:"path"`
	When    time.Time `json:"when"`
	Message string    `json:"message"`
}

// ErrorsResult is returned by GET /api/v1/errors.
type ErrorsResult struct {
	Path   string       `json:"path"`
	Errors []ErrorEntry `json:"errors"`
	More   bool         `json:"more"`
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"version": s.opts.version,
	})
}

func (s *Server) handleFilesystems(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	list := make([]Filesystem, len(s.cfg.Filesystems))
	def, why, _ := s.defaultFS()
	var wg sync.WaitGroup
	for i, f := range s.cfg.Filesystems {
		wg.Go(func() {
			cfg := f.Config()
			fsInfo := Filesystem{
				Name:      cfg.Name,
				Location:  f.Location(),
				Database:  cfg.Database,
				Separator: cfg.SeparatorOrDefault(),
				Status:    "ok",
			}
			if f == def {
				fsInfo.Default = why
			}
			err := s.withDB(ctx, f, func(db idudb.Reader, _ *summary.Reader) error {
				start, stop, _, err := db.LastLog(ctx)
				if err != nil {
					return err
				}
				fsInfo.LastAnalyzed = cmp.Or(stop, start)
				if fsInfo.LastAnalyzed.IsZero() {
					fsInfo.Status = "not analyzed"
				}
				return nil
			})
			if err != nil {
				fsInfo.Status = err.Error()
			}
			list[i] = fsInfo
		})
	}
	wg.Wait()
	writeJSON(w, http.StatusOK, map[string]any{"filesystems": list})
}

func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	res, path, err := s.runQuery(r.Context(), q.Get("fs"), q.Get("prefix"), query.Query{Scope: query.Self})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	row := res.Rows[0]
	out := Usage{Path: path, Direct: newTotals(*row.Direct)}
	if row.Total != nil {
		rt := newTotals(*row.Total)
		out.Recursive = &rt
	} else {
		out.Note = idudb.ErrStaleSubtrees.Error()
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleChildren(w http.ResponseWriter, r *http.Request) {
	qv := r.URL.Query()
	metric, err := parseMetric(qv.Get("metric"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	n := parseLimit(qv.Get("n"))
	q := query.Query{
		Scope:   query.Children,
		OrderBy: new(query.Total(metric)),
		Limit:   query.MaxLimit,
	}
	res, path, err := s.runQuery(r.Context(), qv.Get("fs"), qv.Get("prefix"), q)
	note := ""
	if errors.Is(err, idudb.ErrStaleSubtrees) {
		note = "ordered by direct files only: " + err.Error()
		q.OrderBy = new(query.Direct(metric))
		res, path, err = s.runQuery(r.Context(), qv.Get("fs"), qv.Get("prefix"), q)
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	rows := res.Rows[:min(len(res.Rows), n)]
	children := make([]Child, 0, len(rows))
	for _, row := range rows {
		c := Child{Path: row.Path, Direct: newTotals(*row.Direct)}
		if row.Total != nil {
			rt := newTotals(*row.Total)
			c.Recursive = &rt
		}
		children = append(children, c)
	}
	writeJSON(w, http.StatusOK, Children{
		Path:     path,
		Metric:   metric.String(),
		Total:    len(res.Rows),
		Children: children,
		Note:     note,
	})
}

func (s *Server) handleTop(w http.ResponseWriter, r *http.Request) {
	qv := r.URL.Query()
	metric, err := parseMetric(qv.Get("metric"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	by := cmp.Or(qv.Get("by"), "subtree")
	n := parseLimit(qv.Get("n"))
	q, err := s.buildTopQuery(by, metric, qv.Get("user"), qv.Get("group"), n)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	res, path, err := s.runQuery(r.Context(), qv.Get("fs"), qv.Get("prefix"), q)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	entries := make([]TopEntry, 0, len(res.Rows))
	for _, row := range res.Rows {
		entry := TopEntry{
			Path:  row.Path,
			ID:    row.ID,
			Value: row.Value,
		}
		if row.Hotspot != nil {
			entry.Hotspot = fmt.Sprintf("%.2fx (%.0f%% max child)", row.Hotspot.StorageAmplification, row.Hotspot.MaxChildShare*100)
		}
		s.resolvePrincipal(q.Table, row.ID, &entry.User, &entry.Group)
		entries = append(entries, entry)
	}
	writeJSON(w, http.StatusOK, TopResult{
		Path:    path,
		Metric:  metric.String(),
		By:      by,
		Exact:   res.Exact,
		Source:  res.Source,
		Entries: entries,
	})
}

func (s *Server) handleErrors(w http.ResponseWriter, r *http.Request) {
	qv := r.URL.Query()
	f, path, err := s.lookup(qv.Get("fs"), qv.Get("prefix"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	n := parseLimit(qv.Get("n"))
	out := ErrorsResult{Path: path, Errors: []ErrorEntry{}}
	sep := f.Config().SeparatorOrDefault()
	err = s.withDB(r.Context(), f, func(db idudb.Reader, _ *summary.Reader) error {
		return db.VisitErrors(r.Context(), path, func(_ context.Context, key string, when time.Time, detail []byte) bool {
			match, stop := internal.SubtreeMatch(key, path, sep)
			if stop {
				return false
			}
			if !match {
				return true
			}
			if len(out.Errors) == n {
				out.More = true
				return false
			}
			out.Errors = append(out.Errors, ErrorEntry{
				Path:    key,
				When:    when,
				Message: string(detail),
			})
			return true
		})
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) runQuery(ctx context.Context, fsName, prefix string, q query.Query) (query.Result, string, error) {
	f, path, err := s.lookup(fsName, prefix)
	if err != nil {
		return query.Result{}, "", err
	}
	q.Within = path
	var res query.Result
	err = s.withDB(ctx, f, func(db idudb.Reader, _ *summary.Reader) error {
		var qErr error
		res, qErr = query.New(f, db).Run(ctx, q)
		return qErr
	})
	return res, path, err
}

func (s *Server) buildTopQuery(by string, metric stats.Metric, user, group string, n int) (query.Query, error) {
	q := query.Query{Scope: query.Subtree, Limit: n}
	if (user != "" || group != "") && by != "prefix" {
		return query.Query{}, fmt.Errorf("user and group may only be specified with by=prefix, not by=%v", by)
	}
	switch by {
	case "subtree":
		q.Table = query.Prefixes
		q.OrderBy = new(query.Total(metric))
	case "prefix":
		q.Table = query.Prefixes
		q.OrderBy = new(query.Direct(metric))
		if user != "" {
			uid, err := s.names.UIDForName(user)
			if err != nil {
				return query.Query{}, err
			}
			q.UID = &uid
		}
		if group != "" {
			gid, err := s.names.GIDForName(group)
			if err != nil {
				return query.Query{}, err
			}
			q.GID = &gid
		}
	case "user":
		q.Table = query.Users
		q.OrderBy = new(query.Total(metric))
	case "group":
		q.Table = query.Groups
		q.OrderBy = new(query.Total(metric))
	case "hotspot":
		q.Table = query.Hotspots
		q.OrderBy = new(query.Total(metric))
	default:
		return query.Query{}, fmt.Errorf("invalid by %q: must be one of subtree, prefix, user, group, hotspot", by)
	}
	return q, nil
}

func (s *Server) resolvePrincipal(table query.Table, id *int64, user, group *string) {
	if id == nil {
		return
	}
	switch table {
	case query.Users:
		*user = s.names.NameForUID(*id)
	case query.Groups:
		*group = s.names.NameForGID(*id)
	}
}

func parseMetric(name string) (stats.Metric, error) {
	if name == "" {
		return stats.MetricStorageBytes, nil
	}
	return stats.ParseMetric(strings.ReplaceAll(name, "_", "-"))
}

func parseLimit(raw string) int {
	if raw == "" {
		return defaultN
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return defaultN
	}
	return min(n, maxN)
}

func writeAPIError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, ErrLocked) {
		status = http.StatusServiceUnavailable
	} else if errors.Is(err, iduconfig.ErrFilesystemNameRequired) || errors.Is(err, ErrUnknownFilesystem) {
		status = http.StatusBadRequest
	}
	writeError(w, status, err.Error())
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
