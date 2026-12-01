// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package apiquery

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/query"
	"cloudeng.io/cmd/idu/stats"
	"cloudeng.io/cmd/idu/usernames"
)

// ParseMetric parses name, accepting underscores or hyphens, defaulting to
// stats.MetricStorageBytes when name is empty.
func ParseMetric(name string) (stats.Metric, error) {
	if name == "" {
		return stats.MetricStorageBytes, nil
	}
	return stats.ParseMetric(strings.ReplaceAll(name, "_", "-"))
}

// LookupIDs resolves optional user and group names (or numeric IDs) into UID
// and GID pointers.
func LookupIDs(user, group string) (uid, gid *int64, err error) {
	if user != "" {
		id, err := usernames.Manager.UIDForName(user)
		if err != nil {
			return nil, nil, fmt.Errorf("unknown user: %q", user)
		}
		uid = &id
	}
	if group != "" {
		id, err := usernames.Manager.GIDForName(group)
		if err != nil {
			return nil, nil, fmt.Errorf("unknown group: %q", group)
		}
		gid = &id
	}
	return uid, gid, nil
}

// ResolvePrincipal populates *user or *group from id according to table.
func ResolvePrincipal(table query.Table, id *int64, user, group *string) {
	if id == nil {
		return
	}
	switch table {
	case query.Users:
		*user = usernames.Manager.NameForUID(*id)
	case query.Groups:
		*group = usernames.Manager.NameForGID(*id)
	}
}

// BuildTopQuery builds a top-N ranking query.
func BuildTopQuery(by string, metric stats.Metric, user, group string, limit int) (query.Query, error) {
	if by == "" {
		by = "subtree"
	}
	q := query.Query{Scope: query.Subtree, OrderBy: new(query.Total(metric)), Limit: limit}
	switch by {
	case "subtree":
		q.Table = query.Prefixes
	case "prefix":
		q.Table = query.Prefixes
		q.OrderBy = new(query.Direct(metric))
	case "user":
		q.Table = query.Users
	case "group":
		q.Table = query.Groups
	case "hotspot":
		q.Table = query.Hotspots
	default:
		return query.Query{}, fmt.Errorf("unknown value for by: %q, it must be one of subtree, prefix, user, group or hotspot", by)
	}
	var err error
	if q.UID, q.GID, err = LookupIDs(user, group); err != nil {
		return query.Query{}, err
	}
	return q, nil
}

// RunChildren runs a query.Children query ordered by metric, falling back to
// direct totals if subtree totals are stale.
func RunChildren(ctx context.Context, run func(context.Context, query.Query) (query.Result, string, error), metric stats.Metric) (res query.Result, path, note string, err error) {
	q := query.Query{Scope: query.Children, OrderBy: new(query.Total(metric)), Limit: query.MaxLimit}
	res, path, err = run(ctx, q)
	if errors.Is(err, idudb.ErrStaleSubtrees) {
		note = "the children are ordered by their own files only: " + err.Error()
		q.OrderBy = new(query.Direct(metric))
		res, path, err = run(ctx, q)
	}
	return res, path, note, err
}
