// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package webui provides a read-only HTTP API and embedded web UI for
// exploring the disk usage databases maintained by idu.
package webui

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/idudb"
	"cloudeng.io/cmd/idu/summary"
	"cloudeng.io/cmd/idu/usernames"
)

// BasePath is the URL prefix under which the REST API is mounted.
const BasePath = "/api/v1"

// DefaultOpenTimeout is the default time a request waits for a locked database.
const DefaultOpenTimeout = 5 * time.Second

// ErrLocked is returned when a database cannot be opened within the open timeout.
var ErrLocked = errors.New("the database is locked, probably because an analysis is running: try again later")

// Option configures a Server.
type Option func(*options)

type options struct {
	assets      fs.FS
	openOptions []idudb.OpenOption
	openTimeout time.Duration
	defaultFS   string
	version     string
	logger      *slog.Logger
	analyzer    AnalyzeRunner
}

// WithAssets sets the filesystem used to serve the frontend static assets.
func WithAssets(assets fs.FS) Option {
	return func(o *options) {
		o.assets = assets
	}
}

// WithOpenOptions sets the options used to open databases, which should include
// idudb.WithBackendFactory.
func WithOpenOptions(opts ...idudb.OpenOption) Option {
	return func(o *options) {
		o.openOptions = append(o.openOptions, opts...)
	}
}

// WithOpenTimeout sets the time a request waits for a locked database.
func WithOpenTimeout(d time.Duration) Option {
	return func(o *options) {
		o.openTimeout = d
	}
}

// WithDefaultFilesystem sets the default filesystem by name or location.
func WithDefaultFilesystem(name string) Option {
	return func(o *options) {
		o.defaultFS = name
	}
}

// WithVersion sets the version reported by the health endpoint.
func WithVersion(v string) Option {
	return func(o *options) {
		o.version = v
	}
}

// WithLogger sets the logger used by the server.
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		o.logger = logger
	}
}

// Server serves the idu web UI and JSON API.
type Server struct {
	cfg     iduconfig.T
	opts    options
	assets  fs.FS
	mu      sync.Mutex
	dbLocks map[string]*sync.Mutex
	names   *usernames.IDManager
	analyze analyzeState
}

// NewServer constructs a Server for cfg.
func NewServer(cfg iduconfig.T, opts ...Option) *Server {
	s := &Server{
		cfg: cfg,
		opts: options{
			openTimeout: DefaultOpenTimeout,
			openOptions: []idudb.OpenOption{idudb.WithOpenProgress(io.Discard)},
			logger:      slog.Default(),
		},
		dbLocks: map[string]*sync.Mutex{},
		names:   &usernames.Manager,
	}
	for _, fn := range opts {
		fn(&s.opts)
	}
	if s.opts.assets != nil {
		s.assets = s.opts.assets
	} else {
		s.assets = FrontendAssets()
	}
	return s
}

// APIHandler returns the HTTP handler for the /api/v1 endpoints.
func (s *Server) APIHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /filesystems", s.handleFilesystems)
	mux.HandleFunc("GET /usage", s.handleUsage)
	mux.HandleFunc("GET /children", s.handleChildren)
	mux.HandleFunc("GET /top", s.handleTop)
	mux.HandleFunc("GET /errors", s.handleErrors)
	mux.HandleFunc("GET /analyze/status", s.handleAnalyzeStatus)
	mux.HandleFunc("POST /analyze/start", s.handleAnalyzeStart)
	mux.HandleFunc("POST /analyze/cancel", s.handleAnalyzeCancel)
	return mux
}

func (s *Server) dbLock(f iduconfig.Filesystem) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := f.Config().Database
	l, ok := s.dbLocks[key]
	if !ok {
		l = &sync.Mutex{}
		s.dbLocks[key] = l
	}
	return l
}

func (s *Server) withDB(ctx context.Context, f iduconfig.Filesystem, fn func(db idudb.Reader, sr *summary.Reader) error) error {
	l := s.dbLock(f)
	l.Lock()
	defer l.Unlock()
	cfg := f.Config()
	openCtx, cancel := context.WithTimeout(ctx, s.opts.openTimeout)
	defer cancel()
	db, err := idudb.Open(openCtx, cfg, s.opts.openOptions...)
	if err != nil {
		if ctx.Err() == nil && errors.Is(openCtx.Err(), context.DeadlineExceeded) {
			return fmt.Errorf("%v: %w", iduconfig.Label(f), ErrLocked)
		}
		return fmt.Errorf("failed to open the database for %v: %w", iduconfig.Label(f), err)
	}
	defer db.Close(context.WithoutCancel(ctx))
	return fn(db, summary.New(db, cfg))
}

func (s *Server) lookup(fsName, prefix string) (iduconfig.Filesystem, string, error) {
	f, err := s.selectFS(fsName, prefix)
	if err != nil {
		return nil, "", err
	}
	return iduconfig.T{Filesystems: iduconfig.Filesystems{f}}.Lookup("", prefix)
}

func (s *Server) selectFS(fsName, prefix string) (iduconfig.Filesystem, error) {
	if fsName != "" {
		if f, ok := s.cfg.ForName(fsName); ok {
			return f, nil
		}
		for _, f := range s.cfg.Filesystems {
			if samePath(f.Location(), fsName) {
				return f, nil
			}
		}
		return nil, fmt.Errorf("no filesystem named or rooted at %q is configured; configured: %s", fsName, s.labels())
	}
	if isAbs(prefix) {
		if r, ok := s.cfg.ForPrefix(prefix); ok {
			return r, nil
		}
		return nil, fmt.Errorf("%v is not within any configured filesystem: %s", prefix, s.labels())
	}
	f, _, err := s.defaultFS()
	return f, err
}

func (s *Server) defaultFS() (iduconfig.Filesystem, string, error) {
	if s.opts.defaultFS != "" {
		f, err := s.selectFS(s.opts.defaultFS, "")
		return f, "configured as the default", err
	}
	switch len(s.cfg.Filesystems) {
	case 0:
		return nil, "", fmt.Errorf("no filesystems are configured")
	case 1:
		return s.cfg.Filesystems[0], "the only filesystem configured", nil
	}
	for _, f := range s.cfg.Filesystems {
		if r, ok := f.(*iduconfig.Root); ok && isVolumeRoot(r.Root) {
			return f, "the local filesystem, its root is " + r.Root, nil
		}
	}
	return nil, "", fmt.Errorf("%w: set fs to one of: %s", iduconfig.ErrFilesystemNameRequired, s.labels())
}

func (s *Server) labels() string {
	labels := make([]string, len(s.cfg.Filesystems))
	for i, f := range s.cfg.Filesystems {
		labels[i] = iduconfig.Label(f)
	}
	return strings.Join(labels, ", ")
}

func isAbs(path string) bool {
	return filepath.IsAbs(path) || strings.HasPrefix(path, "/") || strings.HasPrefix(path, `\`)
}

func isVolumeRoot(root string) bool {
	if root == "" {
		return false
	}
	if runtime.GOOS == "windows" {
		vol := filepath.VolumeName(root)
		return vol != "" && strings.TrimPrefix(root, vol) == `\`
	}
	return root == "/"
}

func samePath(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}
