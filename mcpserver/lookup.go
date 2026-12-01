// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package mcpserver

import (
	"cloudeng.io/cmd/idu/iduconfig"
	"cloudeng.io/cmd/idu/internal/apiquery"
)

// lookup returns the filesystem to use for a tool call, see selectFS, and
// the location within it specified by prefix: an empty prefix refers to
// the entire filesystem, a relative one is relative to its root.
func (s *Server) lookup(fs, prefix string) (iduconfig.Filesystem, string, error) {
	return apiquery.Lookup(s.cfg, s.opts.defaultFS, fs, prefix)
}

// defaultFS returns the filesystem used when a tool call specifies neither
// a filesystem nor an absolute prefix and a description of why it is the
// default. It is, in order of preference: the one named by
// WithDefaultFilesystem, the only one configured, or the local filesystem,
// ie. the one whose root is / (or a volume such as C:\ on Windows).
func (s *Server) defaultFS() (iduconfig.Filesystem, string, error) {
	return apiquery.DefaultFS(s.cfg, s.opts.defaultFS)
}
