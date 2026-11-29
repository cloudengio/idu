// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

// Package apiquery provides filesystem lookup and query helpers shared by the
// mcpserver and webui packages.
package apiquery

import (
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"

	"cloudeng.io/cmd/idu/iduconfig"
)

// ErrUnknownFilesystem is returned when a request names, or refers to a
// prefix within, a filesystem that is not configured.
var ErrUnknownFilesystem = errors.New("unknown filesystem")

// Lookup returns the filesystem selected for fsName and prefix, and the
// cleaned path within it.
func Lookup(cfg iduconfig.T, defaultFS, fsName, prefix string) (iduconfig.Filesystem, string, error) {
	f, err := SelectFS(cfg, defaultFS, fsName, prefix)
	if err != nil {
		return nil, "", err
	}
	// Resolve prefix within f alone, which need not have a name.
	return iduconfig.T{Filesystems: iduconfig.Filesystems{f}}.Lookup("", prefix)
}

// SelectFS selects the configured filesystem to use:
//  1. fsName, if set, matches a filesystem by name or location;
//  2. otherwise an absolute prefix selects the filesystem with the longest
//     matching root;
//  3. otherwise DefaultFS is used.
func SelectFS(cfg iduconfig.T, defaultFS, fsName, prefix string) (iduconfig.Filesystem, error) {
	if fsName != "" {
		if f, ok := cfg.ForName(fsName); ok {
			return f, nil
		}
		for _, f := range cfg.Filesystems {
			if samePath(f.Location(), fsName) {
				return f, nil
			}
		}
		return nil, fmt.Errorf("%w: no filesystem named, or with the root, %q is configured; configured filesystems: %s", ErrUnknownFilesystem, fsName, Labels(cfg))
	}
	if isAbs(prefix) {
		if r, ok := cfg.ForPrefix(prefix); ok {
			return r, nil
		}
		return nil, fmt.Errorf("%w: %v is not within any of the configured filesystems: %s", ErrUnknownFilesystem, prefix, Labels(cfg))
	}
	f, _, err := DefaultFS(cfg, defaultFS)
	return f, err
}

// DefaultFS returns the default filesystem and a description of why it was
// chosen: defaultFS if set, the sole configured filesystem, or the local root
// filesystem.
func DefaultFS(cfg iduconfig.T, defaultFS string) (iduconfig.Filesystem, string, error) {
	if defaultFS != "" {
		f, err := SelectFS(cfg, "", defaultFS, "")
		return f, "configured as the default", err
	}
	switch len(cfg.Filesystems) {
	case 0:
		return nil, "", fmt.Errorf("%w: no filesystems are configured", ErrUnknownFilesystem)
	case 1:
		return cfg.Filesystems[0], "the only filesystem configured", nil
	}
	for _, f := range cfg.Filesystems {
		if r, ok := f.(*iduconfig.Root); ok && isVolumeRoot(r.Root) {
			return f, "the local filesystem, its root is " + r.Root, nil
		}
	}
	return nil, "", fmt.Errorf("%w and none of them is the local filesystem, ie. has a root of /: set fs to one of: %s, or use an absolute prefix", iduconfig.ErrFilesystemNameRequired, Labels(cfg))
}

// Labels returns a comma-separated list of the configured filesystem labels.
func Labels(cfg iduconfig.T) string {
	labels := make([]string, len(cfg.Filesystems))
	for i, f := range cfg.Filesystems {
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
	c := filepath.Clean(root)
	return filepath.Dir(c) == c
}

func samePath(a, b string) bool {
	ca, cb := filepath.Clean(a), filepath.Clean(b)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(ca, cb)
	}
	return ca == cb
}
