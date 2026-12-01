// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"embed"
	"io/fs"

	"cloudeng.io/webapp/webassets"
)

//go:embed all:frontend/dist
var frontendFS embed.FS

// FrontendAssets returns the embedded frontend assets, or a live-reloading
// filesystem when webassets.WithReloading is passed in opts.
func FrontendAssets(opts ...webassets.AssetsOption) fs.FS {
	return webassets.NewAssets("frontend/dist", frontendFS, opts...)
}
