// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"context"
	"io"
	"net/http"

	"cloudeng.io/cmd/idu/internal/cli"
)

// NewForTest returns Commands writing stderr to w.
func NewForTest(env *cli.Env, w io.Writer) *Commands {
	return &Commands{env: env, stderr: w}
}

// BuildHandlerForTest exposes buildHandler for integration tests.
func (c *Commands) BuildHandlerForTest(ctx context.Context, fl *Flags, addr string, exit func()) (http.Handler, error) {
	_, h, err := c.buildHandler(ctx, c.env.Config, fl, addr, exit)
	return h, err
}

// BrowserURLForTest exposes browserURL.
var BrowserURLForTest = browserURL
