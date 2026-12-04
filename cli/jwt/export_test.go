// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package jwt

import (
	"context"
	"io"
	"net/http"

	"cloudeng.io/cmd/idu/internal/cli"
)

// NewForTest returns Commands writing stdout to out and stderr to errOut.
func NewForTest(env *cli.Env, out io.Writer) *Commands {
	return &Commands{env: env, stdout: out, stderr: io.Discard}
}

// NewWithStderrForTest returns Commands writing stdout to out and stderr to errOut.
func NewWithStderrForTest(env *cli.Env, out, errOut io.Writer) *Commands {
	return &Commands{env: env, stdout: out, stderr: errOut}
}

// OneShotHandlerForTest exposes oneShotHandler.
func OneShotHandlerForTest(next http.Handler, cancel context.CancelFunc) http.Handler {
	return oneShotHandler(next, cancel)
}
