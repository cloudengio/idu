// Copyright 2026 cloudeng llc. All rights reserved.
// Use of this source code is governed by the Apache-2.0
// license that can be found in the LICENSE file.

package webui

import (
	"io/fs"
	"net/http"
	"path"
	"strings"

	"cloudeng.io/webapp/webassets"
)

// Handler returns the root http.Handler serving /api/v1/ and the embedded SPA.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(BasePath+"/", http.StripPrefix(BasePath, s.APIHandler()))
	mux.Handle("/", spaHandler(s.assets))
	return mux
}

func spaHandler(assets fs.FS) http.Handler {
	fileServer := http.FileServer(http.FS(assets))
	fallback := http.FileServer(webassets.NewSameFileHTTPFilesystem(assets, "index.html"))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if p == "" || p == "." {
			p = "index.html"
		}
		if _, err := fs.Stat(assets, p); err == nil {
			fileServer.ServeHTTP(w, r)
			return
		}
		if strings.Contains(path.Base(p), ".") {
			http.NotFound(w, r)
			return
		}
		fallback.ServeHTTP(w, r)
	})
}
