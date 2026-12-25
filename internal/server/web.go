package server

// The dashboard: static files that use the HTTP API like any other client. They
// hold no data, so they need no token.

import (
	"bytes"
	"embed"
	"net/http"
	"path"
	"time"
)

//go:embed web
var web embed.FS

// Run data is untrusted: the page may load and call only this server, and runs
// no inline script or style.
const csp = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; " +
	"base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

func dashboard(mux *http.ServeMux) {
	for pattern, name := range map[string]string{
		"GET /{$}": "index.html", "GET /app.js": "app.js", "GET /style.css": "style.css",
	} {
		data, err := web.ReadFile(path.Join("web", name))
		if err != nil {
			panic(err) // the file is part of the binary
		}
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("Content-Security-Policy", csp)
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Cache-Control", "no-cache") // a new server version has new files
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
		})
	}
}
