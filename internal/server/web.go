package server

// The dashboard: static files that use the HTTP API like any other client. They
// hold no data, so they need no token.

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"
)

//go:embed web
var web embed.FS

// Run data is untrusted: the page may load and call only this server, and runs
// no inline script or style.
const csp = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src data:; font-src 'self'; " +
	"base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

func dashboard(mux *http.ServeMux) {
	err := fs.WalkDir(web, "web", func(file string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := web.ReadFile(file)
		if err != nil {
			return err
		}
		name := strings.TrimPrefix(file, "web/")
		tag := fmt.Sprintf(`"%x"`, sha256.Sum256(data))
		pattern := "GET /" + name
		if name == "index.html" {
			pattern = "GET /{$}"
		}
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			if path.Ext(name) == ".woff2" {
				h.Set("Content-Type", "font/woff2") // not every system knows the extension
			}
			h.Set("Content-Security-Policy", csp)
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Cache-Control", "no-cache") // a new server version has new files
			h.Set("ETag", tag)                 // so an unchanged file is not sent again
			http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(data))
		})
		return nil
	})
	if err != nil {
		panic(err) // the files are part of the binary
	}
}
