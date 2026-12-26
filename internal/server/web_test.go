package server

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
)

func TestDashboardAssets(t *testing.T) {
	h := New(nil, nil, Tokens{Admin: "secret"}, nil).Handler()
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	kinds := map[string]string{".html": "text/html", ".js": "text/javascript", ".css": "text/css",
		".woff2": "font/woff2", ".txt": "text/plain"}
	for _, want := range []string{"default-src 'none'", "script-src 'self'", "style-src 'self'", "font-src 'self'"} {
		if !strings.Contains(csp, want) {
			t.Errorf("CSP lacks %q", want)
		}
	}
	files := 0
	err := fs.WalkDir(web, "web", func(file string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		files++
		url := strings.TrimPrefix(file, "web")
		if url == "/index.html" {
			url = "/"
		}
		w := get(url)
		kind, known := kinds[path.Ext(file)]
		if !known || w.Code != http.StatusOK || !strings.HasPrefix(w.Header().Get("Content-Type"), kind) || w.Body.Len() == 0 {
			t.Errorf("%s: %d %q, %d bytes", url, w.Code, w.Header().Get("Content-Type"), w.Body.Len())
		}
		if got := w.Header().Get("Content-Security-Policy"); got != csp {
			t.Errorf("%s: CSP %q", url, got)
		}
		// the tag is of the content, so changed content has a new one
		if got, want := w.Header().Get("ETag"), fmt.Sprintf(`"%x"`, sha256.Sum256(w.Body.Bytes())); got != want {
			t.Errorf("%s: ETag %s, content %s", url, got, want)
		}
		// run data must only ever become text
		for _, sink := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "createContextualFragment",
			"parseFromString", "setHTML", "srcdoc", "document.write", "eval(", "new Function"} {
			if strings.Contains(w.Body.String(), sink) {
				t.Errorf("%s uses %s", url, sink)
			}
		}
		return nil
	})
	if err != nil || files == 0 {
		t.Fatalf("%d files, %v", files, err)
	}
	// an unchanged file is not sent again
	tag := get("/archivo.woff2").Header().Get("ETag")
	again := httptest.NewRequest(http.MethodGet, "/archivo.woff2", nil)
	again.Header.Set("If-None-Match", tag)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, again)
	if tag == "" || w.Code != http.StatusNotModified || w.Body.Len() != 0 {
		t.Errorf("font again: tag %q, %d, %d bytes", tag, w.Code, w.Body.Len())
	}
	for name, want := range map[string]string{"Content-Security-Policy": csp, "X-Content-Type-Options": "nosniff",
		"Referrer-Policy": "no-referrer", "Cache-Control": "no-cache", "ETag": tag} {
		if got := w.Header().Get(name); got != want {
			t.Errorf("font again: %s %q", name, got)
		}
	}
	// a tag of other content gets the file and its tag
	again.Header.Set("If-None-Match", `"old"`)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, again)
	if w.Code != http.StatusOK || w.Body.Len() == 0 || w.Header().Get("ETag") != tag {
		t.Errorf("font changed: %d, %d bytes, tag %q", w.Code, w.Body.Len(), w.Header().Get("ETag"))
	}
	if w := get("/nothing"); w.Code != http.StatusNotFound {
		t.Errorf("/nothing: %d", w.Code)
	}
}
