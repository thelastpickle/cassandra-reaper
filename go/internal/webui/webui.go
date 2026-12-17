// Package webui embeds the built web UI (src/ui, built by `make ui` into dist/) and serves it
// at /webui the way Dropwizard's AssetsBundle("/assets/", "/webui", "index.html") does in
// ReaperApplication.initialize. api.New registers Handler behind auth.WebuiFilter.
//
// Without a UI build, dist holds only the committed .gitkeep and the committed placeholder
// index.html and login.html (placeholder/) are served, so `go build` needs no node. `make ui`
// only replaces dist's contents, so it never modifies a tracked file.
package webui

// Java member                          | Go member     | Notes
// -------------------------------------|---------------|------------------------------------------
// AssetsBundle("/assets/", "/webui",…) | Handler       | Root and index file fixed.
// AssetServlet.doGet                   | handler       | Ranges and gzip are not implemented.
// AssetServlet.isCachedClientSide      | notModified   |

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"io/fs"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"
)

//go:embed all:dist
var dist embed.FS

//go:embed placeholder
var placeholder embed.FS

// gitkeep keeps dist in git (go:embed refuses an empty directory); it is never served.
const gitkeep = ".gitkeep"

// prefix is the URL path the UI is served under.
const prefix = "/webui"

// Handler serves the embedded UI for requests whose path is /webui or under /webui/. Its
// Last-Modified is the time Handler is called.
func Handler() http.Handler {
	built, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err) // the embed pattern guarantees dist exists
	}
	fallback, err := fs.Sub(placeholder, "placeholder")
	if err != nil {
		panic(err) // the embed pattern guarantees placeholder exists
	}
	h, err := newHandler(pickUI(built, fallback), time.Now())
	if err != nil {
		panic(err) // the placeholder index.html is committed
	}
	return h
}

// pickUI is the UI build in dist when there is one (it has an index.html), else placeholder.
func pickUI(dist, placeholder fs.FS) fs.FS {
	if _, err := fs.Stat(dist, "index.html"); err == nil {
		return dist
	}
	return placeholder
}

type asset struct {
	content     []byte
	contentType string
	etag        string
}

type handler struct {
	assets       map[string]asset // by slash-separated path relative to the root
	lastModified time.Time
	lastModHdr   string
}

// newHandler reads every file of fsys once. Deviations from AssetServlet, both opaque to
// clients: the ETag is the first 8 hex digits of the content's SHA-256 (Java: a murmur3 hash),
// and Last-Modified is modTime truncated to seconds (Java: the jar entry's time; embed keeps no
// modification times).
func newHandler(fsys fs.FS, modTime time.Time) (*handler, error) {
	h := &handler{assets: map[string]asset{}, lastModified: modTime.UTC().Truncate(time.Second)}
	h.lastModHdr = h.lastModified.Format(http.TimeFormat)
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || p == gitkeep {
			return err
		}
		b, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		h.assets[p] = asset{
			content:     b,
			contentType: contentType(p),
			etag:        `"` + hex.EncodeToString(sum[:4]) + `"`,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if _, ok := h.assets["index.html"]; !ok {
		return nil, errors.New("webui: no index.html")
	}
	return h, nil
}

// mediaTypes are Jetty's types for the extensions a UI build contains. Text types get
// ";charset=utf-8" appended, without a space, as AssetServlet and Jetty write it.
var mediaTypes = map[string]string{
	".html":  "text/html",
	".htm":   "text/html",
	".js":    "text/javascript",
	".css":   "text/css",
	".txt":   "text/plain",
	".json":  "application/json",
	".map":   "application/json",
	".svg":   "image/svg+xml",
	".png":   "image/png",
	".jpg":   "image/jpeg",
	".jpeg":  "image/jpeg",
	".gif":   "image/gif",
	".ico":   "image/x-icon",
	".woff":  "application/font-woff",
	".woff2": "font/woff2",
	".ttf":   "application/x-font-ttf",
	".eot":   "application/vnd.ms-fontobject",
}

// contentType is the Content-Type for a file name. An unknown extension gets AssetServlet's
// default, text/html with UTF-8.
func contentType(name string) string {
	mt, ok := mediaTypes[strings.ToLower(path.Ext(name))]
	if !ok {
		mt = "text/html"
	}
	if strings.HasPrefix(mt, "text/") || mt == "application/json" {
		mt += ";charset=utf-8"
	}
	return mt
}

// ServeHTTP answers GET and HEAD (the router sends no other method). The path after /webui:
// empty or "/" is index.html; another path ending in "/" (a directory) and a missing file are
// 404 with an empty body, as AssetServlet answers them.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, ok := strings.CutPrefix(r.URL.Path, prefix)
	if !ok || (rest != "" && !strings.HasPrefix(rest, "/")) {
		notFound(w)
		return
	}
	name := strings.TrimPrefix(rest, "/")
	if name == "" {
		name = "index.html"
	}
	a, ok := h.assets[name]
	if !ok { // also a directory: assets holds files only
		notFound(w)
		return
	}
	hdr := w.Header()
	hdr.Set("Last-Modified", h.lastModHdr)
	hdr.Set("ETag", a.etag)
	if h.notModified(r, a) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	hdr.Set("Content-Type", a.contentType)
	hdr.Set("Content-Length", strconv.Itoa(len(a.content)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(a.content)
	}
}

// notModified is AssetServlet.isCachedClientSide: If-None-Match equal to the ETag, or
// If-Modified-Since not before Last-Modified.
func (h *handler) notModified(r *http.Request, a asset) bool {
	if r.Header.Get("If-None-Match") == a.etag {
		return true
	}
	if ims := r.Header.Get("If-Modified-Since"); ims != "" {
		if t, err := http.ParseTime(ims); err == nil && !t.Before(h.lastModified) {
			return true
		}
	}
	return false
}

func notFound(w http.ResponseWriter) {
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusNotFound)
}
