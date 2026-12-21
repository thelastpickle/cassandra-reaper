// Package webui embeds the committed web UI sources (ui/: plain HTML, CSS and ES modules, no
// build step) and serves them at /webui the way Dropwizard's AssetsBundle("/assets/", "/webui",
// "index.html") does in ReaperApplication.initialize. api.New registers Handler behind
// auth.WebuiFilter.
package webui

// Java member                          | Go member     | Notes
// -------------------------------------|---------------|------------------------------------------
// AssetsBundle("/assets/", "/webui",…) | Handler       | Root and index file fixed.
// AssetServlet.doGet                   | handler       | Ranges and gzip are not implemented; /webui redirects to webui/.
// AssetServlet.isCachedClientSide      | notModified   |

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"html"
	"io/fs"
	"net/http"
	"path"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

//go:embed all:ui
var ui embed.FS

// prefix is the URL path the UI is served under.
const prefix = "/webui"

// BuildInfo is what index.html reports through its reaper-* meta tags; empty means unknown.
type BuildInfo struct{ Version, GitSHA, BuildDate string }

// fill replaces the {{VERSION}}, {{GIT_SHA}} and {{BUILD_DATE}} placeholders, HTML-escaped.
func fill(b []byte, info BuildInfo) []byte {
	return []byte(strings.NewReplacer(
		"{{VERSION}}", html.EscapeString(info.Version),
		"{{GIT_SHA}}", html.EscapeString(info.GitSHA),
		"{{BUILD_DATE}}", html.EscapeString(info.BuildDate),
	).Replace(string(b)))
}

// Handler serves the embedded UI for requests whose path is /webui or under /webui/. Its
// Last-Modified is the time Handler is called. version fills index.html; the git revision and
// date come from the binary's build info.
func Handler(version string) http.Handler {
	info := BuildInfo{Version: version}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				info.GitSHA = s.Value
			case "vcs.time":
				info.BuildDate = s.Value
			}
		}
	}
	sub, err := fs.Sub(ui, "ui")
	if err != nil {
		panic(err) // the embed pattern guarantees ui exists
	}
	h, err := newHandler(sub, time.Now(), info)
	if err != nil {
		panic(err) // ui/index.html is committed
	}
	return h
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
func newHandler(fsys fs.FS, modTime time.Time, info BuildInfo) (*handler, error) {
	h := &handler{assets: map[string]asset{}, lastModified: modTime.UTC().Truncate(time.Second)}
	h.lastModHdr = h.lastModified.Format(http.TimeFormat)
	err := fs.WalkDir(fsys, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		if p == "index.html" {
			b = fill(b, info)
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
// empty is a 302 to the relative location webui/; "/" is index.html; another path ending in "/"
// (a directory) and a missing file are 404 with an empty body, as AssetServlet answers them.
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rest, ok := strings.CutPrefix(r.URL.Path, prefix)
	if !ok || (rest != "" && !strings.HasPrefix(rest, "/")) {
		notFound(w)
		return
	}
	if rest == "" {
		// Deviation (decision 2026-12-20): AssetServlet serves index.html at /webui, where its
		// relative css/ and js/ paths miss. The relative Location keeps a URL prefix in front;
		// http.Redirect would make it absolute.
		w.Header().Set("Location", "webui/")
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusFound)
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
	hdr.Set("Cache-Control", "no-cache")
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
