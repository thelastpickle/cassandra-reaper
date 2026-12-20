// Package webui embeds and serves the committed web UI under ui/: a no-build Preact + htm app
// (index.html with hash routes, login.html, js/ screens, components and lib, css/app.css, and the
// one vendored file js/vendor/preact-htm.js, see VENDOR.md), plus small redirect pages for the old
// page names. There is no node build. It has no Java package counterpart: the Java server served
// a node build of src/ui as Dropwizard assets.
package webui
