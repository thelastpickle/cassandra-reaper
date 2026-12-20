package webui

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"testing"
)

// preactHTMSHA256 pins ui/js/vendor/preact-htm.js (htm 3.1.1, preact/standalone.module.js).
const preactHTMSHA256 = "72284e8e9079c87817145df1110f74e8a2aa040b2fc384922e18dfcb46fc1fd7"

func TestVendoredPreactHash(t *testing.T) {
	data, err := ui.ReadFile("ui/js/vendor/preact-htm.js")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if got := hex.EncodeToString(sum[:]); got != preactHTMSHA256 {
		t.Errorf("preact-htm.js sha256 = %s, want %s", got, preactHTMSHA256)
	}
	entries, err := fs.ReadDir(ui, "ui/js/vendor")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "preact-htm.js" {
			t.Errorf("unexpected file in ui/js/vendor: %s", e.Name())
		}
	}
}
