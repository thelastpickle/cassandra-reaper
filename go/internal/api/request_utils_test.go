package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequestUtils_testIsOptionsRequestInvalidInputReturnsFalse(t *testing.T) {
	if isOptionsRequest(nil) {
		t.Error("isOptionsRequest(nil) = true")
	}
}

func TestRequestUtils_testIsOptionsRequestOptionsServletInputReturnsTrue(t *testing.T) {
	if !isOptionsRequest(httptest.NewRequest(http.MethodOptions, "/", nil)) {
		t.Error("isOptionsRequest(OPTIONS) = false")
	}
}

// Java's name; it asserts false for GET.
func TestRequestUtils_testIsOptionsRequestGetServletInputReturnsTrue(t *testing.T) {
	if isOptionsRequest(httptest.NewRequest(http.MethodGet, "/", nil)) {
		t.Error("isOptionsRequest(GET) = true")
	}
}

func TestRequestUtils_isOptionsRequestIgnoresCaseGoExtra(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Method = "options"
	if !isOptionsRequest(r) {
		t.Error(`isOptionsRequest("options") = false`)
	}
}
