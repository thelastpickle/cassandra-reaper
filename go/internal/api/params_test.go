package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestParams_optStringGoExtra(t *testing.T) {
	for _, tc := range []struct {
		query   string
		want    string
		present bool
	}{
		{"", "", false},
		{"seedHost=", "", false}, // captured: an empty value counts as absent
		{"seedHost=a", "a", true},
		{"seedHost=a&seedHost=b", "a", true},
		{"seedHost=&seedHost=b", "", false}, // Jersey takes the first value
		{"seedHost=%20", " ", true},
	} {
		v, _ := url.ParseQuery(tc.query)
		got, present := optString(v, "seedHost")
		if got != tc.want || present != tc.present {
			t.Errorf("optString(%q) = %q, %v; want %q, %v", tc.query, got, present, tc.want, tc.present)
		}
	}
}

func TestParams_optIntGoExtra(t *testing.T) {
	// Java's Integer.valueOf, checked against the live Java server: "+12" parses, " 12" and
	// 2147483648 do not.
	for _, tc := range []struct {
		raw              string
		want             int
		present, wantOK bool
	}{
		{"", 0, false, true},
		{"12", 12, true, true},
		{"+12", 12, true, true},
		{"-12", -12, true, true},
		{" 12", 0, true, false},
		{"12 ", 0, true, false},
		{"abc", 0, true, false},
		{"2147483647", 2147483647, true, true},
		{"2147483648", 0, true, false},
		{"-2147483648", -2147483648, true, true},
		{"-2147483649", 0, true, false},
		{"1.5", 0, true, false},
	} {
		v := url.Values{"limit": {tc.raw}}
		got, present, ok := optInt(v, "limit")
		if got != tc.want || present != tc.present || ok != tc.wantOK {
			t.Errorf("optInt(%q) = %d, %v, %v; want %d, %v, %v", tc.raw, got, present, ok, tc.want, tc.present, tc.wantOK)
		}
	}
	if _, present, ok := optInt(url.Values{}, "limit"); present || !ok {
		t.Errorf("absent: present %v ok %v", present, ok)
	}
	if got, _, ok := optInt(url.Values{"limit": {"3", "abc"}}, "limit"); got != 3 || !ok {
		t.Errorf("first value: %d %v", got, ok)
	}
}

func TestParams_optBoolGoExtra(t *testing.T) {
	for _, tc := range []struct {
		query         string
		want, present bool
	}{
		{"", false, false},
		{"force=true", true, true},
		{"force=TRUE", true, true},
		{"force=True", true, true},
		{"force=maybe", false, true},
		{"force=", false, true},
		{"force=1", false, true},
	} {
		v, _ := url.ParseQuery(tc.query)
		got, present := optBool(v, "force")
		if got != tc.want || present != tc.present {
			t.Errorf("optBool(%q) = %v, %v; want %v, %v", tc.query, got, present, tc.want, tc.present)
		}
	}
}

func TestParams_formValuesGoExtra(t *testing.T) {
	post := func(contentType, body string) *http.Request {
		r := httptest.NewRequest("POST", "/cluster/auth?seedHost=fromquery", strings.NewReader(body))
		if contentType != "" {
			r.Header.Set("Content-Type", contentType)
		}
		return r
	}

	w := httptest.NewRecorder()
	v, ok := formValues(w, post("application/x-www-form-urlencoded", "seedHost=a&jmxPort=1"))
	if !ok || v.Get("seedHost") != "a" || v.Get("jmxPort") != "1" {
		t.Errorf("form: %v %v", v, ok)
	}

	w = httptest.NewRecorder()
	v, ok = formValues(w, post("application/x-www-form-urlencoded; charset=UTF-8", "jmxPort=1"))
	if !ok || v.Get("seedHost") != "" {
		t.Errorf("the query string is not a form parameter: %v %v", v, ok)
	}

	// Captured: no Content-Type or a non-form type is Jersey's 415.
	for _, ct := range []string{"", "application/json", "text/plain"} {
		w = httptest.NewRecorder()
		if _, ok := formValues(w, post(ct, "{}")); ok {
			t.Errorf("%q accepted", ct)
		}
		if w.Code != 415 || w.Body.String() != `{"code":415,"message":"HTTP 415 Unsupported Media Type"}` {
			t.Errorf("%q: %d %s", ct, w.Code, w.Body)
		}
	}

	w = httptest.NewRecorder()
	if _, ok := formValues(w, post("application/x-www-form-urlencoded", "a=%zz")); ok || w.Code != 400 {
		t.Errorf("bad form: %v %d", ok, w.Code)
	}
	if w.Body.String() != `{"code":400,"message":"HTTP 400 Bad Request"}` {
		t.Errorf("bad form body %s", w.Body)
	}
}
