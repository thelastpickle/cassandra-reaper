package api

import (
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Jersey's parameter rules for the resources' Optional<…> parameters, checked against a live
// Java Reaper (testdata/java/cluster):
//   - only the first value of a repeated parameter counts;
//   - an empty value is an absent parameter (seedHost=, jmxPort=, limit=);
//   - a value that fails conversion is Jersey's 404 for a @QueryParam and 400 for a
//     @FormParam; the caller writes writeStatusError(w, 404 or 400);
//   - @FormParam reads the request body only, and needs a form Content-Type (else 415).

// optString is Optional<String>: the first value, absent when missing or empty.
func optString(v url.Values, name string) (string, bool) {
	vs := v[name]
	if len(vs) == 0 || vs[0] == "" {
		return "", false
	}
	return vs[0], true
}

// optInt is Optional<Integer>: Java's Integer.valueOf on the first value (a leading + or -,
// ASCII digits, 32-bit range). present is false when the parameter is missing or empty; ok is
// false when it is present and does not parse.
func optInt(v url.Values, name string) (n int, present, ok bool) {
	raw, present := optString(v, name)
	if !present {
		return 0, false, true
	}
	i, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, true, false
	}
	return int(i), true, true
}

// optBool is Optional<Boolean>: Boolean.valueOf on the first value, true only for "true" in
// any case. It never fails; an empty value is present and false.
func optBool(v url.Values, name string) (value, present bool) {
	vs := v[name]
	if len(vs) == 0 {
		return false, false
	}
	return strings.EqualFold(vs[0], "true"), true
}

// formValues returns the body's form parameters for a @FormParam resource method. Without an
// application/x-www-form-urlencoded body it answers Jersey's 415, and on a malformed body
// Jersey's 400, and returns false.
//
// Deviation: Java answers a multipart/form-data body with a 500; Go answers 415.
func formValues(w http.ResponseWriter, r *http.Request) (url.Values, bool) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-www-form-urlencoded" {
		writeStatusError(w, http.StatusUnsupportedMediaType)
		return nil, false
	}
	if err := r.ParseForm(); err != nil {
		writeStatusError(w, http.StatusBadRequest)
		return nil, false
	}
	return r.PostForm, true
}
