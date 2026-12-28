package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"

	"github.com/thelastpickle/cassandra-reaper/go/internal/logging"
)

// loggingExceptionMapperLogger is the logger of Dropwizard's LoggingExceptionMapper, which logs
// the exceptions a resource does not catch ("Error handling a request: <id>").
const loggingExceptionMapperLogger = "io.dropwizard.jersey.errors.LoggingExceptionMapper"

// The response writers below are what RGO-35 to RGO-40 answer with. Java produces three kinds
// of body, captured in testdata/java:
//   - Dropwizard's ErrorMessage, {"code":<status>,"message":"..."} with application/json, for
//     errors Jersey or Dropwizard generate (unmatched route, wrong method, uncaught exception):
//     writeError and writeStatusError;
//   - a resource's String entity sent as is, with the resource's @Produces content type
//     (application/json even for plain text such as `Cluster with name "x" not found`):
//     writeText;
//   - a JSON entity written by Jackson: writeJSON.

// errorMessage is Dropwizard's io.dropwizard.jersey.errors.ErrorMessage; its `details` field is
// omitted when empty, which it always is here.
type errorMessage struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// internalErrorMessage is Dropwizard LoggingExceptionMapper's message for an uncaught exception.
func internalErrorMessage(id uint64) string {
	return fmt.Sprintf("There was an error processing your request. It has been logged (ID %016x).", id)
}

// newErrorID is the random ID LoggingExceptionMapper puts in the message and the log line.
func newErrorID() uint64 { return rand.Uint64() } //nolint:gosec // G404: an ID to find the log line with, not a secret

// writeError answers {"code":status,"message":msg} with Content-Type application/json.
func writeError(w http.ResponseWriter, status int, msg string) {
	body, _ := marshalJSON(errorMessage{Code: status, Message: msg}) // cannot fail
	writeBody(w, status, "application/json", body)
}

// writeStatusError answers writeError with Jersey's message for a bare status,
// "HTTP <status> <reason>", e.g. "HTTP 404 Not Found".
func writeStatusError(w http.ResponseWriter, status int) {
	writeError(w, status, "HTTP "+strconv.Itoa(status)+" "+http.StatusText(status))
}

// writeInternalError is Dropwizard's answer to an exception a resource does not catch: it logs
// err with a new ID to logger (which the caller names loggingExceptionMapperLogger) and answers
// 500 {"code":500,"message":"There was an error processing your request. It has been logged
// (ID …)."}.
func writeInternalError(w http.ResponseWriter, logger *slog.Logger, err error) {
	id := newErrorID()
	logger.Error(fmt.Sprintf("Error handling a request: %016x", id), "error", err)
	writeError(w, http.StatusInternalServerError, internalErrorMessage(id))
}

// writeText answers body as is with the given Content-Type.
func writeText(w http.ResponseWriter, status int, contentType, body string) {
	writeBody(w, status, contentType, []byte(body))
}

// writeJSON answers v as JSON the way Jackson writes it: no HTML escaping, no trailing newline.
// If v cannot be marshalled, it logs the error and answers Dropwizard's 500 instead.
func writeJSON(w http.ResponseWriter, status int, v any) error {
	body, err := marshalJSON(v)
	if err != nil {
		writeInternalError(w, logging.For(loggingExceptionMapperLogger), err)
		return err
	}
	writeBody(w, status, "application/json", body)
	return nil
}

func marshalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func writeBody(w http.ResponseWriter, status int, contentType string, body []byte) {
	h := w.Header()
	h.Set("Content-Type", contentType)
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body) //nolint:gosec // G705: every caller passes application/json or text/plain, never HTML
}
