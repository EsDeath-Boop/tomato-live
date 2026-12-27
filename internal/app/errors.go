package app

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

type APIError struct {
	Code      string   `json:"code"`
	Message   string   `json:"message"`
	Details   []string `json:"details,omitempty"`
	RequestID string   `json:"request_id,omitempty"`
}

type errorEnvelope struct {
	Error APIError `json:"error"`
}

type httpError struct {
	status int
	code   string
	msg    string
	detail []string
}

func (e *httpError) Error() string { return e.code + ": " + e.msg }

func errf(status int, code, msg string, details ...string) *httpError {
	return &httpError{status: status, code: code, msg: msg, detail: details}
}

// Common errors, kept as constructors so codes stay spelled consistently.
func errBadRequest(msg string, details ...string) *httpError {
	return errf(http.StatusBadRequest, "VALIDATION_FAILED", msg, details...)
}
func errUnauthorized(msg string) *httpError {
	return errf(http.StatusUnauthorized, "UNAUTHENTICATED", msg)
}
func errForbidden(msg string) *httpError {
	return errf(http.StatusForbidden, "FORBIDDEN", msg)
}
func errNotFound(what string) *httpError {
	return errf(http.StatusNotFound, "NOT_FOUND", what+" not found")
}
func errConflict(code, msg string) *httpError {
	return errf(http.StatusConflict, code, msg)
}
func errInternal(msg string) *httpError {
	return errf(http.StatusInternalServerError, "INTERNAL_ERROR", msg)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if body != nil {
		if err := json.NewEncoder(w).Encode(body); err != nil {
			slog.Error("write json", "err", err)
		}
	}
}

func writeErr(w http.ResponseWriter, r *http.Request, err error) {
	reqID := requestID(r.Context())
	he, ok := err.(*httpError)
	if !ok {
		slog.Error("unhandled error", "err", err, "request_id", reqID, "path", r.URL.Path)
		he = errInternal("something went wrong")
	}
	if he.status >= 500 {
		slog.Error("server error", "code", he.code, "err", he.msg, "request_id", reqID, "path", r.URL.Path)
	}
	writeJSON(w, he.status, errorEnvelope{Error: APIError{
		Code:      he.code,
		Message:   he.msg,
		Details:   he.detail,
		RequestID: reqID,
	}})
}

func decodeJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return errBadRequest("request body is required")
	}
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err := dec.Decode(dst); err != nil {
		return errBadRequest("request body is not valid JSON", err.Error())
	}
	return nil
}

// validator accumulates field problems so one response can report them all.
type validator struct{ problems []string }

func (v *validator) check(ok bool, problem string) {
	if !ok {
		v.problems = append(v.problems, problem)
	}
}

func (v *validator) latlng(lat, lng float64, field string) {
	v.check(lat >= -90 && lat <= 90, field+".lat must be between -90 and 90")
	v.check(lng >= -180 && lng <= 180, field+".lng must be between -180 and 180")
	v.check(!(lat == 0 && lng == 0), field+" must not be the null island (0,0)")
}

func (v *validator) err() error {
	if len(v.problems) == 0 {
		return nil
	}
	return errBadRequest("request failed validation", v.problems...)
}
