package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const MaxRequestBytes = 1 << 20

func NewHandler(p *Pool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/tasks", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, 405, "method not allowed")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
		var req struct {
			Text string `json:"text"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			writeDecodeError(w, err)
			return
		}
		if err := decoder.Decode(new(any)); err != io.EOF {
			writeDecodeError(w, err)
			return
		}
		task, err := p.CreateAndSubmit(r.Context(), req.Text)
		if err != nil {
			switch {
			case errors.Is(err, ErrInvalidInput):
				writeError(w, 400, err.Error())
			case errors.Is(err, ErrQueueFull), errors.Is(err, ErrStopped):
				writeError(w, 503, err.Error())
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				writeError(w, 408, err.Error())
			default:
				writeError(w, 500, "internal error")
			}
			return
		}
		w.Header().Set("Location", "/tasks/"+strconv.FormatUint(task.ID, 10))
		writeJSON(w, 202, struct {
			ID    uint64    `json:"id"`
			State TaskState `json:"status"`
		}{task.ID, task.State})
	})
	mux.HandleFunc("/tasks/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, 405, "method not allowed")
			return
		}
		id, err := strconv.ParseUint(strings.TrimPrefix(r.URL.Path, "/tasks/"), 10, 64)
		if err != nil || id == 0 {
			writeError(w, 400, "invalid task id")
			return
		}
		task, err := p.Get(id)
		if err != nil {
			writeError(w, 404, err.Error())
			return
		}
		writeJSON(w, 200, task)
	})
	return mux
}
func writeDecodeError(w http.ResponseWriter, err error) {
	var sizeError *http.MaxBytesError
	if errors.As(err, &sizeError) {
		writeError(w, 413, "request body too large")
		return
	}
	writeError(w, 400, "invalid JSON: expected one object with a text string")
}
func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
