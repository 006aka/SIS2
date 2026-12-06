package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func request(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	h.ServeHTTP(w, r)
	return w
}
func decodeTask(t *testing.T, w *httptest.ResponseRecorder) Task {
	t.Helper()
	var task Task
	if err := json.Unmarshal(w.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	return task
}
func expectStatus(t *testing.T, w *httptest.ResponseRecorder, want int) {
	t.Helper()
	if w.Code != want {
		t.Fatalf("status = %d, want %d; body = %s", w.Code, want, w.Body.String())
	}
	if w.Header().Get("Content-Type") != "application/json" {
		t.Fatal("expected JSON")
	}
}
func TestHTTPCreateAndRetrieve(t *testing.T) {
	p := NewTextPool()
	defer p.Shutdown()
	h := NewHandler(p)
	w := request(h, "POST", "/tasks", `{"text":"hello Go hello"}`)
	expectStatus(t, w, 202)
	task := decodeTask(t, w)
	if task.ID == 0 || task.State != StateQueued {
		t.Fatalf("bad creation response: %+v", task)
	}
	path := fmt.Sprintf("/tasks/%d", task.ID)
	if w.Header().Get("Location") != path {
		t.Fatal("incorrect Location")
	}
	p.Shutdown()
	w = request(h, "GET", path, "")
	expectStatus(t, w, 200)
	got := decodeTask(t, w)
	want := AnalysisResult{Words: 3, Characters: 14, UniqueWords: 2}
	if got.ID != task.ID || got.Input != "hello Go hello" || got.State != StateCompleted || got.Result == nil || *got.Result != want {
		t.Fatalf("unexpected task: %+v", got)
	}
}
func TestHTTPInvalidRequests(t *testing.T) {
	p := NewTextPool()
	defer p.Shutdown()
	h := NewHandler(p)
	for _, body := range []string{`{"text":"   "}`, `{`, `{"text":5}`, `{}`, `null`, `{"text":"ok"}{}`, `{"text":"ok","unknown":1}`} {
		w := request(h, "POST", "/tasks", body)
		expectStatus(t, w, 400)
		var msg map[string]string
		if json.Unmarshal(w.Body.Bytes(), &msg) != nil || msg["error"] == "" {
			t.Fatal("missing error message")
		}
	}
	expectStatus(t, request(h, "GET", "/tasks/999", ""), 404)
	expectStatus(t, request(h, "GET", "/tasks/abc", ""), 400)
	expectStatus(t, request(h, "GET", "/tasks", ""), 405)
	expectStatus(t, request(h, "POST", "/tasks/1", ""), 405)
	expectStatus(t, request(h, "POST", "/tasks", `{"text":"`+strings.Repeat("x", MaxRequestBytes)+`"}`), 413)
}

// A cooperative processor lets tests control completion without time.Sleep.
type contextGate struct {
	started chan struct{}
	release chan struct{}
}

func (g contextGate) Process(text string) (AnalysisResult, error) {
	return g.ProcessContext(context.Background(), text)
}
func (g contextGate) ProcessContext(ctx context.Context, text string) (AnalysisResult, error) {
	select {
	case g.started <- struct{}{}:
	case <-ctx.Done():
		return AnalysisResult{}, ctx.Err()
	}
	select {
	case <-g.release:
		return (TextAnalyzer{}).ProcessContext(ctx, text)
	case <-ctx.Done():
		return AnalysisResult{}, ctx.Err()
	}
}
func waitStarted(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start")
	}
}
func TestHTTPAsyncAndFullQueue(t *testing.T) {
	g := contextGate{make(chan struct{}, 4), make(chan struct{})}
	p := newTestPool(t, 2, 1, g)
	var once sync.Once
	defer once.Do(func() { close(g.release) })
	h := NewHandler(p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"text":"one two"}`)).WithContext(ctx)
	h.ServeHTTP(w, r)
	expectStatus(t, w, 202)
	first := decodeTask(t, w)
	cancel()
	waitStarted(t, g.started)
	w = request(h, "POST", "/tasks", `{"text":"two"}`)
	expectStatus(t, w, 202)
	waitStarted(t, g.started)
	w = request(h, "POST", "/tasks", `{"text":"three"}`)
	expectStatus(t, w, 202)
	queued := decodeTask(t, w)
	expectStatus(t, request(h, "POST", "/tasks", `{"text":"four"}`), 503)
	got := decodeTask(t, request(h, "GET", fmt.Sprintf("/tasks/%d", first.ID), ""))
	if got.State != StateProcessing || got.Result != nil {
		t.Fatalf("accepted work was not processing: %+v", got)
	}
	got = decodeTask(t, request(h, "GET", fmt.Sprintf("/tasks/%d", queued.ID), ""))
	if got.State != StateQueued {
		t.Fatalf("expected queued: %+v", got)
	}
	p.mu.RLock()
	count := len(p.tasks)
	p.mu.RUnlock()
	if count != 3 {
		t.Fatalf("rejected task stored: %d", count)
	}
	once.Do(func() { close(g.release) })
	p.Shutdown()
	got, _ = p.Get(first.ID)
	if got.State != StateCompleted || got.Result == nil || got.Result.Words != 2 {
		t.Fatalf("request cancellation affected accepted work: %+v", got)
	}
	got, _ = p.Get(queued.ID)
	if got.State != StateCompleted {
		t.Fatalf("queued task was not drained: %+v", got)
	}
}
func TestConcurrentHTTP(t *testing.T) {
	p := newTestPool(t, 2, 40, TextAnalyzer{})
	server := httptest.NewServer(NewHandler(p))
	defer server.Close()
	var wg sync.WaitGroup
	ids := make(chan uint64, 30)
	for i := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := server.Client().Post(server.URL+"/tasks", "application/json", strings.NewReader(fmt.Sprintf(`{"text":"word %d"}`, i)))
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			var task Task
			if resp.StatusCode != 202 || json.NewDecoder(resp.Body).Decode(&task) != nil || task.ID == 0 {
				t.Errorf("bad response: %d %+v", resp.StatusCode, task)
				return
			}
			ids <- task.ID
			get, err := server.Client().Get(fmt.Sprintf("%s/tasks/%d", server.URL, task.ID))
			if err != nil {
				t.Error(err)
				return
			}
			defer get.Body.Close()
			var got Task
			if get.StatusCode != 200 || json.NewDecoder(get.Body).Decode(&got) != nil || got.ID != task.ID {
				t.Errorf("bad GET response: %d %+v", get.StatusCode, got)
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[uint64]bool{}
	for id := range ids {
		if seen[id] {
			t.Errorf("duplicate id %d", id)
		}
		seen[id] = true
	}
	if len(seen) != 30 {
		t.Errorf("got %d IDs", len(seen))
	}
	p.Shutdown()
	for id := range seen {
		task, _ := p.Get(id)
		if task.State != StateCompleted {
			t.Errorf("task %d not completed", id)
		}
	}
}
func TestCanceledSubmission(t *testing.T) {
	p := NewTextPool()
	defer p.Shutdown()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"text":"valid"}`)).WithContext(ctx)
	w := httptest.NewRecorder()
	NewHandler(p).ServeHTTP(w, r)
	expectStatus(t, w, 408)
	if _, err := p.Get(1); !errors.Is(err, ErrNotFound) {
		t.Fatal("canceled request stored a task")
	}
}
func TestProcessingTimeout(t *testing.T) {
	g := contextGate{make(chan struct{}, 2), make(chan struct{})}
	p, err := NewPoolWithTimeout(2, 2, g, 50*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown()
	task, err := p.CreateAndSubmit(context.Background(), "test")
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, g.started)
	p.Shutdown()
	got, _ := p.Get(task.ID)
	if got.State != StateFailed || got.Result != nil || got.Error != context.DeadlineExceeded.Error() {
		t.Fatalf("timeout not recorded: %+v", got)
	}
}
func TestGracefulShutdown(t *testing.T) {
	g := contextGate{make(chan struct{}, 4), make(chan struct{})}
	p := newTestPool(t, 2, 2, g)
	var once sync.Once
	defer once.Do(func() { close(g.release) })
	h := NewHandler(p)
	w := request(h, "POST", "/tasks", `{"text":"a b"}`)
	expectStatus(t, w, 202)
	first := decodeTask(t, w)
	waitStarted(t, g.started)
	w = request(h, "POST", "/tasks", `{"text":"c d"}`)
	expectStatus(t, w, 202)
	second := decodeTask(t, w)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: h}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	defer server.Close()
	// RegisterOnShutdown signals that the actual HTTP shutdown has started.
	shutdownStarted := make(chan struct{})
	server.RegisterOnShutdown(func() { close(shutdownStarted) })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- shutdownApplication(ctx, server, p) }()
	waitStarted(t, shutdownStarted)
	expectStatus(t, request(h, "POST", "/tasks", `{"text":"rejected"}`), 503)
	select {
	case <-done:
		t.Fatal("shutdown returned before processing finished")
	default:
	}
	once.Do(func() { close(g.release) })
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := <-serveDone; !errors.Is(err, http.ErrServerClosed) {
		t.Fatal(err)
	}
	for _, id := range []uint64{first.ID, second.ID} {
		got, _ := p.Get(id)
		if got.State != StateCompleted || got.Result == nil {
			t.Fatalf("accepted task lost: %+v", got)
		}
	}
	select {
	case <-p.done:
	default:
		t.Fatal("workers still running")
	}
}
func TestShutdownDeadlineCancelsWorkers(t *testing.T) {
	g := contextGate{make(chan struct{}, 2), make(chan struct{})}
	p := newTestPool(t, 2, 2, g)
	task, err := p.CreateAndSubmit(context.Background(), "cancel me")
	if err != nil {
		t.Fatal(err)
	}
	waitStarted(t, g.started)
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	if err := p.ShutdownContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("shutdown error: %v", err)
	}
	select {
	case <-p.done:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not terminate")
	}
	got, _ := p.Get(task.ID)
	if got.State != StateFailed || got.Error != context.Canceled.Error() || got.Result != nil {
		t.Fatalf("cancellation not recorded: %+v", got)
	}
}
