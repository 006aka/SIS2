# Text Worker SIS — Checkpoint 3

An in-memory Go application that analyzes text asynchronously. This checkpoint extends the original SIS2 text analyzer with an HTTP API, context cancellation, timeouts, graceful shutdown and integration tests.

The original text analysis is preserved: word count (`strings.Fields`), Unicode character count (including spaces), and case-insensitive unique-word count. Punctuation is not removed. Tasks have unique numeric IDs and are stored in memory. The default pool has two workers and a bounded queue of four waiting tasks.

## Build and run

Requires Go 1.23 or newer. No external dependencies.

```sh
go build .
go run .
```

The server listens on `http://localhost:8080`. If port 8080 is in use, run `TEXTWORKER_ADDR=127.0.0.1:8081 go run .` and use port 8081 instead. Open a second terminal for requests. Stop the server with Ctrl+C (or SIGTERM).

## HTTP API

### Create a task

```sh
curl -i -X POST http://localhost:8080/tasks \
  -H 'Content-Type: application/json' \
  -d '{"text":"hello Go hello"}'
```

Example: `202 Accepted`, with `Location: /tasks/1` and a JSON body:

```json
{"id":1,"status":"queued"}
```

The response reports the state at acceptance; the actual state may already have changed by the time the client receives it. The handler does not wait for analysis. The request must contain exactly one JSON object with a nonblank `text` string. The JSON request body is limited to 1 MiB.

### Retrieve a task

```sh
curl -i http://localhost:8080/tasks/1
```

Example: `200 OK` after processing finishes:

```json
{
  "id": 1,
  "input": "hello Go hello",
  "status": "completed",
  "result": {"words": 3, "characters": 14, "unique_words": 2}
}
```

While processing, the status is `queued` or `processing` and the result is omitted. A failed task has `status: failed` and an `error` string instead of a result.

| Status | Meaning |
| --- | --- |
| 202 | Task accepted for processing |
| 200 | Task retrieved |
| 400 | Invalid text, JSON, or task ID |
| 404 | Task not found |
| 405 | Unsupported HTTP method |
| 408 | Submission context canceled or expired |
| 413 | Request body too large |
| 503 | Queue full or pool shutting down |

For example, `curl -i http://localhost:8080/tasks/999` returns 404 with `{"error":"task not found"}` when that ID does not exist.

## How the application works

```text
POST /tasks -> validate JSON and text -> CreateAndSubmit -> bounded queue
                                             |                  |
                                          task map          2 workers
                                             ^                  |
GET /tasks/{id} -----------------------------+----- update result
```

`CreateAndSubmit` checks the request context, validates the text and atomically stores/enqueues the task under a mutex. If the queue is full, no HTTP task is stored. The existing `Create`, `Submit`, `Get` and `Shutdown` methods remain available for the previous checkpoint. A rejected `Submit` leaves an existing task pending.

The workers read task IDs from the channel, mark tasks as processing, analyze the text outside the lock, and record completed or failed states. `sync.RWMutex` protects the task map, ID allocation and the stopped flag. Sending to the channel and closing it use the same lock; `sync.Once` prevents double closure. `Get` returns a copy of the task and its result. The old lifecycle is preserved: `pending -> queued -> processing -> completed|failed` (HTTP tasks are created directly as queued).

## Context cancellation and timeouts

The request context is used only for accepting a task. Cancellation before acceptance prevents submission; after acceptance, the background task is independent of the request. Workers derive a processing context from the application context with `context.WithTimeout` (five seconds per task starting when a worker receives it). `TextAnalyzer.ProcessContext` checks cancellation during analysis and before returning a result. A canceled or timed-out task is marked failed and has no successful result. The context's cancel function releases timer resources. No extra goroutine is started per task.

The original `Processor` interface remains compatible with CP2 processors. New processors should implement `ContextProcessor` to support cooperative interruption. Legacy processors cannot be interrupted while inside `Process`, but expired operations are not marked successful after they return. The production text analyzer supports cooperative cancellation.

## Graceful shutdown

Ctrl+C or SIGTERM triggers shutdown. The application first stops accepting tasks and closes the queue exactly once. `http.Server.Shutdown` and the pool drain run concurrently under a shared ten-second deadline. Existing HTTP handlers may finish and workers drain previously accepted tasks. A `WaitGroup` tracks worker termination, and the pool closes `done` once every worker exits. If the deadline expires, the server is forcibly closed if necessary and the application context is canceled. The program reports the error and gives workers a bounded one-second cleanup opportunity before exiting with a nonzero status. Completion of all accepted tasks is not guaranteed on timeout.

## Automated tests

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
go test -v ./...
```

`pool_test.go` retains the CP2 test scenarios, including input validation, duplicate submission, bounded queue, concurrent processing, retrieval, failures and shutdown. `http_test.go` covers successful POST/GET, malformed JSON and invalid input, missing IDs, HTTP codes and data, asynchronous processing, concurrent requests, full queue, cancellation, processing timeout, graceful HTTP/pool shutdown and rejection after shutdown begins. Channel synchronization controls test processors; no arbitrary sleeps are needed.

## Source files

- `task.go`: task types, domain analysis, and context-aware processor.
- `pool.go`: task storage, bounded queue, workers, and shutdown.
- `http.go`: JSON HTTP endpoints and error responses.
- `main.go`: HTTP server, OS signal handling, graceful shutdown.
- `pool_test.go`: previous checkpoint tests.
- `http_test.go`: checkpoint 3 integration tests.

All data is in memory and disappears when the application stops.
