# Text Worker SIS

An in-memory Go application that analyzes submitted text. Each task records its input, a unique ID, its lifecycle state, and a result containing word count, Unicode character count, and case-insensitive unique-word count.

## Concurrent design

```text
Create -> task map -> bounded queue (capacity 4) -> 2 reusable workers
                                  |                       |
                                  +------ results --------+
```

Create validates nonblank text and stores a `pending` task. Submit places its ID into the bounded channel and returns immediately. If the queue is full, Submit returns `ErrQueueFull`; the task remains `pending`. Workers consume IDs and transition tasks through `queued`, `processing`, and `completed` (or `failed` if processing returns an error). A task cannot be submitted twice because Submit accepts only `pending` tasks.

The pool uses two workers and a queue capacity of four. A single `sync.RWMutex` protects the task map, task fields, and stopped flag. Processing runs outside the lock. Retrieval returns a copy of a task and its result, so callers cannot mutate pool state through a returned pointer.

`Shutdown` stops accepting submissions, closes the queue once, lets workers drain accepted tasks, and waits for all workers to exit. Calls to Shutdown are safe more than once. Allowed lifecycle: `pending -> queued -> processing -> completed|failed`.

## Run

```sh
go run .
go test ./...
go test -race ./...
go vet ./...
```
