package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	WorkerCount       = 2
	QueueSize         = 4
	ProcessingTimeout = 5 * time.Second
)

type queuedTask struct{ id uint64 }

// mu protects tasks, stopped, and sending/closing the bounded queue.
type Pool struct {
	mu        sync.RWMutex
	tasks     map[uint64]Task
	nextID    uint64
	queue     chan queuedTask
	processor Processor
	stopped   bool
	workers   sync.WaitGroup
	stopOnce  sync.Once
	ctx       context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	timeout   time.Duration
}

func NewPool(workerCount, queueSize int, processor Processor) (*Pool, error) {
	return NewPoolWithTimeout(workerCount, queueSize, processor, ProcessingTimeout)
}
func NewPoolWithTimeout(workerCount, queueSize int, processor Processor, timeout time.Duration) (*Pool, error) {
	if workerCount < 2 {
		return nil, fmt.Errorf("worker count must be at least 2")
	}
	if queueSize < 1 {
		return nil, fmt.Errorf("queue size must be positive")
	}
	if processor == nil {
		return nil, fmt.Errorf("processor must not be nil")
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("timeout must be positive")
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pool{tasks: make(map[uint64]Task), queue: make(chan queuedTask, queueSize), processor: processor, ctx: ctx, cancel: cancel, done: make(chan struct{}), timeout: timeout}
	p.workers.Add(workerCount)
	for range workerCount {
		go p.worker()
	}
	go func() { p.workers.Wait(); p.cancel(); close(p.done) }()
	return p, nil
}
func NewTextPool() *Pool { p, _ := NewPool(WorkerCount, QueueSize, TextAnalyzer{}); return p }
func (p *Pool) Create(input string) (Task, error) {
	// Validate only; analysis must be done by the workers, not by HTTP handlers.
	if strings.TrimSpace(input) == "" {
		return Task{}, ErrInvalidInput
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return Task{}, ErrStopped
	}
	p.nextID++
	t := Task{ID: p.nextID, Input: input, State: StatePending}
	p.tasks[t.ID] = t
	return t, nil
}
func (p *Pool) Submit(id uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return ErrStopped
	}
	t, ok := p.tasks[id]
	if !ok {
		return ErrNotFound
	}
	if t.State != StatePending {
		return ErrInvalidState
	}
	select {
	case p.queue <- queuedTask{id: id}:
		t.State = StateQueued
		p.tasks[id] = t
		return nil
	default:
		return ErrQueueFull
	}
}

// CreateAndSubmit atomically accepts an HTTP task or rejects it without storing it.
func (p *Pool) CreateAndSubmit(ctx context.Context, input string) (Task, error) {
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	if strings.TrimSpace(input) == "" {
		return Task{}, ErrInvalidInput
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return Task{}, ErrStopped
	}
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	t := Task{ID: p.nextID + 1, Input: input, State: StateQueued}
	select {
	case p.queue <- queuedTask{id: t.ID}:
		p.nextID++
		p.tasks[t.ID] = t
		return t, nil
	default:
		return Task{}, ErrQueueFull
	}
}
func (p *Pool) Get(id uint64) (Task, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	t, ok := p.tasks[id]
	if !ok {
		return Task{}, ErrNotFound
	}
	if t.Result != nil {
		copyResult := *t.Result
		t.Result = &copyResult
	}
	return t, nil
}
func (p *Pool) worker() {
	defer p.workers.Done()
	for item := range p.queue {
		p.mu.Lock()
		t := p.tasks[item.id]
		t.State = StateProcessing
		p.tasks[item.id] = t
		p.mu.Unlock()
		// The parent is the application context, NOT the HTTP request context.
		ctx, cancel := context.WithTimeout(p.ctx, p.timeout)
		var result AnalysisResult
		err := ctx.Err()
		if err == nil {
			if processor, ok := p.processor.(ContextProcessor); ok {
				result, err = processor.ProcessContext(ctx, t.Input)
			} else {
				result, err = p.processor.Process(t.Input)
			}
		}
		if contextErr := ctx.Err(); contextErr != nil {
			err = contextErr
		}
		cancel()
		p.mu.Lock()
		if err != nil {
			t.State = StateFailed
			t.Error = err.Error()
		} else {
			t.State = StateCompleted
			t.Result = &result
		}
		p.tasks[item.id] = t
		p.mu.Unlock()
	}
}

// StopAccepting is nonblocking and safe to call concurrently.
func (p *Pool) StopAccepting() {
	p.stopOnce.Do(func() { p.mu.Lock(); p.stopped = true; close(p.queue); p.mu.Unlock() })
}

// Shutdown preserves the original blocking Checkpoint 2 method.
func (p *Pool) Shutdown() { _ = p.ShutdownContext(context.Background()) }

// ShutdownContext drains accepted tasks, or cancels processing on deadline.
func (p *Pool) ShutdownContext(ctx context.Context) error {
	p.StopAccepting()
	select {
	case <-p.done:
		return nil
	default:
	}
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		p.cancel()
		return ctx.Err()
	}
}
