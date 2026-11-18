package main

import (
	"fmt"
	"sync"
)

const (
	WorkerCount = 2
	QueueSize   = 4
)

type queuedTask struct{ id uint64 }

// Pool owns the task map, bounded queue, and worker lifecycle. mu protects all
// task data and the stopped flag; queue is closed only while holding mu.
type Pool struct {
	mu        sync.RWMutex
	tasks     map[uint64]Task
	nextID    uint64
	queue     chan queuedTask
	processor Processor
	stopped   bool
	workers   sync.WaitGroup
	stopOnce  sync.Once
}

func NewPool(workerCount, queueSize int, processor Processor) (*Pool, error) {
	if workerCount < 2 {
		return nil, fmt.Errorf("worker count must be at least 2")
	}
	if queueSize < 1 {
		return nil, fmt.Errorf("queue size must be positive")
	}
	if processor == nil {
		return nil, fmt.Errorf("processor must not be nil")
	}
	p := &Pool{tasks: make(map[uint64]Task), queue: make(chan queuedTask, queueSize), processor: processor}
	p.workers.Add(workerCount)
	for range workerCount {
		go p.worker()
	}
	return p, nil
}

func NewTextPool() *Pool {
	p, _ := NewPool(WorkerCount, QueueSize, TextAnalyzer{})
	return p
}

func (p *Pool) Create(input string) (Task, error) {
	if _, err := (TextAnalyzer{}).Process(input); err != nil {
		return Task{}, err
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

// Submit rejects immediately when the bounded queue has no free slot.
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
		input := t.Input
		p.mu.Unlock()

		result, err := p.processor.Process(input)
		p.mu.Lock()
		t = p.tasks[item.id]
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

// Shutdown stops acceptance, drains accepted work, and waits for all workers.
// It is safe to call more than once and concurrently with Submit.
func (p *Pool) Shutdown() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopped = true
		close(p.queue)
		p.mu.Unlock()
	})
	p.workers.Wait()
}
