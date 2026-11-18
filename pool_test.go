package main

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

type gatedProcessor struct {
	started chan struct{}
	release chan struct{}
}

func (g gatedProcessor) Process(text string) (AnalysisResult, error) {
	g.started <- struct{}{}
	<-g.release
	return (TextAnalyzer{}).Process(text)
}

type failingProcessor struct{}

func (failingProcessor) Process(string) (AnalysisResult, error) {
	return AnalysisResult{}, errors.New("analysis failed")
}

func newTestPool(t *testing.T, workers, capacity int, processor Processor) *Pool {
	t.Helper()
	p, err := NewPool(workers, capacity, processor)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Shutdown)
	return p
}

func TestCreateValidationAndGet(t *testing.T) {
	p := NewTextPool()
	defer p.Shutdown()
	if _, err := p.Create("  \n "); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Create whitespace error = %v", err)
	}
	task, err := p.Create("hello Go hello")
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.Get(task.ID)
	if err != nil || got.State != StatePending {
		t.Fatalf("Get = %+v, %v", got, err)
	}
	if _, err := p.Get(999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing task error = %v", err)
	}
}

func TestConcurrentProcessingAndResults(t *testing.T) {
	proc := gatedProcessor{started: make(chan struct{}, 2), release: make(chan struct{})}
	p := newTestPool(t, 2, 2, proc)
	inputs := []string{"one two", "hello Go hello"}
	var ids []uint64
	for _, input := range inputs {
		task, err := p.Create(input)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
		if err := p.Submit(task.ID); err != nil {
			t.Fatal(err)
		}
	}
	// Both processors must have entered before either is released. This proves overlap.
	for range 2 {
		<-proc.started
	}
	close(proc.release)
	p.Shutdown()
	want := []AnalysisResult{{Words: 2, Characters: 7, UniqueWords: 2}, {Words: 3, Characters: 14, UniqueWords: 2}}
	for i, id := range ids {
		got, err := p.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != StateCompleted || got.Result == nil || *got.Result != want[i] {
			t.Errorf("task %d = %+v, want completed %+v", id, got, want[i])
		}
	}
}

func TestDuplicateAndInvalidSubmission(t *testing.T) {
	p := NewTextPool()
	defer p.Shutdown()
	if err := p.Submit(123); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Submit missing = %v", err)
	}
	task, _ := p.Create("valid input")
	if err := p.Submit(task.ID); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(task.ID); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("duplicate Submit = %v", err)
	}
}

func TestFullQueueRejectsWithoutChangingTaskState(t *testing.T) {
	proc := gatedProcessor{started: make(chan struct{}, 2), release: make(chan struct{})}
	p := newTestPool(t, 2, 1, proc)
	ids := make([]uint64, 4)
	for i := range ids {
		task, err := p.Create(fmt.Sprintf("task %d", i))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = task.ID
	}
	if err := p.Submit(ids[0]); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(ids[1]); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		<-proc.started
	}
	if err := p.Submit(ids[2]); err != nil {
		t.Fatalf("fill queue: %v", err)
	}
	if err := p.Submit(ids[3]); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("full queue error = %v", err)
	}
	got, _ := p.Get(ids[3])
	if got.State != StatePending {
		t.Fatalf("rejected task state = %s", got.State)
	}
	close(proc.release)
}

func TestConcurrentRetrievalAndShutdown(t *testing.T) {
	p := newTestPool(t, WorkerCount, 40, TextAnalyzer{})
	var ids []uint64
	for i := range 40 {
		task, err := p.Create(fmt.Sprintf("word %d word", i))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, task.ID)
		if err := p.Submit(task.ID); err != nil {
			t.Fatal(err)
		}
	}
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for _, id := range ids {
				if _, err := p.Get(id); err != nil {
					t.Errorf("Get: %v", err)
					return
				}
			}
		}()
	}
	p.Shutdown()
	p.Shutdown()
	readers.Wait()
	for _, id := range ids {
		got, err := p.Get(id)
		if err != nil || got.State != StateCompleted || got.Result == nil {
			t.Errorf("task %d after shutdown = %+v, %v", id, got, err)
		}
	}
	if err := p.Submit(ids[0]); !errors.Is(err, ErrStopped) {
		t.Fatalf("submit after shutdown = %v", err)
	}
}

func TestProcessingFailureAndIndependentTasks(t *testing.T) {
	p := newTestPool(t, 2, 3, failingProcessor{})
	first, _ := p.Create("first text")
	second, _ := p.Create("second text")
	if first.ID == second.ID {
		t.Fatal("task IDs are not unique")
	}
	if err := p.Submit(first.ID); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(second.ID); err != nil {
		t.Fatal(err)
	}
	p.Shutdown()
	for _, id := range []uint64{first.ID, second.ID} {
		got, _ := p.Get(id)
		if got.State != StateFailed || got.Error != "analysis failed" {
			t.Errorf("task %d = %+v", id, got)
		}
	}
}
