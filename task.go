package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

type TaskState string

const (
	StatePending    TaskState = "pending"
	StateQueued     TaskState = "queued"
	StateProcessing TaskState = "processing"
	StateCompleted  TaskState = "completed"
	StateFailed     TaskState = "failed"
)

var (
	ErrInvalidInput = errors.New("text must not be empty or whitespace only")
	ErrNotFound     = errors.New("task not found")
	ErrInvalidState = errors.New("task is not pending")
	ErrQueueFull    = errors.New("task queue is full")
	ErrStopped      = errors.New("worker pool is stopped")
)

type AnalysisResult struct {
	Words       int `json:"words"`
	Characters  int `json:"characters"`
	UniqueWords int `json:"unique_words"`
}
type Task struct {
	ID     uint64          `json:"id"`
	Input  string          `json:"input"`
	State  TaskState       `json:"status"`
	Result *AnalysisResult `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// Processor keeps the Checkpoint 2 interface compatible.
type Processor interface {
	Process(text string) (AnalysisResult, error)
}

// ContextProcessor is supported by processors that can stop cooperatively.
type ContextProcessor interface {
	ProcessContext(ctx context.Context, text string) (AnalysisResult, error)
}
type TextAnalyzer struct{}

func (a TextAnalyzer) Process(text string) (AnalysisResult, error) {
	return a.ProcessContext(context.Background(), text)
}
func (TextAnalyzer) ProcessContext(ctx context.Context, text string) (AnalysisResult, error) {
	if err := ctx.Err(); err != nil {
		return AnalysisResult{}, err
	}
	if strings.TrimSpace(text) == "" {
		return AnalysisResult{}, ErrInvalidInput
	}
	words := strings.Fields(text)
	unique := make(map[string]struct{}, len(words))
	for _, word := range words {
		if err := ctx.Err(); err != nil {
			return AnalysisResult{}, err
		}
		unique[strings.ToLower(word)] = struct{}{}
	}
	result := AnalysisResult{Words: len(words), Characters: utf8.RuneCountInString(text), UniqueWords: len(unique)}
	if err := ctx.Err(); err != nil {
		return AnalysisResult{}, err
	}
	return result, nil
}
func (r AnalysisResult) String() string {
	return fmt.Sprintf("words=%d characters=%d unique_words=%d", r.Words, r.Characters, r.UniqueWords)
}
