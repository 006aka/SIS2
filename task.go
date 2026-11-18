package main

import (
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
	Words       int
	Characters  int
	UniqueWords int
}

type Task struct {
	ID     uint64
	Input  string
	State  TaskState
	Result *AnalysisResult
	Error  string
}

// Processor is the domain boundary used by workers to analyze task input.
type Processor interface {
	Process(text string) (AnalysisResult, error)
}

type TextAnalyzer struct{}

func (TextAnalyzer) Process(text string) (AnalysisResult, error) {
	if strings.TrimSpace(text) == "" {
		return AnalysisResult{}, ErrInvalidInput
	}
	words := strings.Fields(text)
	unique := make(map[string]struct{}, len(words))
	for _, word := range words {
		unique[strings.ToLower(word)] = struct{}{}
	}
	return AnalysisResult{Words: len(words), Characters: utf8.RuneCountInString(text), UniqueWords: len(unique)}, nil
}

func (r AnalysisResult) String() string {
	return fmt.Sprintf("words=%d characters=%d unique_words=%d", r.Words, r.Characters, r.UniqueWords)
}
