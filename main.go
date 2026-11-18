package main

import (
	"fmt"
	"log"
)

func main() {
	p := NewTextPool()
	defer p.Shutdown()

	task, err := p.Create("Go workers analyze text concurrently")
	if err != nil {
		log.Fatal(err)
	}
	if err := p.Submit(task.ID); err != nil {
		log.Fatal(err)
	}
	p.Shutdown()
	completed, err := p.Get(task.ID)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Task %d: %s (%s)\n", completed.ID, completed.State, completed.Result)
}
