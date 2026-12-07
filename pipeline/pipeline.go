// Package pipeline provides context-aware sequential and bounded parallel execution.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

type State struct {
	mu     sync.RWMutex
	values map[string]any
}

func NewState() *State                     { return &State{values: make(map[string]any)} }
func (s *State) Set(key string, value any) { s.mu.Lock(); s.values[key] = value; s.mu.Unlock() }
func (s *State) Get(key string) (any, bool) {
	s.mu.RLock()
	v, ok := s.values[key]
	s.mu.RUnlock()
	return v, ok
}
func (s *State) Snapshot() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]any, len(s.values))
	for k, v := range s.values {
		out[k] = v
	}
	return out
}

type Step func(context.Context, *State) error
type Pipeline struct{ steps []Step }

func New(steps ...Step) *Pipeline {
	p := &Pipeline{}
	for _, step := range steps {
		p.Add(step)
	}
	return p
}
func (p *Pipeline) Add(step Step) *Pipeline {
	if step != nil {
		p.steps = append(p.steps, step)
	}
	return p
}
func (p *Pipeline) Run(ctx context.Context, state *State) error {
	if state == nil {
		state = NewState()
	}
	for i, step := range p.steps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := step(ctx, state); err != nil {
			return fmt.Errorf("pipeline: step %d: %w", i, err)
		}
	}
	return nil
}

// RunParallel runs independent steps with a bounded number of workers. State operations are concurrency-safe.
func RunParallel(ctx context.Context, state *State, workers int, steps ...Step) error {
	if state == nil {
		state = NewState()
	}
	if workers < 1 {
		return errors.New("pipeline: workers must be positive")
	}
	if len(steps) == 0 {
		return nil
	}
	for i, step := range steps {
		if step == nil {
			return fmt.Errorf("pipeline: nil parallel step %d", i)
		}
	}
	if workers > len(steps) {
		workers = len(steps)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type job struct {
		index int
		step  Step
	}
	jobs := make(chan job)
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				if ctx.Err() != nil {
					continue
				}
				if err := j.step(ctx, state); err != nil {
					errs[j.index] = fmt.Errorf("pipeline: parallel step %d: %w", j.index, err)
					cancel()
				}
			}
		}()
	}
sendLoop:
	for i, step := range steps {
		select {
		case jobs <- job{i, step}:
		case <-ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	wg.Wait()
	indices := make([]int, 0)
	for i, err := range errs {
		if err != nil {
			indices = append(indices, i)
		}
	}
	sort.Ints(indices)
	if len(indices) > 0 {
		ordered := make([]error, 0, len(indices))
		for _, index := range indices {
			ordered = append(ordered, errs[index])
		}
		return errors.Join(ordered...)
	}
	return ctx.Err()
}

// Task is a named pipeline node. Dependencies must complete successfully before Run starts.
type Task struct {
	Name      string
	DependsOn []string
	Run       Step
}

// RunDAG executes a directed acyclic task graph in dependency waves with bounded concurrency.
func RunDAG(ctx context.Context, state *State, workers int, tasks ...Task) error {
	if workers < 1 {
		return errors.New("pipeline: workers must be positive")
	}
	byName := make(map[string]Task, len(tasks))
	for _, task := range tasks {
		if task.Name == "" || task.Run == nil {
			return errors.New("pipeline: each DAG task needs a name and function")
		}
		if _, exists := byName[task.Name]; exists {
			return fmt.Errorf("pipeline: duplicate task %q", task.Name)
		}
		byName[task.Name] = task
	}
	indegree := make(map[string]int, len(tasks))
	dependents := make(map[string][]string, len(tasks))
	for _, task := range tasks {
		seen := make(map[string]struct{}, len(task.DependsOn))
		for _, dependency := range task.DependsOn {
			if _, exists := byName[dependency]; !exists {
				return fmt.Errorf("pipeline: task %q depends on missing task %q", task.Name, dependency)
			}
			if _, duplicate := seen[dependency]; duplicate {
				continue
			}
			seen[dependency] = struct{}{}
			indegree[task.Name]++
			dependents[dependency] = append(dependents[dependency], task.Name)
		}
	}
	ready := make([]string, 0)
	for name := range byName {
		if indegree[name] == 0 {
			ready = append(ready, name)
		}
	}
	sort.Strings(ready)
	completed := 0
	for len(ready) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		wave := make([]Step, 0, len(ready))
		for _, name := range ready {
			task := byName[name]
			wave = append(wave, func(ctx context.Context, state *State) error {
				if err := task.Run(ctx, state); err != nil {
					return fmt.Errorf("task %s: %w", task.Name, err)
				}
				return nil
			})
		}
		if err := RunParallel(ctx, state, workers, wave...); err != nil {
			return err
		}
		completed += len(ready)
		next := make([]string, 0)
		for _, name := range ready {
			for _, dependent := range dependents[name] {
				indegree[dependent]--
				if indegree[dependent] == 0 {
					next = append(next, dependent)
				}
			}
		}
		sort.Strings(next)
		ready = next
	}
	if completed != len(tasks) {
		return errors.New("pipeline: dependency cycle detected")
	}
	return nil
}
