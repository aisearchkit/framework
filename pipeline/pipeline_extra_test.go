package pipeline

import (
	"context"
	"errors"
	"testing"
)

func TestPipelineStopsOnErrorAndCanceledContext(t *testing.T) {
	want := errors.New("step failed")
	runs := 0
	p := New(
		func(context.Context, *State) error { runs++; return want },
		func(context.Context, *State) error { runs++; return nil },
	)
	if err := p.Run(context.Background(), nil); !errors.Is(err, want) {
		t.Fatalf("Run error=%v", err)
	}
	if runs != 1 {
		t.Fatalf("ran %d steps after first failure", runs)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := New(func(context.Context, *State) error { t.Fatal("step ran with canceled context"); return nil }).Run(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Run error=%v", err)
	}
}

func TestRunParallelValidationAndCancellation(t *testing.T) {
	if err := RunParallel(context.Background(), nil, 0); err == nil {
		t.Fatal("expected worker validation error")
	}
	if err := RunParallel(context.Background(), nil, 1, nil); err == nil {
		t.Fatal("expected nil step error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := RunParallel(ctx, nil, 1, func(context.Context, *State) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled RunParallel error=%v", err)
	}
}

func TestRunDAGValidationAndTaskFailure(t *testing.T) {
	noop := func(context.Context, *State) error { return nil }
	for name, tasks := range map[string][]Task{
		"invalid worker count": {{Name: "a", Run: noop}},
		"missing name":         {{Run: noop}},
		"missing function":     {{Name: "a"}},
		"duplicate name":       {{Name: "a", Run: noop}, {Name: "a", Run: noop}},
		"missing dependency":   {{Name: "a", DependsOn: []string{"missing"}, Run: noop}},
	} {
		t.Run(name, func(t *testing.T) {
			workers := 1
			if name == "invalid worker count" {
				workers = 0
			}
			if err := RunDAG(context.Background(), nil, workers, tasks...); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
	want := errors.New("task failure")
	err := RunDAG(context.Background(), nil, 1, Task{Name: "failing", Run: func(context.Context, *State) error { return want }})
	if !errors.Is(err, want) {
		t.Fatalf("task error=%v", err)
	}
}
