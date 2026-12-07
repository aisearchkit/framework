package pipeline

import (
	"context"
	"errors"
	"testing"
)

func TestSequentialPipeline(t *testing.T) {
	s := NewState()
	p := New(func(_ context.Context, s *State) error { s.Set("n", 1); return nil }, func(_ context.Context, s *State) error { v, _ := s.Get("n"); s.Set("n", v.(int)+1); return nil })
	if err := p.Run(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Get("n"); v != 2 {
		t.Fatalf("n=%v", v)
	}
}
func TestParallelPipeline(t *testing.T) {
	s := NewState()
	steps := make([]Step, 8)
	for i := range steps {
		i := i
		steps[i] = func(_ context.Context, s *State) error { s.Set(string(rune('a'+i)), i); return nil }
	}
	if err := RunParallel(context.Background(), s, 3, steps...); err != nil {
		t.Fatal(err)
	}
	if len(s.Snapshot()) != 8 {
		t.Fatalf("values=%v", s.Snapshot())
	}
}
func TestParallelError(t *testing.T) {
	want := errors.New("boom")
	err := RunParallel(context.Background(), NewState(), 1, func(context.Context, *State) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("err=%v", err)
	}
}

func TestDAGDependencies(t *testing.T) {
	state := NewState()
	tasks := []Task{
		{Name: "write-a", Run: func(_ context.Context, s *State) error { s.Set("a", 1); return nil }},
		{Name: "write-b", Run: func(_ context.Context, s *State) error { s.Set("b", 2); return nil }},
		{Name: "join", DependsOn: []string{"write-b", "write-a"}, Run: func(_ context.Context, s *State) error {
			a, _ := s.Get("a")
			b, _ := s.Get("b")
			s.Set("sum", a.(int)+b.(int))
			return nil
		}},
	}
	if err := RunDAG(context.Background(), state, 2, tasks...); err != nil {
		t.Fatal(err)
	}
	if got, _ := state.Get("sum"); got != 3 {
		t.Fatalf("sum=%v", got)
	}
}
func TestDAGRejectsCycle(t *testing.T) {
	steps := []Task{{Name: "a", DependsOn: []string{"b"}, Run: func(context.Context, *State) error { return nil }}, {Name: "b", DependsOn: []string{"a"}, Run: func(context.Context, *State) error { return nil }}}
	if err := RunDAG(context.Background(), NewState(), 2, steps...); err == nil {
		t.Fatal("expected cycle error")
	}
}
