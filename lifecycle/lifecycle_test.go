package lifecycle

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type component struct {
	name   string
	deps   []string
	events *[]string
}

func (c component) Name() string        { return c.name }
func (c component) DependsOn() []string { return c.deps }
func (c component) Start(context.Context) error {
	*c.events = append(*c.events, "start:"+c.name)
	return nil
}
func (c component) Stop(context.Context) error {
	*c.events = append(*c.events, "stop:"+c.name)
	return nil
}
func TestDependencyOrder(t *testing.T) {
	events := []string{}
	m := New()
	_ = m.Add(component{"app", []string{"db"}, &events})
	_ = m.Add(component{"db", nil, &events})
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"start:db", "start:app", "stop:app", "stop:db"}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events=%v", events)
	}
}

type retryComponent struct {
	component
	failStop bool
}

func (c *retryComponent) Stop(ctx context.Context) error {
	if c.failStop {
		c.failStop = false
		return errors.New("temporary stop failure")
	}
	*c.events = append(*c.events, "stop:"+c.name)
	return nil
}
func TestStopCanRetryFailedComponent(t *testing.T) {
	events := []string{}
	c := &retryComponent{component: component{name: "db", events: &events}, failStop: true}
	m := New()
	_ = m.Add(c)
	if err := m.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := m.Stop(context.Background()); err == nil {
		t.Fatal("expected stop error")
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"start:db", "stop:db"}) {
		t.Fatalf("events=%v", events)
	}
}

func TestDependencyCycleRejected(t *testing.T) {
	events := []string{}
	m := New()
	_ = m.Add(component{name: "a", deps: []string{"b"}, events: &events})
	_ = m.Add(component{name: "b", deps: []string{"a"}, events: &events})
	if err := m.Start(context.Background()); err == nil {
		t.Fatal("expected dependency cycle")
	}
	if len(events) != 0 {
		t.Fatalf("started components despite cycle: %v", events)
	}
}
