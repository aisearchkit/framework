// Package lifecycle coordinates dependency-aware startup and reverse-order shutdown.
package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

type Component interface {
	Name() string
	Start(context.Context) error
	Stop(context.Context) error
}
type Dependency interface{ DependsOn() []string }
type Manager struct {
	mu         sync.Mutex
	components map[string]Component
	order      []string
	started    bool
}

func New() *Manager { return &Manager{components: make(map[string]Component)} }
func (m *Manager) Add(c Component) error {
	if c == nil || c.Name() == "" {
		return errors.New("lifecycle: component and name are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("lifecycle: cannot add after startup")
	}
	if _, ok := m.components[c.Name()]; ok {
		return fmt.Errorf("lifecycle: duplicate component %q", c.Name())
	}
	m.components[c.Name()] = c
	return nil
}
func (m *Manager) resolve() ([]string, error) {
	state := map[string]uint8{}
	order := make([]string, 0, len(m.components))
	var visit func(string) error
	visit = func(name string) error {
		switch state[name] {
		case 1:
			return fmt.Errorf("lifecycle: dependency cycle at %q", name)
		case 2:
			return nil
		}
		c, ok := m.components[name]
		if !ok {
			return fmt.Errorf("lifecycle: missing dependency %q", name)
		}
		state[name] = 1
		if d, ok := c.(Dependency); ok {
			deps := append([]string(nil), d.DependsOn()...)
			sort.Strings(deps)
			for _, dep := range deps {
				if err := visit(dep); err != nil {
					return fmt.Errorf("lifecycle: %s depends on %s: %w", name, dep, err)
				}
			}
		}
		state[name] = 2
		order = append(order, name)
		return nil
	}
	names := make([]string, 0, len(m.components))
	for name := range m.components {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err := visit(name); err != nil {
			return nil, err
		}
	}
	return order, nil
}
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("lifecycle: already started")
	}
	order, err := m.resolve()
	if err != nil {
		return err
	}
	for _, name := range order {
		if err := m.components[name].Start(ctx); err != nil {
			var rollback []error
			remaining := make([]string, 0)
			for i := len(m.order) - 1; i >= 0; i-- {
				n := m.order[i]
				if e := m.components[n].Stop(context.WithoutCancel(ctx)); e != nil {
					rollback = append(rollback, fmt.Errorf("rollback %s: %w", n, e))
					remaining = append(remaining, n)
				}
			}
			for i, j := 0, len(remaining)-1; i < j; i, j = i+1, j-1 {
				remaining[i], remaining[j] = remaining[j], remaining[i]
			}
			m.order = remaining
			m.started = len(remaining) > 0
			return errors.Join(fmt.Errorf("lifecycle: start %s: %w", name, err), errors.Join(rollback...))
		}
		m.order = append(m.order, name)
	}
	m.started = true
	return nil
}
func (m *Manager) Stop(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	remaining := make([]string, 0)
	for i := len(m.order) - 1; i >= 0; i-- {
		name := m.order[i]
		if err := m.components[name].Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("lifecycle: stop %s: %w", name, err))
			remaining = append(remaining, name)
		}
	}
	for i, j := 0, len(remaining)-1; i < j; i, j = i+1, j-1 {
		remaining[i], remaining[j] = remaining[j], remaining[i]
	}
	m.order = remaining
	m.started = len(remaining) > 0
	return errors.Join(errs...)
}
