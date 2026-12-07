// Package plugin implements explicit build-time discovery and safe runtime registration.
package plugin

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

type Plugin interface {
	Name() string
	Start(context.Context) error
	Stop(context.Context) error
}
type Factory func() Plugin

var builtins = struct {
	sync.RWMutex
	items map[string]Factory
}{items: make(map[string]Factory)}

// RegisterBuiltin is intended for init functions or generated registration code.
func RegisterBuiltin(name string, factory Factory) error {
	if name == "" || factory == nil {
		return errors.New("plugin: name and factory are required")
	}
	builtins.Lock()
	defer builtins.Unlock()
	if _, ok := builtins.items[name]; ok {
		return fmt.Errorf("plugin: builtin %q already registered", name)
	}
	builtins.items[name] = factory
	return nil
}

type Manager struct {
	opMu  sync.Mutex // serializes lifecycle operations; plugin callbacks may safely call Get
	mu    sync.RWMutex
	items map[string]Plugin
	order []string
}

func NewManager() *Manager { return &Manager{items: make(map[string]Plugin)} }
func (m *Manager) LoadBuiltins(ctx context.Context) error {
	builtins.RLock()
	names := make([]string, 0, len(builtins.items))
	factories := make(map[string]Factory, len(builtins.items))
	for n, f := range builtins.items {
		names = append(names, n)
		factories[n] = f
	}
	builtins.RUnlock()
	sort.Strings(names)
	for _, name := range names {
		if err := m.Register(ctx, factories[name]()); err != nil {
			return err
		}
	}
	return nil
}

// Register starts and publishes a plugin atomically. A failed Start never enters the registry.
func (m *Manager) Register(ctx context.Context, p Plugin) error {
	if p == nil {
		return errors.New("plugin: plugin and name are required")
	}
	name := p.Name()
	if name == "" {
		return errors.New("plugin: plugin and name are required")
	}
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.mu.RLock()
	_, exists := m.items[name]
	m.mu.RUnlock()
	if exists {
		return fmt.Errorf("plugin: %q already registered", name)
	}
	if err := p.Start(ctx); err != nil {
		return fmt.Errorf("plugin: start %q: %w", name, err)
	}
	m.mu.Lock()
	m.items[name] = p
	m.order = append(m.order, name)
	m.mu.Unlock()
	return nil
}
func (m *Manager) Get(name string) (Plugin, bool) {
	m.mu.RLock()
	p, ok := m.items[name]
	m.mu.RUnlock()
	return p, ok
}
func (m *Manager) Unregister(ctx context.Context, name string) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.mu.RLock()
	p, ok := m.items[name]
	m.mu.RUnlock()
	if !ok {
		return fmt.Errorf("plugin: %q not found", name)
	}
	if err := p.Stop(ctx); err != nil {
		return fmt.Errorf("plugin: stop %q: %w", name, err)
	}
	m.mu.Lock()
	delete(m.items, name)
	for i, n := range m.order {
		if n == name {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
	m.mu.Unlock()
	return nil
}
func (m *Manager) Close(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.mu.RLock()
	names := append([]string(nil), m.order...)
	items := make(map[string]Plugin, len(m.items))
	for n, p := range m.items {
		items[n] = p
	}
	m.mu.RUnlock()
	var errs []error
	remaining := make([]string, 0)
	for i := len(names) - 1; i >= 0; i-- {
		name := names[i]
		if p := items[name]; p != nil {
			if err := p.Stop(ctx); err != nil {
				errs = append(errs, fmt.Errorf("plugin %s: %w", name, err))
				remaining = append(remaining, name)
			}
		}
	}
	for i, j := 0, len(remaining)-1; i < j; i, j = i+1, j-1 {
		remaining[i], remaining[j] = remaining[j], remaining[i]
	}
	m.mu.Lock()
	m.items = make(map[string]Plugin, len(remaining))
	for _, name := range remaining {
		m.items[name] = items[name]
	}
	m.order = remaining
	m.mu.Unlock()
	return errors.Join(errs...)
}
