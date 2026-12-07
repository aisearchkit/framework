package plugin

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
)

type testPlugin struct {
	name   string
	events *[]string
}

func (p testPlugin) Name() string { return p.name }
func (p testPlugin) Start(context.Context) error {
	*p.events = append(*p.events, "start:"+p.name)
	return nil
}
func (p testPlugin) Stop(context.Context) error {
	*p.events = append(*p.events, "stop:"+p.name)
	return nil
}
func TestRuntimeRegistration(t *testing.T) {
	events := []string{}
	m := NewManager()
	if err := m.Register(context.Background(), testPlugin{"a", &events}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Get("a"); !ok {
		t.Fatal("plugin not registered")
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"start:a", "stop:a"}) {
		t.Fatalf("events=%v", events)
	}
}

type failStopPlugin struct {
	testPlugin
	fail bool
}

func (p *failStopPlugin) Stop(context.Context) error {
	if p.fail {
		p.fail = false
		return errors.New("temporary stop failure")
	}
	*p.events = append(*p.events, "stop:"+p.name)
	return nil
}
func TestCloseCanRetryFailedPlugin(t *testing.T) {
	events := []string{}
	p := &failStopPlugin{testPlugin: testPlugin{name: "retry", events: &events}, fail: true}
	m := NewManager()
	if err := m.Register(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(context.Background()); err == nil {
		t.Fatal("expected close error")
	}
	if _, ok := m.Get("retry"); !ok {
		t.Fatal("failed plugin should remain registered")
	}
	if err := m.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Get("retry"); ok {
		t.Fatal("plugin still registered")
	}
}

type lookupPlugin struct {
	manager *Manager
	name    string
}

func (p lookupPlugin) Name() string                { return p.name }
func (p lookupPlugin) Start(context.Context) error { _, _ = p.manager.Get("base"); return nil }
func (p lookupPlugin) Stop(context.Context) error  { return nil }
func TestPluginStartCanReadRegistry(t *testing.T) {
	m := NewManager()
	events := []string{}
	if err := m.Register(context.Background(), testPlugin{name: "base", events: &events}); err != nil {
		t.Fatal(err)
	}
	if err := m.Register(context.Background(), lookupPlugin{manager: m, name: "lookup"}); err != nil {
		t.Fatal(err)
	}
}
func TestWASMRejectsModuleWithoutABI(t *testing.T) {
	ctx := context.Background()
	runtime := NewWASMRuntime(ctx)
	defer runtime.Close(ctx)
	minimal := []byte{0, 97, 115, 109, 1, 0, 0, 0}
	if err := runtime.Load(ctx, "empty", minimal); err == nil {
		t.Fatal("expected missing ABI error")
	}
	if _, err := runtime.Invoke(ctx, "missing", nil); err == nil {
		t.Fatal("expected missing module error")
	}
}

func TestWASMInvokeABI(t *testing.T) {
	// alloc returns offset 0; handle returns the input length with output offset 0.
	module := []byte{
		0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
		0x01, 0x0c, 0x02, 0x60, 0x01, 0x7f, 0x01, 0x7f, 0x60, 0x02, 0x7f, 0x7f, 0x01, 0x7e,
		0x03, 0x03, 0x02, 0x00, 0x01,
		0x05, 0x03, 0x01, 0x00, 0x01,
		0x07, 0x1b, 0x03,
		0x06, 'm', 'e', 'm', 'o', 'r', 'y', 0x02, 0x00,
		0x05, 'a', 'l', 'l', 'o', 'c', 0x00, 0x00,
		0x06, 'h', 'a', 'n', 'd', 'l', 'e', 0x00, 0x01,
		0x0a, 0x0c, 0x02, 0x04, 0x00, 0x41, 0x00, 0x0b, 0x05, 0x00, 0x20, 0x01, 0xad, 0x0b,
	}
	ctx := context.Background()
	runtime := NewWASMRuntime(ctx)
	defer runtime.Close(ctx)
	if err := runtime.Load(ctx, "echo", module); err != nil {
		t.Fatal(err)
	}
	output, err := runtime.Invoke(ctx, "echo", []byte("hello wasm"))
	if err != nil {
		t.Fatal(err)
	}
	if string(output) != "hello wasm" {
		t.Fatalf("output=%q", output)
	}
	if err := runtime.Unload(ctx, "echo"); err != nil {
		t.Fatal(err)
	}
}

func TestBuiltinPluginRegistration(t *testing.T) {
	const name = "aisearchkit-test-builtin"
	events := []string{}
	if err := RegisterBuiltin(name, func() Plugin { return testPlugin{name: name, events: &events} }); err != nil {
		t.Fatal(err)
	}
	manager := NewManager()
	if err := manager.LoadBuiltins(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := manager.Get(name); !ok {
		t.Fatal("builtin plugin not loaded")
	}
	if err := manager.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestUnregisterAndStartFailure(t *testing.T) {
	manager := NewManager()
	if err := manager.Unregister(context.Background(), "missing"); err == nil {
		t.Fatal("expected missing plugin error")
	}
	if err := manager.Register(context.Background(), nil); err == nil {
		t.Fatal("expected nil plugin error")
	}
	if err := manager.Register(context.Background(), testPlugin{name: ""}); err == nil {
		t.Fatal("expected empty plugin name error")
	}
	startErr := errors.New("start failed")
	failed := startFailPlugin{err: startErr}
	if err := manager.Register(context.Background(), failed); !errors.Is(err, startErr) {
		t.Fatalf("Register error=%v", err)
	}
	if _, ok := manager.Get("failed"); ok {
		t.Fatal("failed plugin was published")
	}

	events := []string{}
	if err := manager.Register(context.Background(), testPlugin{name: "remove", events: &events}); err != nil {
		t.Fatal(err)
	}
	if err := manager.Unregister(context.Background(), "remove"); err != nil {
		t.Fatal(err)
	}
	if _, ok := manager.Get("remove"); ok {
		t.Fatal("unregistered plugin still present")
	}
	if !reflect.DeepEqual(events, []string{"start:remove", "stop:remove"}) {
		t.Fatalf("events=%v", events)
	}
}

type startFailPlugin struct{ err error }

func (p startFailPlugin) Name() string                { return "failed" }
func (p startFailPlugin) Start(context.Context) error { return p.err }
func (p startFailPlugin) Stop(context.Context) error  { return nil }

func TestWASMLoadFileErrors(t *testing.T) {
	ctx := context.Background()
	runtime := NewWASMRuntime(ctx)
	defer runtime.Close(ctx)
	if err := runtime.LoadFile(ctx, "missing", "/definitely/not/a/module.wasm"); err == nil {
		t.Fatal("expected file read error")
	}
	path := t.TempDir() + "/empty.wasm"
	if err := os.WriteFile(path, []byte{0, 97, 115, 109, 1, 0, 0, 0}, 0600); err != nil {
		t.Fatal(err)
	}
	if err := runtime.LoadFile(ctx, "empty", path); err == nil {
		t.Fatal("expected ABI validation error")
	}
	if err := runtime.Unload(ctx, "missing"); err == nil {
		t.Fatal("expected missing module error")
	}
}
