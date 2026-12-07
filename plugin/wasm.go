package plugin

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// WASM ABI: export alloc(i32)->i32 and handle(i32 ptr, i32 len)->i64.
// handle returns (output_ptr << 32) | output_len; the module must export memory.
// An optional framework_plugin_init() export is called once after instantiation.
type wasmEntry struct {
	module   api.Module
	compiled wazero.CompiledModule
	callMu   sync.Mutex
}
type WASMRuntime struct {
	mu      sync.RWMutex
	runtime wazero.Runtime
	modules map[string]*wasmEntry
}

func NewWASMRuntime(ctx context.Context) *WASMRuntime {
	cfg := wazero.NewRuntimeConfig().WithMemoryLimitPages(256).WithCloseOnContextDone(true)
	return &WASMRuntime{runtime: wazero.NewRuntimeWithConfig(ctx, cfg), modules: make(map[string]*wasmEntry)}
}
func (w *WASMRuntime) Load(ctx context.Context, name string, source []byte) error {
	if name == "" {
		return errors.New("plugin: wasm name is required")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, exists := w.modules[name]; exists {
		return fmt.Errorf("plugin: wasm %q already loaded", name)
	}
	compiled, err := w.runtime.CompileModule(ctx, source)
	if err != nil {
		return fmt.Errorf("plugin: compile wasm: %w", err)
	}
	mod, err := w.runtime.InstantiateModule(ctx, compiled, wazero.NewModuleConfig().WithName(name))
	if err != nil {
		_ = compiled.Close(ctx)
		return fmt.Errorf("plugin: instantiate wasm: %w", err)
	}
	if init := mod.ExportedFunction("framework_plugin_init"); init != nil {
		if !hasSignature(init, nil, nil) {
			_ = mod.Close(ctx)
			_ = compiled.Close(ctx)
			return errors.New("plugin: framework_plugin_init must have signature ()->()")
		}
		if _, err := init.Call(ctx); err != nil {
			_ = mod.Close(ctx)
			_ = compiled.Close(ctx)
			return fmt.Errorf("plugin: wasm init: %w", err)
		}
	}
	alloc, handle := mod.ExportedFunction("alloc"), mod.ExportedFunction("handle")
	if alloc == nil || handle == nil || mod.Memory() == nil || !hasSignature(alloc, []api.ValueType{api.ValueTypeI32}, []api.ValueType{api.ValueTypeI32}) || !hasSignature(handle, []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}, []api.ValueType{api.ValueTypeI64}) {
		_ = mod.Close(ctx)
		_ = compiled.Close(ctx)
		return errors.New("plugin: wasm must export memory, alloc(i32)->i32 and handle(i32,i32)->i64")
	}
	w.modules[name] = &wasmEntry{module: mod, compiled: compiled}
	return nil
}
func (w *WASMRuntime) Invoke(ctx context.Context, name string, input []byte) ([]byte, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	entry := w.modules[name]
	if entry == nil {
		return nil, fmt.Errorf("plugin: wasm %q not loaded", name)
	}
	entry.callMu.Lock()
	defer entry.callMu.Unlock()
	mod := entry.module
	alloc, handle := mod.ExportedFunction("alloc"), mod.ExportedFunction("handle")
	ptr, err := alloc.Call(ctx, uint64(len(input)))
	if err != nil {
		return nil, err
	}
	if len(ptr) == 0 {
		return nil, errors.New("plugin: wasm alloc returned no pointer")
	}
	if !mod.Memory().Write(uint32(ptr[0]), input) {
		return nil, errors.New("plugin: wasm input is out of bounds")
	}
	packed, err := handle.Call(ctx, ptr[0], uint64(len(input)))
	if err != nil {
		return nil, err
	}
	if len(packed) == 0 {
		return nil, errors.New("plugin: wasm handle returned no value")
	}
	outPtr, outLen := uint32(packed[0]>>32), uint32(packed[0])
	output, ok := mod.Memory().Read(outPtr, outLen)
	if !ok {
		return nil, errors.New("plugin: wasm output is out of bounds")
	}
	return append([]byte(nil), output...), nil
}
func (w *WASMRuntime) Unload(ctx context.Context, name string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	entry := w.modules[name]
	if entry == nil {
		return fmt.Errorf("plugin: wasm %q not loaded", name)
	}
	if err := entry.module.Close(ctx); err != nil {
		return err
	}
	delete(w.modules, name)
	return entry.compiled.Close(ctx)
}
func (w *WASMRuntime) Close(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	var errs []error
	for name, entry := range w.modules {
		if err := entry.module.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s module: %w", name, err))
		}
		if err := entry.compiled.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("%s compiled module: %w", name, err))
		}
	}
	w.modules = nil
	if err := w.runtime.Close(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
func (w *WASMRuntime) LoadFile(ctx context.Context, name, path string) error {
	source, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("plugin: read wasm %q: %w", path, err)
	}
	return w.Load(ctx, name, source)
}

func hasSignature(fn api.Function, params, results []api.ValueType) bool {
	definition := fn.Definition()
	actualParams, actualResults := definition.ParamTypes(), definition.ResultTypes()
	if len(actualParams) != len(params) || len(actualResults) != len(results) {
		return false
	}
	for i := range params {
		if actualParams[i] != params[i] {
			return false
		}
	}
	for i := range results {
		if actualResults[i] != results[i] {
			return false
		}
	}
	return true
}
