# Plugin model

## Build-time plugins

A package can expose a factory using `plugin.RegisterBuiltin` from `init`, or generated application wiring can call it explicitly. Importing the package is the opt-in boundary; the framework does not scan the filesystem or load arbitrary Go code.

## Runtime Go plugins

`plugin.Manager.Register` starts and publishes an implementation while serializing lifecycle operations. A failed start is never published. `Unregister` and `Close` stop plugins in reverse registration order. Runtime registration is useful when the application already has a Go implementation available in memory.

## Runtime WASM modules

`plugin.WASMRuntime` loads `.wasm` modules using wazero. Modules have no implicit host capabilities and are limited to 256 memory pages by default (16 MiB). Context cancellation interrupts execution and closes the affected module. The ABI is intentionally small:

- Export linear memory.
- Export `alloc(i32 size) -> i32` to allocate an input/output buffer.
- Export `handle(i32 input_ptr, i32 input_len) -> i64`.
- Return `(output_ptr << 32) | output_len` from `handle`.
- Optionally export `framework_plugin_init() -> ()` for one-time initialization.

The runtime copies input into module memory and copies output back out. A WASM module must not assume that pointers survive beyond a call. Host functions, capabilities, plugin manifests, version negotiation, and streaming ABI are future extension points; no host filesystem or network access is granted by default.
