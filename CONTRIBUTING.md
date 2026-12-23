# Contributing

Thanks for your interest in contributing to AISearchKit Framework. Contributions of bug reports, documentation, tests, and code are welcome.

## Before opening an issue

- Search existing issues and pull requests to avoid duplicates.
- Use the relevant issue template and include a minimal reproduction when reporting a bug.
- For security vulnerabilities, do not open a public issue; follow [SECURITY.md](SECURITY.md).

## Development environment

- Go 1.27.0 or newer; the repository toolchain is pinned to Go 1.27.4.
- Git.

Clone and validate the project:

```sh
git clone https://github.com/aisearchkit/framework.git
cd framework
go mod download
go test ./...
go test -race ./...
go vet ./...
go build ./...
go mod verify

# Complete local verification sequence (format, tests, race, vet, build, modules).
make check
```

## Code guidelines

- Keep packages focused and APIs small, explicit, and documented.
- Preserve compatibility where practical; call out intentional API or behavior changes.
- Handle context cancellation, errors, resource limits, and shutdown paths explicitly.
- Avoid global mutable state and hidden runtime behavior.
- Prefer the Go standard library unless an additional dependency provides clear value.
- Add unit tests for behavior changes and regression tests for bug fixes.
- Add or update benchmarks for performance-sensitive code; include allocation measurements where relevant. Establish a baseline before optimizing and record repeatable results.
- Update documentation and examples when public behavior changes.
- Run `gofmt` on changed Go files and keep `go.mod`/`go.sum` tidy. Document ownership, buffer lifetime, concurrency invariants, and failure behavior for non-trivial code.

## Pull request process

1. Create a focused branch from `main`.
2. Make a small, coherent change with tests and documentation as appropriate.
3. Run the checks listed above and include the results in your pull request.
4. Complete the pull request template, link related issues, and describe compatibility or migration impact.
5. Respond to review feedback and keep the change focused.

By submitting a contribution, you agree that your contribution is provided under the repository's [MIT License](LICENSE). Unless you explicitly state otherwise, you represent that you have the right to submit the contribution under those terms.
