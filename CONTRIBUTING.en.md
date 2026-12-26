# Contributing to VerdorDaemon

[简体中文](./CONTRIBUTING.md) · **English**

Thank you for your interest in the **Verdor (`verdor.dev`) Daemon Kernel (`VerdorDaemon`)**!

## PR & Issue Collaboration Policy (Required Reading)

1. **External PRs Are Not Accepted at This Stage**: The project is still under active core architecture and capability development; **all external Pull Requests are currently declined**. Please submit an **Issue** for bug reports or suggestions.
2. **`Fix`-Only PRs Once PRs Open**: Once the core software matures and PRs officially open, **only `Fix` PRs (bug fixes, regression patches, config/documentation corrections)** will be accepted to enable rapid patching of existing functionality.
3. **No Direct `Feature` PRs — Submit an Issue First**: Unsolicited `Feature` PRs tend to reflect divergent individual ideas and directions, making the software bloated, mutually conflicting, and unmaintainable. Please propose any new feature or architectural ideas via an **Issue**; implementation will proceed only after core-team review and decision.

> The environment setup, layering red lines, and local checks below serve core development, local issue reproduction, and the baseline for future `Fix` patch PRs (see [INITDEEP.md](./INITDEEP.md) and [ARCHITECTURE.md](./ARCHITECTURE.md) for module navigation).

---

## Environment Requirements

- **Go 1.26+** (pure-Go builds across the entire repository, no C compiler needed, strict `CGO_ENABLED=0` baseline);
- **`buf`** toolchain when modifying `.proto` files under `proto/`.

---

## Local Verification Commands

Ensure all checks below pass from the repository root before submitting changes:

```bash
# Run all unit and integration tests
go test ./...

# Run static analysis
go vet ./...

# Verify pure-Go zero-CGO single-binary build
CGO_ENABLED=0 go build ./cmd/verdor
```

For fast package-scoped iteration or race detection:

```bash
go test -race ./internal/<package>/...
go test ./plugins/... ./pkg/pluginsdk/...
```

---

## Core Development Conventions & Red Lines

1. **Single Source of Truth for Protocols (`proto/` → `gen/`)**:
   - `proto/verdor/core/v1/*.proto` and `proto/verdor/plugin/v1/*.proto` are the sole protocol source of truth;
   - **Never hand-edit generated `.pb.go` or `_grpc.pb.go` files under `gen/`**;
   - After editing `.proto` files, run `buf generate proto` to regenerate `gen/` and sync contract updates to `VerdorCLI` and `VerdorDesktop`.
2. **Module Layering & Zero Reverse Dependencies**:
   - `internal/contracts` holds pure domain contracts and interfaces only and must never import any `internal/*` implementation package;
   - `internal/daemon` must never import `internal/storage`, `internal/config`, `internal/harness`, `internal/plugin`, `internal/project`, `internal/skills`, or `internal/mcpbridge` directly — cross-module collaboration flows through `internal/contracts` wired in `internal/app`;
   - `pkg/pluginsdk` and `plugins/` must never import any `internal/*` package (`plugins/` also forbids `os/exec`, enforced by `plugins/import_boundary_test.go`).
3. **Dependency Governance Gate**:
   - Follow [Dependency Governance & OSS Reuse (spec/0009)](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0009-stack-dependency-governance-and-oss-reuse.md) and the [VerdorDaemon Library Registry (spec/0010)](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0010-stack-daemon-library-registry.md);
   - Prefer the Go standard library and registered OSS libraries; never add unreviewed third-party dependencies or break the `CGO_ENABLED=0` baseline.
4. **Security & Storage Invariants**:
   - Enforce mode `0700` on all private directories and `0600` on sensitive files (protected NTFS DACLs on Windows), rejecting symlinks and Reparse Points;
   - Keep Unix Domain Socket paths and temporary takeover paths strictly `< 100` UTF-8 bytes;
   - SQLite persistence permits strictly monotonic forward-only schema migrations — never mutate previously released migrations;
   - All subprocess lifecycle management must be wired through `internal/supervisor` process groups / Job Objects.
5. **Documentation & Testing Standards**:
   - Maintain clear GoDoc comments on exported symbols and package entry points;
   - Accompany bug fixes and behavioral changes with deterministic unit or regression tests free of external network dependencies or flaky sleeps.

---

## Submission Workflow (Applicable Once `Fix` PRs Open / Core Baseline)

> Reminder: **External PRs are declined at the current stage** — please file an Issue to report bugs or propose new features. Once PRs open after core completion, external PRs are restricted to `Fix` patches only.

1. Fork the repository and create a focused fix branch from `master` (e.g. `fix/...`) without bundling unapproved new features;
2. Implement the minimal patch with regression tests and verify `go test ./...`, `go vet ./...`, and `CGO_ENABLED=0 go build ./cmd/verdor` all pass;
3. Open a concise `Fix` Pull Request detailing reproduction steps, root cause, verification results, and any cross-repo `proto/` sync requirements.

---

## Security & Code of Conduct

- Do not report security vulnerabilities in public Issues — follow the private reporting channels in [SECURITY.en.md](./SECURITY.en.md);
- All participants must abide by the [Code of Conduct](./CODE_OF_CONDUCT.en.md).
