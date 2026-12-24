<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-dark.png" />
  <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-light.png" />
  <img alt="VerdorDaemon · Local-First Execution Kernel" src="https://raw.githubusercontent.com/VerdorAI/.github/main/profile/assets/verdor-banner-light.png" width="100%" />
</picture>

<h1>VerdorDaemon</h1>

<p>
  <strong>Pure-Go, Zero-CGO Single-Binary Execution Kernel for Verdor (幽篁)</strong><br />
  Local-First Autonomy · Multi-Harness Orchestration · Virtual Project Spaces · Five-Tier E2EE Transport · Multi-Runtime Plugin Host
</p>

<p>
  <a href="./README.md">简体中文</a> · <strong>English</strong>
</p>

<p>
  <a href="https://github.com/VerdorAI/VerdorDaemon/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/VerdorAI/VerdorDaemon/ci.yml?branch=master&style=flat-square&label=CI" alt="CI Status" /></a>
  <a href="https://github.com/VerdorAI/VerdorDaemon/releases"><img src="https://img.shields.io/github/v/release/VerdorAI/VerdorDaemon?include_prereleases&style=flat-square&color=2B5B84" alt="Release" /></a>
  <img src="https://img.shields.io/badge/Go-1.26%20(CGO__ENABLED%3D0)-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26" />
  <a href="https://ghcr.io/verdorai/verdor-daemon"><img src="https://img.shields.io/badge/Container-GHCR-3B4252?style=flat-square&logo=docker&logoColor=white" alt="GHCR Image" /></a>
  <a href="https://github.com/VerdorAI/.github/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-MIT-4A6B5D?style=flat-square" alt="MIT License" /></a>
</p>

<p>
  <a href="#key-features">Features</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#cli-reference">CLI Reference</a> ·
  <a href="#development--verification">Development</a> ·
  <a href="#verdor-ecosystem">Ecosystem</a>
</p>

</div>

---

## Overview

**VerdorDaemon** (binary: `verdor`) is the resident host kernel of the **Verdor (幽篁, `verdor.dev`)** ecosystem. Compiled as a pure Go 1.26, zero-CGO single binary, it serves `verdor.core.v1` gRPC APIs to `VerdorDesktop` (Electron & pure Web SPA), `VerdorCLI`, and `VerdorMobile`, keeping session histories, multi-agent orchestration, workspace isolation, managed PTYs, MCP bridging, and plugin execution strictly local on your machine.

---

## Key Features

- **Multi-Session Actors & Single-Writer SQLite WAL**: Coordinates concurrent sessions via `DaemonCorePool` and serialized per-session `SessionActor` loops backed by SQLite WAL. Enforces atomic **First-Decision-Wins** cross-device approval resolution and automatic `STREAM_GAP` snapshot recovery.
- **Unified Multi-Harness Orchestration (`AgentHarness`)**:
  - Built-in **Bamboo** engine plus lightweight platform AI helpers (auto-titling, summaries, `models.dev` catalog matching);
  - Native drivers for **Claude Code** (bidirectional `stream-json`), **OpenAI Codex** (`app-server` JSON-RPC 2.0), **Pi Coding Agent** (`pi --mode rpc`), **Antigravity**, and **ACP (Agent Client Protocol)** agents;
  - Lazy wakeup, idle eviction, bucketed ACP process pooling, live `Steer` / `FollowUp` intervention, and lossless conversation/file rollback.
- **Five-Tier Secure Transport & Zero-Knowledge Relay**: Supports Local UDS (`< 100` UTF-8 bytes), Tailscale Direct TLS 1.3, SSH UDS Tunnel, `frp` Direct TLS, and **VerdorHub Zero-Knowledge Relay** (Noise `NK` + `yamux` E2EE with a built-in Connect HTTP/1.1 JSON Bridge for browser clients).
- **Virtual Project Spaces (`p/<hash>/`) & Zero-Restart Worktree Switching**: Builds symlink / Windows NTFS Junction sandboxes strictly from user-registered repositories, enabling zero-mount chat, dynamic multi-repo mounting via human-approved `request_project_mount`, `os.OpenRoot` traversal protection, and `SubSession` scope arbitration.
- **Embedded Aggregated MCP Gateway & Dynamic Skills**: Local `127.0.0.1:0` MCP aggregation gateway secured by per-session 32-byte Bearer tokens, paired with on-demand symlink Skill projection (zero pollution to source repos).
- **Multi-Runtime Open Plugin Host**: Runs `go-grpc-plugins` (isolated subprocesses), `wazero` (pure-Go WASM sandbox), `mcp`, and embedded `builtin` plugins (disabled by default, opt-in, including `verdor-github`), with default-deny `manifest_hash` workspace trust grants and Codex/Claude plugin import.
- **Artifact CAS & Managed Background PTYs**: Content-addressed SHA-256 artifact versioning with cross-version comment re-anchoring; dual interactive/background PTYs (`xpty`) with `ClaimViewport` arbitration and OS process-tree supervision (Unix PGID / Windows Job Object).
- **Signed Self-Updates & Host Security Baseline**: Pure-stdlib multi-source downloader with SHA-256 + Ed25519 verification and atomic binary replacement; enforces `0700` private directories, `0600` secret files, symlink rejection, and 4-layer SSRF protection for link previews.

---

## Architecture

```mermaid
flowchart TB
  Clients["Clients<br/>VerdorDesktop / VerdorCLI / VerdorMobile"]

  subgraph Ingress["Transport & Assembly (internal/transport · internal/app)"]
    UDS["Local UDS / Direct TLS 1.3"]
    Relay["VerdorHub Noise NK + yamux<br/>& Connect HTTP/1.1 Bridge"]
  end

  subgraph Runtime["Core Runtime & Persistence (internal/daemon · internal/storage)"]
    Pool["DaemonCorePool & SessionActor<br/>ApprovalBroker · NoticeBus"]
    DB["Single-Writer SQLite WAL<br/>database.sqlite3"]
  end

  subgraph Capabilities["Domain Subsystems"]
    Harness["Multi-Harness Routing (internal/harness)<br/>Bamboo / Claude / Codex / Pi / ACP"]
    Project["Virtual Projects & Workspace<br/>p/hash · os.OpenRoot · Git Worktree"]
    MCP["Aggregated MCP Bridge & Dynamic Skills<br/>internal/mcpbridge · internal/skills"]
    Plugin["Multi-Runtime Plugin Host<br/>gRPC / wazero WASM / MCP / Builtin"]
    Aux["Artifact CAS · Managed PTYs · Supervisor<br/>internal/artifact · background · supervisor"]
  end

  Clients --> UDS
  Clients --> Relay
  UDS --> Pool
  Relay --> Pool
  Pool --> DB
  Pool --> Harness
  Pool --> Project
  Pool --> MCP
  Pool --> Plugin
  Pool --> Aux
```

See [ARCHITECTURE.md](./ARCHITECTURE.md) and [INITDEEP.md](./INITDEEP.md) for detailed layer boundaries and invariants.

---

## Quick Start

### Option 1: One-Line Native Binary Installer (Recommended)

**macOS / Linux:**

```bash
curl -fsSL https://verdor.dev/install.sh | VERDOR_APP=daemon bash
```

**Windows (PowerShell):**

```powershell
$env:VERDOR_APP="daemon"; irm https://verdor.dev/install.ps1 | iex
```

> By default, the verified binary is installed to `~/.verdor/bin/verdor` (`%USERPROFILE%\.verdor\bin\verdor.exe` on Windows). Prebuilt binaries are also available on [GitHub Releases](https://github.com/VerdorAI/VerdorDaemon/releases) and [verdor.dev/update](https://verdor.dev/update).

Start the daemon and inspect its host fingerprint:

```bash
# Run in foreground
verdor daemon --foreground

# Inspect node identity & 8-char TOFU short fingerprint (XXXX-XXXX)
verdor identity
```

### Option 2: Docker Compose (Remote Dev Box / Server)

Use the included [docker-compose.yml](./docker-compose.yml) to run the official unprivileged (`10001:10001`) multi-arch container:

```bash
# 1. Start the daemon container (default: ghcr.io/verdorai/verdor-daemon:latest)
docker compose up -d

# 2. Check node identity & TOFU fingerprint
docker exec verdor-daemon verdor identity

# 3. Inspect runtime status
docker exec verdor-daemon verdor ctl status --json
```

> To build from local source: `docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build`.

### Option 3: Build from Source

Requires **Go 1.26+** (no C compiler required):

```bash
git clone https://github.com/VerdorAI/VerdorDaemon.git
cd VerdorDaemon

CGO_ENABLED=0 go build -o ./bin/verdor ./cmd/verdor
./bin/verdor version
```

---

## CLI Reference

| Command | Description |
| --- | --- |
| `verdor daemon [--foreground] [--ephemeral] [--socket <path>]` | Start the persistent host daemon or an isolated `--ephemeral` sidecar |
| `verdor once "<prompt>" [--harness <kind>] [--workspace <dir>] [--model <provider/id>]` | Execute a single non-interactive turn for scripting or reproduction |
| `verdor identity [--json]` | Display host node ID, public key, and 8-character TOFU short fingerprint |
| `verdor ctl <status\|stop\|restart\|doctor\|harnesses\|identity> [--json]` | Inspect, stop, restart, or diagnose the daemon and probe installed harnesses |
| `verdor mcp-bridge [--session <id>]` | Run as the embedded aggregated MCP bridge entrypoint for external harnesses |
| `verdor update [--check] [--channel stable\|beta\|nightly] [--restart]` | Check and apply SHA-256 + Ed25519 verified self-updates |
| `verdor version` | Print binary version and build metadata |

> Pass `--home <dir>` or `--verdor-home <dir>` (or `VERDOR_HOME`) for fully isolated development/testing runtimes.

---

## Project Structure

```text
VerdorDaemon/
├── cmd/verdor/          # Single-binary CLI entrypoint
├── proto/               # Authoritative verdor.core.v1 & verdor.plugin.v1 Protobuf schemas
├── gen/                 # Generated stubs via buf generate (do not hand-edit)
├── pkg/pluginsdk/       # Standalone external Go gRPC plugin SDK (zero internal/* imports)
├── plugins/             # Embedded built-in plugins (verdor-github & open API conformance suite)
├── examples/plugins/    # Reference plugin examples (gRPC / WASM)
├── internal/
│   ├── app/             # Runtime wiring, CLI dispatch, HostLock & lock-handoff restart
│   ├── daemon/          # DaemonCorePool, SessionActor, ApprovalBroker & gRPC adapters
│   ├── storage/         # Single-writer SQLite WAL store & versioned migrations
│   ├── transport/       # UDS, Direct TLS 1.3 & VerdorHub Noise NK/yamux/Connect bridge
│   ├── harness/         # Multi-harness routing (Bamboo / Claude / Codex / Pi / Antigravity / ACP)
│   ├── project/         # Virtual project projections p/<hash>/, atomic mounts & ScopeArbiter
│   ├── workspace/       # File preview, Git cache/Worktree & FS watchers
│   ├── artifact/        # Content-addressed SHA-256 artifact store, diff & comment re-anchoring
│   ├── mcpbridge/       # Aggregated MCP gateway & external MCP server pool
│   ├── plugin/          # Multi-runtime plugin host, secrets store & external plugin importer
│   ├── skills/          # Dynamic Skill discovery & symlink projection
│   ├── background/      # Interactive & session background PTY manager
│   ├── supervisor/      # Unix PGID / Windows Job Object process-tree supervisor
│   ├── preview/         # 4-layer SSRF-hardened link preview & image proxy
│   ├── updater/         # Stdlib multi-source verified self-updater
│   ├── config/          # ~/.verdor/daemon/ layout, permission guards & ConfigService
│   └── contracts/       # Pure domain models, sentinel errors & cross-package interfaces
├── Dockerfile           # Multi-arch Alpine unprivileged container image
└── docker-compose.yml   # Production container orchestration
```

---

## Development & Verification

```bash
# Run all unit and integration tests
go test ./...

# Run static analysis
go vet ./...

# Verify pure-Go zero-CGO build
CGO_ENABLED=0 go build ./cmd/verdor

# Regenerate gRPC stubs after editing proto/ (sync changes to VerdorCLI & VerdorDesktop)
buf generate proto
```

**Engineering Guardrails**:
- Never hand-edit generated files under `gen/`;
- Keep `internal/contracts` pure, and never import `internal/*` from `pkg/pluginsdk` or `plugins/`;
- Preserve the `CGO_ENABLED=0` baseline and follow the [VerdorDaemon Dependency Registry](https://github.com/VerdorAI/VerdorDocument/blob/master/engineering/spec/0010-stack-daemon-library-registry.md).

---

## Verdor Ecosystem

| Repository | Description |
| --- | --- |
| **[VerdorDesktop](https://github.com/VerdorAI/VerdorDesktop)** | Electron 45 + React 19 desktop workbench & pure Web SPA |
| **[VerdorCLI](https://github.com/VerdorAI/VerdorCLI)** | Rust CLI, interactive REPL & full-screen TUI client |
| **[VerdorHub](https://github.com/VerdorAI/VerdorHub)** | Optional self-hosted zero-knowledge relay & account hub |
| **[VerdorPlugins](https://github.com/VerdorAI/VerdorPlugins)** | Official plugin marketplace, reference templates & community registry |
| **[VerdorIndex](https://github.com/VerdorAI/VerdorIndex)** | `verdor.dev` portal, install scripts & multi-client update center |
| **[VerdorDocument](https://github.com/VerdorAI/VerdorDocument)** | Central engineering docs, RFC/ADRs, specs & design system |

---

## Contributing, Security & License

- **Contributing**: Read our [Contributing Guide](https://github.com/VerdorAI/.github/blob/main/CONTRIBUTING.md) and [Code of Conduct](https://github.com/VerdorAI/.github/blob/main/CODE_OF_CONDUCT.md).
- **Security**: Never disclose vulnerabilities publicly; see [SECURITY.md](https://github.com/VerdorAI/.github/blob/main/SECURITY.md).
- **Deep Dive**: Explore [INITDEEP.md](./INITDEEP.md), [ARCHITECTURE.md](./ARCHITECTURE.md), and [AGENTS.md](./AGENTS.md).
- **License**: Released under the [MIT License](https://github.com/VerdorAI/.github/blob/main/LICENSE).
