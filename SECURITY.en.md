# Security Policy

[简体中文](./SECURITY.md) · **English**

The **Verdor Daemon (`VerdorDaemon`)** adheres to **Local-First**, **Default-Deny**, and **least-privilege boundary** baselines. All sensitive credentials, code workspaces, external execution harnesses, and plugin sandboxes run under strict control on the user's local host.

## Core Security Baseline

1. **Host Directory Permissions & Symlink Escape Prevention**:
   - `~/.verdor/daemon/`, `hosts/<hosthash>/`, `state/`, `logs/`, `artifacts/`, and task log directories enforce mode `0700`;
   - Sensitive files (`identity.json`, `auth.json`, `direct-key.pem`, `direct_state.json`, `database.sqlite3` plus `-wal`/`-shm`, `automation-secrets.json`, plugin `secrets.json`, etc.) enforce mode `0600` (on Windows, protected NTFS DACLs scoped to the current user + `SYSTEM` + `Administrators`);
   - Symlinks and Windows Reparse Points are rejected globally; core file I/O and Skill/Artifact/Log reads use Go's `os.OpenRoot` to prevent path traversal, explicitly rejecting violations rather than failing silently.
2. **Transport Isolation, UDS Bounds & End-to-End Encryption**:
   - Local UDS paths and temporary takeover paths are strictly `< 100` UTF-8 bytes; Windows Named Pipes bind an SDDL restricted to the current user SID;
   - Direct TLS mandates TLS 1.3 minimum + `"h2"` ALPN, certificate SHA-256 fingerprint pinning, and pre-handshake rejection of non-private/non-Tailscale public WAN IPs (`allow_public_wan` defaults to `false`). Client tokens are stored in `auth.json` solely as SHA-256 hashes, never as plaintext `vdir_` tokens;
   - `VerdorHub` relay uses end-to-end Noise `NK` (`Noise_NK_25519_ChaChaPoly_SHA256`) + `yamux` zero-knowledge encryption so relay servers cannot decrypt payload traffic;
   - `ComputerService` is physically isolated to the local endpoint with OS kernel peer-credential and graphical-session checks (C3) and is never exposed over Direct TLS or Hub Relay. Generic automation webhooks listen independently of the `verdor.core.v1` control plane with constant-time HMAC-SHA256 verification and replay protection.
3. **Default-Deny Plugin Sandbox & Controlled Proxies**:
   - Workspace plugins and high-privilege marketplace packages follow default-deny with `manifest_hash` pinning; any manifest or entrypoint byte change invalidates approval and triggers re-review. Reserved prefixes (`verdor-*`, `core-*`, `builtin-*`, `system-*`) are restricted to built-in official channels;
   - Plugin network and secret access must declare `host.http@v1` / `host.secret@v1` / `host.auth@v1`, proxied and authorized through `HostCallbackHub` with secrets isolated to `<pluginDataDir>/secrets.json` (never touching host `auth.json`);
   - Link preview and plugin HTTP proxies enforce zero-exemption four-layer SSRF protection with pre-dial DNS re-resolution to block private/loopback/CGNAT ranges and DNS rebinding.
4. **Pure Go Zero-CGO & Offline Signature Verification**:
   - The repository maintains a pure-Go `CGO_ENABLED=0` build baseline and in-process `tetratelabs/wazero` WASM sandboxing;
   - Self-update pipelines and marketplace distributions enforce offline SHA-256 + Ed25519 verification; remote self-update and managed installs are disabled by default (`update.allow_remote_update = false`) and can only be enabled via local host configuration.

## Responsible Vulnerability Disclosure

If you discover an authorization bypass, path traversal, symlink escape, SSRF, sandbox escape, credential leak, remote code execution, or cryptographic transport flaw in `VerdorDaemon`, **please do not disclose exploit details in a public Issue or Pull Request**.

Please contact us privately through either channel:

1. **GitHub Security Advisories (Recommended)**: Open a private report at the [VerdorDaemon Security Advisories page](https://github.com/VerdorAI/VerdorDaemon/security/advisories/new);
2. **Security Response Email**: Send details to <gm@x-lf.cn> (preferably with `[VerdorDaemon Security]` in the subject line, along with affected versions, reproduction steps, and expected boundaries).

We will acknowledge receipt within **72 hours**, coordinate remediation once verified, and release security updates and advisories accordingly.
