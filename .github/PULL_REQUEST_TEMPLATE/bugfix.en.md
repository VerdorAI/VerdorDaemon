[简体中文](./bugfix.md) · **English**

> **PR Collaboration Policy**: External Pull Requests are declined at the current stage; once PRs open after core completion, external contributions are restricted to **focused `Fix` rapid-patch PRs only** (never bundle unapproved features; see [CONTRIBUTING.en.md](../../CONTRIBUTING.en.md)).

<!-- PR title format: fix(<module>): <concise bugfix summary>; never include emojis in title or body -->

| Field | Details |
| ---- | ---- |
| Release Type | Bugfix (fixbug) |
| Scope | <!-- Modules, interfaces, or workflows affected by the bug --> |
| Compatibility | Backward-compatible |
| Rollout Impact | <!-- Hotfix / Regular merge for next release --> |
| Summary | <!-- 1-2 sentences summarizing the fixed bug and root cause --> |

## Bug & Root Cause (Why This Change)

- Symptom: <!-- Observed failure, error logs, or trigger conditions -->
- Root cause: <!-- Trace the actual root cause in code rather than applying a surface workaround -->

## Fix Implementation

- <!-- Describe the minimal fix, why it safely restores invariants, and why no unintended side effects are introduced -->

## Verification & Boundaries

- Reproduction & regression tests: `go test ./... && go vet ./... && CGO_ENABLED=0 go build ./cmd/verdor` (<!-- include reproduction steps, new regression tests, and pass evidence -->)
- Impact & rollout boundary: <!-- Blast-radius assessment on neighboring modules; merging to main does not equal deployed in production -->

## References

- Related plan: part of #<!-- Plan Issue number; use VerdorAI/<repo>#number for cross-repo links, or remove if N/A -->
- Related issue: Closes #<!-- Bug Issue number; use VerdorAI/<repo>#number for cross-repo links -->
- Source reference: <!-- Related investigation notes, error source, or commit permalink -->

## Pre-Submission Checklist

- [ ] Minimal-fix discipline followed: no unrelated refactors, formatting noise, or unapproved features bundled
- [ ] Root cause fixed at the source (no symptom-level workaround) with reliable automated regression verification
- [ ] Pure-Go `CGO_ENABLED=0` baseline preserved; `gen/` never hand-edited (`buf generate proto` run and cross-repo sync noted if `proto/` changed)
- [ ] Layering boundaries intact for `internal/contracts`, `pkg/pluginsdk`, and `plugins/` (zero `internal/*` or `os/exec` in `plugins/`)
- [ ] Private dirs `0700`, sensitive files `0600`, symlink rejection, and UDS `< 100` UTF-8 bytes preserved; no unreviewed third-party dependencies added (dependency, protocol, or architecture changes involve team decisions and require maintainer review)
- [ ] Zero emojis, plaintext keys, credentials, or local absolute paths in PR text or commits
