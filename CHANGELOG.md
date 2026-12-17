# Changelog

All notable changes to this module are documented here.

## Unreleased

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff. The repository no longer depends on
  go-library-tools; `.golib.yaml`, `modules.json`, `packages.json`, the
  Makefiles, the cspell setup, the API text baseline, the selected-assurance
  workflow and the `.verification` evidence are removed.
- List every `reflect.Kind` in the nil-dependency check for the Golib lint
  floor. Validation results are unchanged.

### Documentation

- Clarify source contracts for defaults, trusted collaborators, cancellation,
  probabilistic probe flow, completion counting, reusable observer slots and
  caller-held permit lifetime beyond active-history limits.

## 1.1.0 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.

## 1.0.3 - 2026-10-06

### Changed

- Update the comparison and benchmark dependency to Failsafe-Go v0.9.8;
  historical performance measurements remain tied to v0.9.6. Production
  throttle behavior, public APIs, and the Go support floor remain unchanged.

## 1.0.2 - 2026-10-02

### Changed

- Update the comparison and benchmark dependency to Failsafe-Go v0.9.7;
  historical performance measurements remain tied to v0.9.6.
- Advance the pinned reusable CI workflow while preserving the independently
  pinned repository tooling.

## 1.0.1 - 2026-09-30

### Security

- Copy bounded policy revisions and retained resource keys so short caller
  substrings cannot pin oversized backing buffers in process memory.
- Recheck cancellation after injected admission collaborators and state-lock
  contention, rejecting observed cancellation before creating history.
- Contain injected-clock panics using wall-clock time; normal window expiry
  and admission rules still apply.
- Document the security threat model and disposition of remaining synchronous
  collaborator, error-traversal, and resource-churn risks.

### Changed

- Adopt the checksum-verified `go-library-tools` v1.3.0 CLI, declare complete
  schema-v2 cohesion metadata for the public module, and expose repository-local
  cohesion and workflow validation targets.

- Pin the `go-library-tools` v1.3.0 reusable workflow so CI enforces the
  repository, workflow, and cohesion contracts while retaining package-owned
  policy and verification evidence.

- Advance to the checksum-verified `go-library-tools` v1.4.0 CLI and make
  local CI enforce online specification authority validation.

- Pin the immutable `go-library-tools` v1.4.0 workflow so CI enforces cohesion
  and specification contracts and resolves published modules from the public
  Go proxy before the immutable bootstrap fallback, preventing fallback bytes
  from shadowing public releases.

- Replace copied repository tooling with the pinned `go-library-tools` v1.0.13
  contract while retaining package-owned policy and verification evidence.

### Documentation

- Add the public package map and actionable overload troubleshooting, enforce
  package-owned documentation checks, handle the Permit recording error in the
  executable example, clarify tag conventions, route vulnerability reports,
  and correct the v1.0.0 release date.

- Add canonical v1 installation, stable Go support, lifecycle and ownership,
  project support, and security-reporting guidance.

- Link the public module to the versioned Golib ecosystem design language and
  publish package-selection guidance through the cohesion catalog metadata.

- Advance the public module links to the versioned v1.4.0 Golib ecosystem
  index and resilience family guidance.

- Replace the archived monorepo link with package-owned documentation.

## 1.0.0 - 2026-08-26

### Changed

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Link the package README to package-owned documentation.

### Added

- Process-local Google SRE requests-versus-accepts adaptive throttling with
  bounded rolling histories and guaranteed probabilistic probe flow.
- Explicit admission, execution, recording, classification, priority, dry-run,
  observer, reset, partition, and immutable snapshot contracts.
- Kubernetes, composition, tuning, security, simulation, benchmark, migration,
  API, and operations guidance.
- Deterministic rolling-window differential tests, fixed-stream statistical and
  lifecycle simulations, expanded fuzz/race/stress/fault/leak campaigns, and a
  pinned Failsafe-Go v0.9.6 probability and performance comparison.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-adaptive-throttle` identity while preserving its documented API and behavior.
- The default classifier now ignores every error; applications must explicitly
  select completed downstream failures or overload evidence. This prevents
  rejections from other local policies from contaminating downstream samples.
