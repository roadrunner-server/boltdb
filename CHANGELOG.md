# Changelog

## [6.0.3](https://github.com/roadrunner-server/boltdb/compare/v6.0.2...v6.0.3) (2026-12-29)


### Miscellaneous Chores

* **deps:** update endure to v2.7.3 ([f58359b](https://github.com/roadrunner-server/boltdb/commit/f58359bf4d470ce7d86eaa699911e88412f338d4))

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate BoltDB job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #263](https://github.com/roadrunner-server/boltdb/pull/263) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update `go.etcd.io/bbolt` to `v1.5.1`, OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job context JSON encoding to `encoding/json/v2`. The JSON encoder encodes nil headers as empty objects and rejects invalid UTF-8 strings. See [PR #253](https://github.com/roadrunner-server/boltdb/pull/253).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update test dependencies (`api-go/v6` to `v6.1.0`, `config/v6` to `v6.0.1`, `goridge/v4` to `v4.0.1`, `jobs/v6` to `v6.1.2`, `logger/v6` to `v6.0.1`, `memory/v6` to `v6.0.1`, `pool/v2` to `v2.0.1`, and `rpc/v6` to `v6.0.1`).
