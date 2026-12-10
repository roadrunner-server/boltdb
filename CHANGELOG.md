# Changelog

## [6.0.2](https://github.com/roadrunner-server/boltdb/compare/v6.0.1...v6.0.2) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#263](https://github.com/roadrunner-server/boltdb/issues/263)) ([0c0f14f](https://github.com/roadrunner-server/boltdb/commit/0c0f14ff6f399ffdc2b15776e256414355f8ac06))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job context JSON encoding to `encoding/json/v2`. The JSON encoder encodes nil headers as empty objects and rejects invalid UTF-8 strings. See [PR #253](https://github.com/roadrunner-server/boltdb/pull/253).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update test dependencies (`api-go/v6` to `v6.1.0`, `config/v6` to `v6.0.1`, `goridge/v4` to `v4.0.1`, `jobs/v6` to `v6.1.2`, `logger/v6` to `v6.0.1`, `memory/v6` to `v6.0.1`, `pool/v2` to `v2.0.1`, and `rpc/v6` to `v6.0.1`).
