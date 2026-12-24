# CI

`.github/workflows/ci.yml` runs on every pull request and on pushes to `dev` and `main`. It has one job, `go`, which checks out the liquibook submodule:

| Step | Command |
|------|---------|
| third-party notices | `scripts/check_notices.sh` |
| go vet | `go vet ./...` |
| go test | `go test -race ./...` |
| viewer test | `node --test internal/server/viewer.test.cjs` |
| engine build | `make engine` |
| engine ctest | `ctest --test-dir engine/build --output-on-failure` |

The `dev` and `main` rulesets require the `go` check, so renaming the job means updating the rulesets too. Branches and the release workflows (`release-rc.yml`, `release-promote.yml`) are described in [release.md](release.md).

PR CI does not run the engine Python tests or the engine sanity run. `make test` runs them together with all the checks above, locally and in `release-rc.yml` for every release candidate.

Neither runs `scripts/sbe_conformance.sh`, because it downloads the Binance schema files. Run it after a change in `internal/sbe`. Neither runs `scripts/compat_check.sh`, which needs Docker and downloads the official connectors. Run it after a change in the spot API.
