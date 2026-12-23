# CI

`.github/workflows/ci.yml` runs on every pull request and on pushes to `dev` and `main`. It has one job, `go`, which checks out the liquibook submodule:

| Step | Command |
|------|---------|
| third-party notices | `scripts/check_notices.sh` |
| go vet | `go vet ./...` |
| go test | `go test -race ./...` |
| viewer test | `node --test internal/server/viewer.test.cjs` |

The `dev` and `main` rulesets require the `go` check, so renaming the job means updating the rulesets too. Branches and the release workflows (`release-rc.yml`, `release-promote.yml`) are described in [release.md](release.md).

PR CI does not build the C++ engine. `make test` (the notice check, engine ctest, engine Python tests, the Go checks above and an engine sanity run) runs locally and in `release-rc.yml` for every release candidate.
