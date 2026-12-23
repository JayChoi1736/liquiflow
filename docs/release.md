# Branches and releases

## Branches

| Branch | Role | Merge method |
|--------|------|--------------|
| `dev` | Default branch. Every feature, test and docs PR targets `dev`. | Squash or merge commit |
| `main` | Released code. Changes only through `sign-off/*` PRs. | Merge commit only |
| `sign-off/vX.Y.Z-rc.N` | Release review branch created by the RC workflow | — |

Both branches are protected by repository rulesets: direct pushes, force pushes and deletion are blocked, and a PR can merge only after the CI `go` check passes. No review approval is required.

## Release flow

1. **Pick the version:** when the next version is decided, merge a PR into `dev` that changes `VERSION` (or run `./scripts/set_version.sh X.Y.Z`). This can be skipped if the current version is already released; the script then bumps the patch.
2. **RC tag:** run from the tip of `dev`.
   ```sh
   git switch dev && git pull --ff-only
   ./scripts/release_rc.sh --dry-run   # show the tag it would create
   ./scripts/release_rc.sh             # create and push vX.Y.Z-rc.N
   ```
   - Refuses if HEAD is not `origin/dev`.
   - Bumps the patch while `vX.Y.Z` already exists.
   - Uses the RC number after the highest existing `vX.Y.Z-rc.N`.
3. **`release-rc.yml` runs:**
   - `make test` with the liquibook submodule: engine ctest and Python tests, `go vet`, `go test -race`, viewer test, engine sanity run.
   - Builds `liquiflow-vX.Y.Z-rc.N-linux-amd64.tar.gz` (static `liquiflow`, `lfbench`, `lfbridge`; `liquiflow-engine` built on `ubuntu-latest`; `VERSION`; `README.md`; `LICENSE`; `THIRD_PARTY_NOTICES.md` and `licenses/`, checked by `scripts/check_notices.sh`) with a `SHA256SUMS` file, and attaches them to the GitHub pre-release `vX.Y.Z-rc.N`.
   - Creates the `sign-off/vX.Y.Z-rc.N` branch with `VERSION` set to `X.Y.Z`.
   - Opens the sign-off PR into `main`.
4. **Review:** check the pre-release binaries. If something is wrong, fix it in `dev` and start again at step 2 (`rc.N+1`); close the old sign-off PR.
5. **Merge the sign-off PR** with **Create a merge commit**. That runs `release-promote.yml`:
   - Tags the merge commit `vX.Y.Z`.
   - Creates the GitHub Release with the RC's binaries, renamed to `vX.Y.Z`.
   - Opens a `main` → `dev` backmerge PR.
6. **Merge the backmerge PR** with **Create a merge commit** to bring the version change into `dev`.

If the promote workflow fails, `./scripts/release_promote.sh vX.Y.Z-rc.N` tags `origin/main` by hand (same as `./scripts/release_rc.sh --promote vX.Y.Z-rc.N`). Create the GitHub Release and the backmerge PR yourself in that case.

## Version rules

- Tags: `vX.Y.Z` for releases, `vX.Y.Z-rc.N` for candidates.
- `VERSION` holds `X.Y.Z`. `scripts/set_version.sh X.Y.Z` writes it.
- Container images are not published yet; build them from the `Dockerfile` targets.

## `GH_PAT` secret

When a workflow opens a PR with the default `GITHUB_TOKEN`, GitHub does not run other workflows on that PR. CI would then never run on the sign-off and backmerge PRs and the required check would never finish. The workflows therefore open PRs with the `GH_PAT` secret.

**Create:** GitHub → Settings → Developer settings → Personal access tokens → **Fine-grained tokens** → Generate new token
- Repository access: **Only select repositories** → `liquiflow`
- Repository permissions: **Contents: Read and write**, **Pull requests: Read and write**
- Keep the expiry short and renew it before it expires.

**Register:** repository Settings → Secrets and variables → Actions → New repository secret, named `GH_PAT`. From the CLI: `gh secret set GH_PAT` (paste the value at the prompt).

Without `GH_PAT` the workflows open the PRs with the default token and leave a warning; close and reopen the PR to start CI. Opening PRs with the default token requires Settings → Actions → General → "Allow GitHub Actions to create and approve pull requests".
