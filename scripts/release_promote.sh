#!/usr/bin/env bash
##
## Manually promote a release candidate to a stable tag.
## Normally release-promote.yml does this when the sign-off PR is merged; use this
## only if that workflow failed.
##
## Usage: ./scripts/release_promote.sh [--dry-run] [--yes] <rc-tag>
##
## Tags the current origin/main as vX.Y.Z, after checking that origin/main contains
## the RC commit (i.e. the sign-off PR for <rc-tag> was merged).
##
set -euo pipefail

REMOTE="origin"
DRY_RUN=false
SKIP_CONFIRM=false
RC_TAG=""

log_info()  { echo "[INFO] $1" >&2; }
log_error() { echo "[ERROR] $1" >&2; }

show_help() { sed -n '2,11p' "$0" | sed 's/^## \{0,1\}//'; }

while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=true; shift ;;
        --yes|-y) SKIP_CONFIRM=true; shift ;;
        -h|--help) show_help; exit 0 ;;
        -*) log_error "Unknown option: $1"; show_help; exit 1 ;;
        *)
            if [ -n "$RC_TAG" ]; then log_error "Only one RC tag allowed"; exit 1; fi
            RC_TAG="$1"; shift ;;
    esac
done

if [[ ! "$RC_TAG" =~ ^v[0-9]+\.[0-9]+\.[0-9]+-rc\.[0-9]+$ ]]; then
    log_error "Expected an RC tag like v0.1.0-rc.1 (got: '${RC_TAG}')"
    exit 1
fi
STABLE="${RC_TAG%%-rc.*}"

cd "$(git rev-parse --show-toplevel)"
git fetch -q --tags "$REMOTE" main

git rev-parse -q --verify "refs/tags/$RC_TAG" >/dev/null || { log_error "$RC_TAG does not exist"; exit 1; }
if git rev-parse -q --verify "refs/tags/$STABLE" >/dev/null; then
    log_error "$STABLE already exists"
    exit 1
fi
if ! git merge-base --is-ancestor "$RC_TAG^{commit}" "$REMOTE/main"; then
    log_error "$REMOTE/main does not contain $RC_TAG; merge sign-off/$RC_TAG first"
    exit 1
fi
TARGET=$(git rev-parse "$REMOTE/main")

if [ "$DRY_RUN" = true ]; then
    log_info "[DRY-RUN] Would tag $STABLE at $(git rev-parse --short "$TARGET") ($REMOTE/main) and push it"
    exit 0
fi

if [ "$SKIP_CONFIRM" = false ]; then
    read -r -p "Tag $STABLE at $(git rev-parse --short "$TARGET") ($REMOTE/main)? [y/N]: " confirm
    [[ "$confirm" =~ ^[Yy]$ ]] || { log_info "Cancelled"; exit 0; }
fi

git tag -a "$STABLE" "$TARGET" -m "Release $STABLE (promoted from $RC_TAG)"
if ! git push "$REMOTE" "$STABLE"; then
    log_error "Failed to push $STABLE; removing local tag"
    git tag -d "$STABLE" >/dev/null || true
    exit 1
fi
log_info "Pushed $STABLE. Create the GitHub Release and the main -> dev backmerge PR by hand (see docs/release.md)."
