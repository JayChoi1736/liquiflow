#!/usr/bin/env bash
##
## Create and push a release candidate tag (vX.Y.Z-rc.N) from the tip of origin/dev.
##
## Usage: ./scripts/release_rc.sh [--dry-run] [--promote <rc-tag>]
##
##   --dry-run              Print what would happen; create and push nothing
##   --promote <rc-tag>     Manually promote an RC to a stable tag (delegates to release_promote.sh)
##
## The base version is the VERSION file (X.Y.Z). If vX.Y.Z is already
## released, the patch is incremented until a free version is found. The RC number is
## one more than the highest existing vX.Y.Z-rc.N.
##
## Pushing the tag starts .github/workflows/release-rc.yml. See docs/release.md.
##
set -euo pipefail

REMOTE="origin"
RELEASE_BRANCH="dev"
VERSION_FILE="VERSION"

DRY_RUN=false
PROMOTE_TAG=""

log_info()  { echo "[INFO] $1" >&2; }
log_warn()  { echo "[WARN] $1" >&2; }
log_error() { echo "[ERROR] $1" >&2; }
log_dry()   { echo "[DRY-RUN] $1" >&2; }

show_help() { sed -n '2,15p' "$0" | sed 's/^## \{0,1\}//'; }

parse_args() {
    while [ $# -gt 0 ]; do
        case "$1" in
            --dry-run) DRY_RUN=true; shift ;;
            --promote)
                if [ $# -lt 2 ] || [ -z "$2" ] || [[ "$2" == --* ]]; then
                    log_error "--promote requires an RC tag (e.g. v0.1.0-rc.1)"
                    exit 1
                fi
                PROMOTE_TAG="$2"; shift 2 ;;
            -h|--help) show_help; exit 0 ;;
            *) log_error "Unknown option: $1"; show_help; exit 1 ;;
        esac
    done
}

validate_prerequisites() {
    git rev-parse --git-dir >/dev/null 2>&1 || { log_error "Not in a git repository"; exit 1; }
    cd "$(git rev-parse --show-toplevel)"
    git remote | grep -qx "$REMOTE" || { log_error "No '$REMOTE' remote configured"; exit 1; }
}

# HEAD must be exactly origin/dev, so the tag points to a commit that went through PR CI.
validate_head() {
    log_info "Fetching $REMOTE/$RELEASE_BRANCH and tags..."
    git fetch -q --tags "$REMOTE" "$RELEASE_BRANCH"
    local head remote_head
    head=$(git rev-parse HEAD)
    remote_head=$(git rev-parse "$REMOTE/$RELEASE_BRANCH")
    if [ "$head" != "$remote_head" ]; then
        log_error "HEAD ($(git rev-parse --short HEAD)) is not $REMOTE/$RELEASE_BRANCH ($(git rev-parse --short "$remote_head"))"
        log_error "Run: git switch $RELEASE_BRANCH && git pull --ff-only"
        exit 1
    fi
}

detect_version() {
    local name
    name=$(tr -d '[:space:]' < "$VERSION_FILE")
    if [[ ! "$name" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
        log_error "$VERSION_FILE must contain X.Y.Z (got: '${name}')"
        exit 1
    fi
    echo "v$name"
}

# Increment patch while vX.Y.Z already exists as a stable tag.
next_free_version() {
    local version=$1 major minor patch
    while git rev-parse -q --verify "refs/tags/$version" >/dev/null; do
        log_warn "$version is already released"
        IFS=. read -r major minor patch <<EOF
${version#v}
EOF
        version="v${major}.${minor}.$((patch + 1))"
        log_info "Trying $version"
    done
    echo "$version"
}

next_rc_number() {
    local version=$1 prev
    prev=$(git tag -l "${version}-rc.*" | grep -E "^${version//./\\.}-rc\.[0-9]+$" | sort -V | tail -1 || true)
    if [ -z "$prev" ]; then
        echo 1
    else
        log_info "Previous RC: $prev"
        echo $(( ${prev##*rc.} + 1 ))
    fi
}

main() {
    parse_args "$@"
    validate_prerequisites

    if [ -n "$PROMOTE_TAG" ]; then
        local args=()
        [ "$DRY_RUN" = true ] && args+=("--dry-run")
        exec "$(dirname "$0")/release_promote.sh" ${args[@]+"${args[@]}"} "$PROMOTE_TAG"
    fi

    validate_head

    local base version rc tag
    base=$(detect_version)
    log_info "$VERSION_FILE: $base"
    version=$(next_free_version "$base")
    rc=$(next_rc_number "$version")
    tag="${version}-rc.${rc}"

    if [ "$DRY_RUN" = true ]; then
        log_dry "Would run: git tag -a $tag -m 'Release Candidate $tag' $(git rev-parse --short HEAD)"
        log_dry "Would run: git push $REMOTE $tag"
        exit 0
    fi

    git tag -a "$tag" -m "Release Candidate $tag"
    if ! git push "$REMOTE" "$tag"; then
        log_error "Failed to push $tag; removing local tag"
        git tag -d "$tag" >/dev/null || true
        exit 1
    fi
    log_info "Pushed $tag. release-rc.yml will test, build the binaries and open sign-off/$tag -> main."
}

main "$@"
