#!/usr/bin/env bash
# The Bazel overlay of NebulaStream: installs the Bazel build files of the overlay branch into the current checkout
# without committing them, and applies the temporary patches of open NebulaStream PRs that the Bazel build needs.
# See ../SKILL.md.
#
#   overlay.sh install [ref]    # default: the saved changes of this branch, else origin/ls/bazel-main
#   overlay.sh status
#   overlay.sh save -m <what and why>   # stores this branch's changes to overlay files (without generated blocks)
#   overlay.sh notes [branch]   # the saved changes of a branch: what, why and the diff
#   overlay.sh update           # newest ls/bazel-main with this branch's saved changes on top
#   overlay.sh check            # fails if staged changes contain overlay files, temporary patches or Bazel mentions
#   overlay.sh uninstall [--force]
set -euo pipefail

DEFAULT_REF=origin/ls/bazel-main
MARK_BEGIN="# >>> nes-bazel overlay (not part of NebulaStream; managed by the nes-bazel skill) >>>"
MARK_END="# <<< nes-bazel overlay <<<"

# The overlay's own files: paths that exist only for Bazel. Everything in the overlay branch that matches is installed.
OVERLAY_PATTERN='(^|/)BUILD\.bazel$|^MODULE\.bazel(\.lock)?$|^\.bazelrc$|^\.bazelversion$|^bazel/|^third_party/|^docker/bazel/|^\.devcontainer/|^docs/development/bazel\.md$'
# What git must ignore in this worktree only (core.excludesFile per worktree; never .gitignore, never info/exclude,
# which all worktrees of a repository share).
EXCLUDES=(
    "BUILD.bazel" "/MODULE.bazel" "/MODULE.bazel.lock" "/.bazelrc" "/.bazelversion" "/bazel/" "/third_party/"
    "/docker/bazel/" "/.devcontainer/" "/docs/development/bazel.md" "/bazel-*" "/user.bazelrc" "/.bazelproject" "/.clwb/"
)
# TEMPORARY: open NebulaStream PRs (drafts by Lukas) whose changes the Bazel build needs. install applies each PR's
# changes (its branch since main) as a patch, unless main already contains them (merged). These changes belong to the
# PRs, never to another commit or PR. Remove a line once its PR is merged or closed.
TEMPORARY_PRS=(
    "2531 ls/fix-config-validation-link"
    "2533 ls/conn-test-without-build-dir"
)

die() { echo "overlay: $*" >&2; exit 1; }

helper="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/generated_block.py"

top=$(git rev-parse --show-toplevel 2>/dev/null) || die "not in a git checkout"
cd "$top"
state=$(git rev-parse --git-path nes-bazel-overlay)   # per worktree
shared_exclude=$(git rev-parse --git-path info/exclude)

overlay_files() { git ls-tree -r --name-only "$1" | grep -E "$OVERLAY_PATTERN"; }

# The saved changes of a branch: a local branch on top of the ls/bazel-main commit that they were made for (never
# pushed). The worktrees of a clone share them.
store_ref() { echo "refs/heads/bazel-overlay/$1"; }
base_ref() { echo "refs/nes-bazel-overlay/base/$1"; }
current_branch() { git symbolic-ref --short -q HEAD || true; }
installed_commit() { cat "$state/installed" 2>/dev/null || cat "$state/ref"; }

# Changes to overlay files against the installed commit, one per line: "M <file>", "A <file>" or "D <file>".
# Generated blocks (cmake_to_bazel.py) do not count: the branch's CMake build writes them again.
local_changes() {
    local installed; installed=$(installed_commit)
    local tmp; tmp=$(mktemp)
    local f blob
    while read -r f; do
        if [ ! -e "$f" ]; then echo "D $f"; continue; fi
        blob=$(git rev-parse -q --verify "$installed:$f" || true)
        if [ "$(git hash-object "$f")" = "$blob" ]; then continue; fi
        git cat-file blob "$blob" > "$tmp"
        if [ "$(python3 "$helper" "$f" "$tmp" | git hash-object --stdin)" != "$blob" ]; then echo "M $f"; fi
    done < "$state/files"
    # New overlay files: untracked files that only the overlay's ignore entries hide. A file that is all generated
    # does not count.
    { git -c core.excludesFile=/dev/null ls-files -o --exclude-standard | grep -E "$OVERLAY_PATTERN" \
        | grep -vxF -f "$state/files" || true; } | while read -r f; do
        if python3 "$helper" "$f" > /dev/null; then echo "A $f"; fi
    done
    rm -f "$tmp"
}

# The worktree's own ignore file: the user's global ignore file (which core.excludesFile replaces) and the overlay's
# paths. Git reads it through core.excludesFile in the worktree's configuration (extensions.worktreeConfig).
add_excludes() {
    local global; global=$(git config --global --get core.excludesFile || true)
    [ -n "$global" ] || global="${XDG_CONFIG_HOME:-$HOME/.config}/git/ignore"
    global="${global/#\~/$HOME}"
    {
        if [ -f "$global" ]; then cat "$global"; fi
        echo "$MARK_BEGIN"; printf '%s\n' "${EXCLUDES[@]}"; echo "$MARK_END"
    } > "$state/exclude"
    git config --worktree --get core.excludesFile > "$state/previous-excludes-file" 2>/dev/null || true
    git config extensions.worktreeConfig true
    git config --worktree core.excludesFile "$state/exclude"
}

remove_excludes() {
    if [ -f "$state/previous-excludes-file" ] && [ -s "$state/previous-excludes-file" ]; then
        git config --worktree core.excludesFile "$(cat "$state/previous-excludes-file")"
    else
        git config --worktree --unset core.excludesFile 2>/dev/null || true
    fi
    # Installations of earlier versions wrote to the shared info/exclude: remove their block.
    if [ -f "$shared_exclude" ]; then
        awk -v b="$MARK_BEGIN" -v e="$MARK_END" '$0==b{skip=1;next} $0==e{skip=0;next} !skip' "$shared_exclude" > "$shared_exclude.tmp"
        mv "$shared_exclude.tmp" "$shared_exclude"
    fi
}

# The files that the applied temporary patches change.
patched_files() {
    [ -d "$state/patches" ] || return 0
    local p
    for p in "$state"/patches/*.patch; do if [ -e "$p" ]; then git apply --numstat "$p" | cut -f3; fi; done | sort -u
}

apply_temporary_patches() {
    mkdir -p "$state/patches"
    git fetch -q origin main || die "cannot fetch origin/main"
    local entry number branch patch
    for entry in "${TEMPORARY_PRS[@]}"; do
        read -r number branch <<< "$entry"
        patch="$state/patches/pr-$number.patch"
        if ! git fetch -q origin "$branch" 2>/dev/null; then
            # A merged PR's branch is usually deleted: its change is in main, but only in a checkout based on that main.
            local merge
            merge=$(gh pr view "$number" --json mergeCommit -q '.mergeCommit.oid // empty' 2>/dev/null || true)
            if [ -n "$merge" ] && ! git merge-base --is-ancestor "$merge" HEAD 2>/dev/null; then
                echo "overlay: PR #$number: merged into main, but this checkout is older than the merge: rebase it onto origin/main" >&2
            else
                echo "overlay: PR #$number: branch $branch is gone (merged or closed?); skipped" >&2
            fi
            continue
        fi
        git diff "origin/main...origin/$branch" > "$patch"
        if [ ! -s "$patch" ]; then
            echo "overlay: PR #$number: already in main; skipped"; rm -f "$patch"; continue
        fi
        if git apply --check -R "$patch" 2>/dev/null; then
            echo "overlay: PR #$number: already in this checkout; skipped"; rm -f "$patch"; continue
        fi
        if git apply --3way --whitespace=nowarn "$patch" 2>"$state/patches/pr-$number.log"; then
            echo "overlay: PR #$number: applied (temporary)"
        else
            echo "overlay: PR #$number: did not apply cleanly (see $state/patches/pr-$number.log); resolve or uninstall" >&2
        fi
    done
    # git apply --3way stages: keep the temporary changes unstaged.
    local files; files=$(patched_files)
    if [ -n "$files" ]; then git reset -q -- $files; fi
}

# Copies the overlay files of a commit into the checkout and applies the temporary patches.
# install_commit <commit> <ls/bazel-main commit> [<store branch>]
install_commit() {
    local commit=$1 base=$2 store=${3:-}
    mkdir -p "$state"
    overlay_files "$commit" > "$state/files"
    # Overlay files must not be tracked here (NebulaStream has no Bazel files).
    local tracked; tracked=$(git ls-files -- $(cat "$state/files") | head -5)
    [ -z "$tracked" ] || { rm -rf "$state"; die "these overlay paths are tracked in this checkout: $tracked"; }
    git archive "$commit" -- $(cat "$state/files") | tar -x
    add_excludes
    echo "$base" > "$state/ref"
    echo "$commit" > "$state/installed"
    if [ -n "$store" ]; then echo "$store" > "$state/store"; else rm -f "$state/store"; fi
    apply_temporary_patches
    local files; files=$(patched_files)
    if [ -n "$files" ]; then
        echo "overlay: files with TEMPORARY changes of open PRs (never commit these changes):"
        echo "$files" | sed 's/^/  /'
    fi
}

cmd_install() {
    [ -f "$state/ref" ] && die "already installed ($(installed_commit)); run uninstall first, or update"
    local branch; branch=$(current_branch)
    if [ $# -eq 0 ] && [ -n "$branch" ] && git rev-parse -q --verify "$(store_ref "$branch")" > /dev/null; then
        local commit base
        commit=$(git rev-parse "$(store_ref "$branch")")
        base=$(git rev-parse "$(base_ref "$branch")")
        install_commit "$commit" "$base" "$branch"
        echo "overlay: installed ls/bazel-main $(git rev-parse --short "$base") with the saved changes of $branch" \
            "($(git rev-list --count "$base..$commit") commits, overlay.sh notes): $(wc -l < "$state/files") files"
        git fetch -q origin "${DEFAULT_REF#origin/}" 2>/dev/null || true
        if [ "$(git rev-parse "$DEFAULT_REF")" != "$base" ]; then
            echo "overlay: $DEFAULT_REF has moved to $(git rev-parse --short "$DEFAULT_REF"): overlay.sh update"
        fi
        return
    fi
    local ref=${1:-$DEFAULT_REF}
    local remote=${ref%%/*}
    if git remote | grep -qxF "$remote"; then
        git fetch -q "$remote" "${ref#*/}" || die "cannot fetch $ref"
    fi
    local commit; commit=$(git rev-parse -q --verify "$ref^{commit}") || die "unknown ref $ref"
    install_commit "$commit" "$commit"
    echo "overlay: installed $ref ($(git rev-parse --short "$commit")): $(wc -l < "$state/files") files"
}

cmd_save() {
    [ -f "$state/ref" ] || die "not installed"
    [ "${1:-}" = "-m" ] && [ -n "${2:-}" ] || die "usage: overlay.sh save -m <what you changed and why>"
    local message=$2
    local branch; branch=$(current_branch)
    [ -n "$branch" ] || die "HEAD is detached: the saved changes belong to a branch; check out a branch first"
    local store; store=$(store_ref "$branch")
    if git rev-parse -q --verify "$store" > /dev/null && [ "$(cat "$state/store" 2>/dev/null)" != "$branch" ]; then
        die "$branch has saved changes, but this installation does not contain them: overlay.sh notes, then reinstall"
    fi
    local changes; changes=$(local_changes)
    [ -n "$changes" ] || { echo "overlay: no changes to overlay files (generated blocks do not count)"; return 0; }
    local parent; parent=$(installed_commit)
    local index; index=$(mktemp -u)
    local tmp; tmp=$(mktemp)
    GIT_INDEX_FILE=$index git read-tree "$parent"
    local kind f blob sha mode
    while read -r kind f; do
        if [ "$kind" = D ]; then GIT_INDEX_FILE=$index git update-index --force-remove -- "$f"; continue; fi
        if [ "$kind" = M ]; then
            git cat-file blob "$(git rev-parse "$parent:$f")" > "$tmp"
            sha=$(python3 "$helper" "$f" "$tmp" | git hash-object -w --stdin)
        else
            sha=$(python3 "$helper" "$f" | git hash-object -w --stdin)
        fi
        if [ -x "$f" ]; then mode=100755; else mode=100644; fi
        GIT_INDEX_FILE=$index git update-index --add --cacheinfo "$mode,$sha,$f"
    done <<< "$changes"
    local tree; tree=$(GIT_INDEX_FILE=$index git write-tree)
    rm -f "$index" "$tmp"
    local commit; commit=$(git commit-tree "$tree" -p "$parent" -m "$message")
    git update-ref "$store" "$commit"
    if [ ! -f "$state/store" ]; then git update-ref "$(base_ref "$branch")" "$(cat "$state/ref")"; fi
    echo "$branch" > "$state/store"
    echo "$commit" > "$state/installed"
    overlay_files "$commit" > "$state/files"
    echo "overlay: saved for $branch ($(git rev-parse --short "$commit")):"
    echo "$changes" | sed 's/^/  /'
}

cmd_notes() {
    local branch=${1:-$(current_branch)}
    [ -n "$branch" ] || die "usage: overlay.sh notes <branch>"
    local store; store=$(store_ref "$branch")
    git rev-parse -q --verify "$store" > /dev/null || { echo "overlay: no saved changes for $branch"; return 0; }
    local base; base=$(git rev-parse "$(base_ref "$branch")")
    echo "overlay: saved changes of $branch on ls/bazel-main $(git rev-parse --short "$base"):"
    git log --reverse --format='%n## %h %ad%n%n%B' --date=short "$base..$store"
    git diff --stat "$base" "$store"
    git diff "$base" "$store"
}

cmd_update() {
    [ -f "$state/ref" ] || die "not installed"
    local changes; changes=$(local_changes)
    if [ -n "$changes" ]; then
        echo "$changes" | sed 's/^/  /' >&2
        die "overlay files have unsaved changes: overlay.sh save -m <what and why> (or uninstall --force to drop them)"
    fi
    git fetch -q origin "${DEFAULT_REF#origin/}" || die "cannot fetch $DEFAULT_REF"
    local new; new=$(git rev-parse "$DEFAULT_REF")
    local branch; branch=$(cat "$state/store" 2>/dev/null || true)
    if [ -z "$branch" ]; then
        [ "$(cat "$state/ref")" != "$new" ] || { echo "overlay: up to date ($(git rev-parse --short "$new"))"; return 0; }
        cmd_uninstall > /dev/null
        cmd_install
        hint_regenerate
        return 0
    fi
    local store base old tip
    store=$(store_ref "$branch"); base=$(base_ref "$branch")
    old=$(git rev-parse "$base"); tip=$(git rev-parse "$store")
    local work; work=$(cat "$state/rebase" 2>/dev/null || true)
    if [ -n "$work" ]; then
        # A rebase with conflicts that the agent resolved in $work.
        [ ! -d "$(git -C "$work" rev-parse --git-path rebase-merge)" ] \
            || die "the rebase in $work is not finished: resolve, git add, git rebase --continue, then update again"
        new=$(cat "$state/rebase-onto")
    else
        [ "$old" != "$new" ] || { echo "overlay: up to date (ls/bazel-main $(git rev-parse --short "$new"))"; return 0; }
        work=$(mktemp -d)/overlay-rebase
        git worktree add -q --detach "$work" "$tip"
        echo "$work" > "$state/rebase"
        echo "$new" > "$state/rebase-onto"
        if ! git -C "$work" rebase -q --onto "$new" "$old" > /dev/null 2>&1; then
            echo "overlay: the saved changes of $branch conflict with ls/bazel-main $(git rev-parse --short "$new"):" >&2
            git -C "$work" diff --name-only --diff-filter=U | sed 's/^/  /' >&2
            die "resolve them in $work (keep the new overlay, redo the saved change; git add, git rebase --continue), then run update again"
        fi
    fi
    tip=$(git -C "$work" rev-parse HEAD)
    git worktree remove --force "$work"
    rmdir "$(dirname "$work")" 2>/dev/null || true
    git update-ref "$store" "$tip"
    git update-ref "$base" "$new"
    cmd_uninstall > /dev/null
    install_commit "$tip" "$new" "$branch"
    echo "overlay: installed ls/bazel-main $(git rev-parse --short "$new") with the saved changes of $branch" \
        "($(git rev-list --count "$new..$tip") commits): $(wc -l < "$state/files") files"
    hint_regenerate
}

# The generated blocks come from main's CMake build: a branch that changes CMake files or sources needs them again.
hint_regenerate() {
    if git diff --name-only "$(git merge-base HEAD origin/main)" HEAD -- '*CMakeLists.txt' '*.cmake' '*.cpp' '*.hpp' '*.rs' \
        | grep -q .; then
        echo "overlay: this branch changes CMake files or sources: regenerate the BUILD files (SKILL.md, \"Regenerate\")"
    fi
}

cmd_status() {
    [ -f "$state/ref" ] || { echo "overlay: not installed"; return 0; }
    local base; base=$(cat "$state/ref")
    echo "overlay: installed ls/bazel-main $(git rev-parse --short "$base") in $top"
    if [ -f "$state/store" ]; then
        local branch; branch=$(cat "$state/store")
        echo "overlay: with the saved changes of $branch ($(git rev-list --count "$base..$(installed_commit)") commits, overlay.sh notes)"
        [ "$branch" = "$(current_branch)" ] || echo "overlay: the checked-out branch is $(current_branch): its own saved changes are not installed"
    fi
    local missing=0; while read -r f; do if [ ! -e "$f" ]; then missing=$((missing+1)); fi; done < "$state/files"
    echo "overlay: $(wc -l < "$state/files") files, $missing missing"
    local p
    for p in "$state"/patches/*.patch; do
        if [ -e "$p" ]; then
            echo "overlay: temporary patch of PR #$(basename "$p" .patch | sed 's/^pr-//'): $(git apply --numstat "$p" | cut -f3 | tr '\n' ' ')"
        fi
    done
    local changes; changes=$(local_changes | head -20)
    if [ -n "$changes" ]; then
        echo "overlay: unsaved changes to overlay files (overlay.sh save -m <what and why>):"
        echo "$changes" | sed 's/^/  /'
    fi
    git fetch -q origin "${DEFAULT_REF#origin/}" 2>/dev/null || true
    local upstream; upstream=$(git rev-parse "$DEFAULT_REF" 2>/dev/null || true)
    if [ -n "$upstream" ] && [ "$upstream" != "$base" ]; then
        echo "overlay: $DEFAULT_REF has moved to $(git rev-parse --short "$upstream"): overlay.sh update"
    fi
}

cmd_check() {
    local staged; staged=$(git diff --cached --name-only)
    [ -n "$staged" ] || { echo "overlay: nothing staged"; return 0; }
    local bad; bad=$(echo "$staged" | grep -E "$OVERLAY_PATTERN|(^|/)bazel-|^user\.bazelrc$" || true)
    [ -z "$bad" ] || die "overlay files are staged: $(echo $bad)"
    local mention; mention=$(git diff --cached -U0 | grep -E '^\+' | grep -iE 'bazel' | head -5 || true)
    [ -z "$mention" ] || die "the staged changes mention Bazel: $mention"
    # Staged lines that the temporary patches added: they belong to their PRs.
    local p temporary
    for p in "$state"/patches/*.patch; do
        [ -e "$p" ] || continue
        temporary=$(grep -Fx -f <(grep -E '^\+[^+]' "$p" | grep -vE '^\+\s*$' | sort -u) \
            <(git diff --cached -U0 | grep -E '^\+[^+]' | sort -u) | head -3 || true)
        [ -z "$temporary" ] || die "the staged changes contain the temporary patch of PR #$(basename "$p" .patch | sed 's/^pr-//'): $temporary"
    done
    echo "overlay: staged changes are free of the overlay and its temporary patches"
}

cmd_uninstall() {
    [ -f "$state/ref" ] || die "not installed"
    if [ "${1:-}" != "--force" ]; then
        local changes; changes=$(local_changes)
        if [ -n "$changes" ]; then
            echo "$changes" | sed 's/^/  /' >&2
            die "overlay files have unsaved changes: overlay.sh save -m <what and why>, or uninstall --force to drop them"
        fi
    fi
    local p
    for p in "$state"/patches/*.patch "$state"/tracked.patch; do
        [ -e "$p" ] && [ -s "$p" ] || continue
        git apply -R --whitespace=nowarn "$p" 2>/dev/null \
            || echo "overlay: could not reverse $(basename "$p"); restore by hand: $(git apply --numstat "$p" | cut -f3 | tr '\n' ' ')" >&2
    done
    while read -r f; do rm -f "$f"; done < "$state/files"
    local d
    for d in bazel third_party docker/bazel .devcontainer; do if [ -d "$d" ]; then find "$d" -type d -empty -delete 2>/dev/null || true; fi; done
    rm -f bazel-* 2>/dev/null || true
    remove_excludes
    rm -rf "$state"
    echo "overlay: uninstalled"
}

case "${1:-}" in
    install) shift; cmd_install "$@" ;;
    status) cmd_status ;;
    save) shift; cmd_save "$@" ;;
    notes) shift; cmd_notes "$@" ;;
    update) cmd_update ;;
    check) cmd_check ;;
    uninstall) shift; cmd_uninstall "$@" ;;
    *) die "usage: overlay.sh install [ref] | status | save -m <message> | notes [branch] | update | check | uninstall [--force]" ;;
esac
