#!/bin/sh
# Copyright 2026 Couchbase, Inc.
# SPDX-License-Identifier: Apache-2.0
# Builds and tests every commit on the current branch in its own worktree
# and prints one row per commit. The googletest download is shared through
# FETCHCONTENT_BASE_DIR so it happens once.
#
#   tools/check_commits.sh [base-ref]     (default: the root commit)
set -u
repo=$(cd "$(dirname "$0")/.." && pwd)
work=${CHECK_WORK_DIR:-$(mktemp -d /tmp/wal-check.XXXXXX)}
fc="$work/fetchcontent"
mkdir -p "$fc"
base=${1:-}
if [ -n "$base" ]; then
    range="$base..HEAD"
else
    range="HEAD"
fi
printf '%-10s %-7s %-7s %-7s %s\n' commit build tests passed subject
for c in $(git -C "$repo" rev-list --reverse "$range"); do
    short=$(git -C "$repo" rev-parse --short "$c")
    subject=$(git -C "$repo" log -1 --format=%s "$c")
    tree="$work/$short"
    git -C "$repo" worktree add -q --detach "$tree" "$c"
    build=fail; tests=skip; passed=-
    if cmake -S "$tree" -B "$tree/build" -G Ninja -DFETCHCONTENT_BASE_DIR="$fc" \
            > "$tree/configure.log" 2>&1 &&
       cmake --build "$tree/build" > "$tree/build.log" 2>&1; then
        build=ok
        if (cd "$tree/build" && ctest -j8 > "$tree/ctest.log" 2>&1); then
            tests=ok
        else
            tests=fail
        fi
        passed=$(grep -o '[0-9]*% tests passed, [0-9]* tests failed out of [0-9]*' \
                 "$tree/ctest.log" | awk '{print $1" "$NF}')
    fi
    printf '%-10s %-7s %-7s %-7s %s\n' "$short" "$build" "$tests" "$passed" "$subject"
    if [ "$build" = ok ] && [ "$tests" = ok ]; then
        git -C "$repo" worktree remove --force "$tree"
    else
        echo "    logs kept in $tree"
    fi
done
git -C "$repo" worktree prune
