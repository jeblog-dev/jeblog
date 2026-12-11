#!/usr/bin/env bash
# Computes jeblog versions from the git tags reachable from HEAD.
#
#   hack/version.sh dev
#       The version of the image that has the code of HEAD. It goes by the
#       newest commit that changed what the image is built from ($SOURCES
#       below, without the tests), not by HEAD itself, so it moves when the
#       image would change and only then: a commit to the documentation or
#       to the chart leaves it where it is.
#       It is a semver pre-release of the next version, with the number of
#       commits from the last tag to that commit, and that commit.
#         last tag v1.2.3       ->  1.2.4-dev.5.g0a1b2c3
#         last tag v1.3.0-rc.1  ->  1.3.0-rc.1.dev.5.g0a1b2c3
#         no tags               ->  0.1.0-dev.5.g0a1b2c3
#       When nothing of it changed since the last tag, the release of that
#       tag is the image with this code, and its version is printed.
#         last tag v1.2.3, the same code  ->  1.2.3
#       Each sorts after the tag it follows and before the next release. The
#       commit carries a "g" so that it is never read as a number.
#       That order is why release candidates are the only pre-releases: "dev"
#       sorts before "rc", but after "alpha" and "beta". A tag such as
#       v1.3.0-beta.1 is not counted as a version.
#
#   hack/version.sh release [auto|patch|minor|major] [rc]
#       The version of the next release.
#         auto   (the default) finishes an open release candidate series
#                (v1.3.0-rc.2 -> 1.3.0), otherwise bumps the patch number;
#                the first release is 0.1.0
#         patch, minor, major   bump the last full release; before the
#                first release there is nothing to add a patch to
#         rc     makes it a release candidate: 1.3.0-rc.1, 1.3.0-rc.2, ...
#
#   hack/version.sh check <version>
#       A version that somebody typed: prints it without the leading "v" when
#       it can be released, which is when it is X.Y.Z or X.Y.Z-rc.N and not
#       tagged yet.
#
#   hack/version.sh moving <version>
#       The image tags that follow releases and that a release of this
#       version takes, on one line: X.Y, X (from 1.0.0 on) and latest, each
#       only when no higher release of that line is tagged, on any branch. A
#       fix for an older line (1.2.4 after 1.3.0) moves 1.2 and nothing else;
#       a release candidate moves nothing.
#
#   hack/version.sh chart
#       The version of the Helm chart, which is versioned on its own: the
#       major and minor numbers are the ones in charts/jeblog/Chart.yaml, the
#       patch number is the number of commits that changed the chart, on
#       every side of every merge. It moves when the chart changes and only
#       then, and it never goes back.
#         version: 0.3.0 in Chart.yaml, 17 commits  ->  0.3.17
#
# Works with the bash 3.2 of macOS.
set -euo pipefail

# A full release, and a full release or a release candidate.
FULL='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
ANY='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.(0|[1-9][0-9]*))?$'

# The first release, when nothing says otherwise.
FIRST=0.1.0

# What the image is built from: everything the Dockerfile copies, and the
# Dockerfile. Keep the two in step.
SOURCES="Dockerfile go.mod go.sum cmd internal"

die() { echo "version.sh: $*" >&2; exit 1; }

# Tells whether a version that was handed in has the form of $ANY. Not with
# grep, which reads lines and would pass anything with a version on one of
# its lines.
version_like() { [[ "v$1" =~ $ANY ]]; }

git rev-parse --git-dir >/dev/null 2>&1 || die "not a git repository"
if [ "$(git rev-parse --is-shallow-repository)" = "true" ]; then
  die "the clone is shallow; the full history and the tags are needed (fetch-depth: 0)"
fi

# Version tags reachable from HEAD, highest first. versionsort.suffix makes
# v1.3.0-rc.1 sort before v1.3.0, as semver says.
tags() {
  git -c versionsort.suffix=- tag --merged HEAD --list 'v[0-9]*' --sort=-v:refname | grep -E "$1" || true
}

bump() { # bump <major.minor.patch> <patch|minor|major>
  local major minor patch
  IFS=. read -r major minor patch <<EOT
$1
EOT
  case "$2" in
    patch) patch=$((patch + 1)) ;;
    minor) minor=$((minor + 1)); patch=0 ;;
    major) major=$((major + 1)); minor=0; patch=0 ;;
    *) die "unknown bump \"$2\", want patch, minor or major" ;;
  esac
  echo "$major.$minor.$patch"
}

latest=$(tags "$ANY" | head -n 1)
latest_full=$(tags "$FULL" | head -n 1)

case "${1:-}" in
  dev)
    top=$(git rev-parse --show-toplevel)
    # Tests are compiled into nothing that ships. A repository without any
    # of the sources goes by HEAD.
    # shellcheck disable=SC2086 # the list is meant to be split
    source=$(git -C "$top" rev-list -1 HEAD -- $SOURCES ':(exclude)*_test.go')
    source=${source:-$(git rev-parse HEAD)}
    sha=$(git rev-parse --short=7 "$source")
    if [ -z "$latest" ]; then
      echo "$FIRST-dev.$(git rev-list --count "$source").g$sha"
      exit 0
    fi
    if git merge-base --is-ancestor "$source" "$latest"; then
      echo "${latest#v}"
      exit 0
    fi
    count=$(git rev-list --count "$latest..$source")
    version=${latest#v}
    case "$version" in
      *-*) echo "$version.dev.$count.g$sha" ;;
      *) echo "$(bump "$version" patch)-dev.$count.g$sha" ;;
    esac
    ;;

  release)
    how=${2:-auto}
    base=${latest_full#v}
    base=${base:-0.0.0}
    if [ "$how" = "auto" ]; then
      case "$latest" in
        *-*) # A pre-release is the newest tag: its series is still open.
          next=${latest#v}
          next=${next%%-*}
          ;;
        *)
          if [ -z "$latest_full" ]; then
            next=$FIRST
          else
            next=$(bump "$base" patch)
          fi
          ;;
      esac
    else
      # 0.0.1 would sort before the development builds made so far, which
      # are pre-releases of 0.1.0.
      if [ "$how" = "patch" ] && [ -z "$latest_full" ]; then
        die "there is no release to add a patch to yet; the first one is $FIRST (auto, minor) or 1.0.0 (major)"
      fi
      next=$(bump "$base" "$how")
    fi

    case "${3:-}" in
      "") ;;
      rc)
        # One more than the highest candidate of this version, on any branch.
        last=$(git tag --list "v$next-rc.*" | sed -n "s/^v$next-rc\.\([0-9][0-9]*\)$/\1/p" | sort -n | tail -n 1)
        next="$next-rc.$(( ${last:-0} + 1 ))"
        ;;
      *) die "unknown argument \"$3\", want rc or nothing" ;;
    esac

    if git rev-parse --quiet --verify "refs/tags/v$next" >/dev/null; then
      die "the tag v$next exists already"
    fi
    echo "$next"
    ;;

  check)
    version=${2:-}
    version=${version#v}
    version_like "$version" || die "\"${2:-}\" is not a version like 1.2.3 or 1.3.0-rc.1"
    if git rev-parse --quiet --verify "refs/tags/v$version" >/dev/null; then
      die "the tag v$version exists already"
    fi
    echo "$version"
    ;;

  moving)
    version=${2:-}
    version_like "$version" || die "\"$version\" is not a version like 1.2.3 or 1.3.0-rc.1"
    case "$version" in
      *-*) echo ""; exit 0 ;;
    esac
    IFS=. read -r major minor patch <<EOT
$version
EOT
    # Is this the newest release of its minor line, of its major line, of
    # all? Every tag counts here, not only those reachable from HEAD: the
    # registry is shared by all the branches.
    of_minor=true; of_major=true; of_all=true
    while IFS=. read -r a b c; do
      [ -n "$a" ] || continue
      if [ "$a" -gt "$major" ]; then
        of_all=false
      elif [ "$a" -eq "$major" ]; then
        if [ "$b" -gt "$minor" ]; then
          of_all=false; of_major=false
        elif [ "$b" -eq "$minor" ] && [ "$c" -gt "$patch" ]; then
          of_all=false; of_major=false; of_minor=false
        fi
      fi
    done <<EOT
$(git tag --list 'v[0-9]*' | { grep -E "$FULL" || true; } | sed 's/^v//')
EOT
    moving=""
    if $of_minor; then moving="$major.$minor"; fi
    if $of_major && [ "$major" -gt 0 ]; then moving="$moving $major"; fi
    if $of_all; then moving="$moving latest"; fi
    echo "${moving# }"
    ;;

  chart)
    top=$(git rev-parse --show-toplevel)
    dir=${CHART_DIR:-charts/jeblog}
    [ -f "$top/$dir/Chart.yaml" ] || die "no chart at $dir"
    base=$(sed -n 's/^version:[[:space:]]*"\{0,1\}\([0-9][0-9]*\.[0-9][0-9]*\)\.[0-9].*/\1/p' "$top/$dir/Chart.yaml" | head -n 1)
    [ -n "$base" ] || die "no \"version: X.Y.Z\" in $dir/Chart.yaml"
    # --full-history: without it git leaves out one side of a merge that
    # took the chart of the other side whole, and the number would stand
    # still or go back although the chart changed.
    echo "$base.$(git -C "$top" rev-list --count --full-history HEAD -- "$dir")"
    ;;

  *)
    die "usage: version.sh dev | version.sh release [auto|patch|minor|major] [rc] | version.sh check <version> | version.sh moving <version> | version.sh chart"
    ;;
esac
