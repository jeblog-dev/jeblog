#!/usr/bin/env bash
# Looks after the image tags in the registry, for the workflows. Needs docker
# with buildx, logged in to the registry.
#
#   hack/image.sh needed <image> <version> [<base>]
#       Tells whether the image of a development build has to be built, for
#       the version that hack/version.sh dev prints. That version names the
#       newest commit that changed what the image is built from, so it stays
#       the same while the image would. Prints "false" for the version of a
#       release: the release is the image with this code. Otherwise asks the
#       registry, and prints "true" when the version is not there. With the
#       commit a pull request is based on, the registry is not asked: prints
#       "true" when the pull request changes what the image is built from.
#
#   hack/image.sh released <image:version>
#       Tells whether a release still has to be built. Prints "false" when
#       the version is not in the registry, and "true" when it is and was
#       built from HEAD: a run that is repeated has nothing to build. Refuses
#       a version that was built from another commit: a release is never
#       rebuilt.
#
#   hack/image.sh tag <image> <version> <tag>...
#       Points the tags at the image of that version, as 1.2, 1 and latest
#       are pointed at 1.2.3.
#
#   hack/image.sh follow <image> <version> <tag>
#       The same for a tag that follows a branch, such as dev. Runs for two
#       commits finish in either order and an old run can be repeated, so the
#       tag is left alone when it is already on a commit later than HEAD.
#
# The commit an image was built from is the label
# org.opencontainers.image.revision, which docker/metadata-action sets.
#
# Works with the bash 3.2 of macOS.
set -euo pipefail

die() { echo "image.sh: $*" >&2; exit 1; }

usage="usage: image.sh needed <image> <version> [<base>] | image.sh released <image:version> | image.sh tag <image> <version> <tag>... | image.sh follow <image> <version> <tag>"

# The configuration of an image, as JSON; fails when the image is not there.
inspect() { docker buildx imagetools inspect "$1" --format '{{json .Image}}' 2>/dev/null; }

# Reads that JSON and prints the commit, or nothing when it is not recorded.
# An image for several platforms has the label once per platform.
revision() {
  tr -d '[:space:]' | sed -n 's/.*"org\.opencontainers\.image\.revision":"\([0-9a-f]\{40\}\)".*/\1/p'
}

case "${1:-}" in
  needed)
    [ $# -eq 3 ] || [ $# -eq 4 ] || die "$usage"
    image=$2
    version=$3
    base=${4:-}
    case "$version" in
      *dev.*.g*) ;;
      *)
        echo false
        exit 0
        ;;
    esac
    if [ -n "$base" ]; then
      # The commit the version names is in the base: the change is not in
      # the pull request. A commit that cannot be found counts as a change.
      if git merge-base --is-ancestor "${version##*.g}" "$base" 2>/dev/null; then
        echo false
      else
        echo true
      fi
      exit 0
    fi
    # A registry that cannot be asked counts as one without the image:
    # building a development build a second time does no harm.
    if inspect "$image:$version" >/dev/null; then
      echo false
    else
      echo true
    fi
    ;;

  released)
    [ $# -eq 2 ] || die "$usage"
    # A registry that cannot be asked counts as one without the image: the
    # push that follows will not get through to it either.
    if ! config=$(inspect "$2"); then
      echo false
      exit 0
    fi
    built=$(printf '%s' "$config" | revision)
    head=$(git rev-parse HEAD)
    [ -n "$built" ] || die "$2 is in the registry and does not say which commit it was built from; a release is never rebuilt"
    [ "$built" = "$head" ] || die "$2 is in the registry, built from ${built:0:7}, and this is ${head:0:7}; a release is never rebuilt. Release the next version instead."
    echo true
    ;;

  tag)
    [ $# -ge 4 ] || die "$usage"
    image=$2
    version=$3
    shift 3
    tags=()
    for tag in "$@"; do
      tags+=(--tag "$image:$tag")
    done
    docker buildx imagetools create "${tags[@]}" "$image:$version"
    echo "image.sh: $* now point at $image:$version"
    ;;

  follow)
    [ $# -eq 4 ] || die "$usage"
    image=$2
    version=$3
    tag=$4
    head=$(git rev-parse HEAD)
    current=$(inspect "$image:$tag" | revision || true)
    if [ -n "$current" ] && [ "$current" != "$head" ]; then
      # A later commit is one this clone may not have seen yet.
      git cat-file -e "$current^{commit}" 2>/dev/null ||
        git fetch --quiet "${REMOTE:-origin}" "$current" 2>/dev/null || true
      if git merge-base --is-ancestor "$head" "$current" 2>/dev/null; then
        echo "image.sh: $image:$tag is on the later commit ${current:0:7} already; left alone"
        exit 0
      fi
    fi
    docker buildx imagetools create --tag "$image:$tag" "$image:$version"
    echo "image.sh: $tag now points at $image:$version"
    ;;

  *)
    die "$usage"
    ;;
esac
