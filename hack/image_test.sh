#!/usr/bin/env bash
# Tests hack/image.sh against throwaway repositories and a stand-in for
# docker that keeps its registry in a directory: a file per image tag, holding
# the commit the image was built from.
set -euo pipefail
export LC_ALL=C

script="$(cd "$(dirname "$0")" && pwd)/image.sh"
work=$(mktemp -d)
# -f: git objects are read-only, and rm asks about each of them in a terminal.
trap 'rm -rf "$work"' EXIT
failed=0

export REGISTRY=$work/registry
mkdir "$REGISTRY" "$work/bin"
cat > "$work/bin/docker" <<'DOCKER'
#!/bin/sh
# docker buildx imagetools inspect <image:tag> --format <format>
# docker buildx imagetools create --tag <image:tag>... <image:tag>
[ "$1 $2" = "buildx imagetools" ] || { echo "docker: not expected: $*" >&2; exit 64; }
shift 2
file() { echo "$REGISTRY/$(echo "$1" | tr '/:' '__')"; }
case "$1" in
  inspect)
    [ -f "$(file "$2")" ] || { echo "ERROR: $2: not found" >&2; exit 1; }
    commit=$(cat "$(file "$2")")
    label="\"org.opencontainers.image.revision\": \"$commit\","
    [ "$commit" != "unlabelled" ] || label=""
    echo "{"
    separator=""
    for platform in linux/amd64 linux/arm64; do
      echo "$separator"
      separator=","
      cat <<JSON
  "$platform": {
    "created": "2026-01-02T03:04:05.678901234Z",
    "architecture": "${platform#linux/}",
    "os": "linux",
    "config": {
      "Entrypoint": [
        "/jeblog"
      ],
      "Labels": {
        "org.opencontainers.image.created": "2026-01-02T03:04:05.678Z",
        $label
        "org.opencontainers.image.version": "1.2.3"
      }
    }
  }
JSON
    done
    echo "}"
    ;;
  create)
    shift
    targets=""
    while [ "$1" = "--tag" ]; do
      targets="$targets $2"
      shift 2
    done
    [ -f "$(file "$1")" ] || { echo "ERROR: $1: not found" >&2; exit 1; }
    for target in $targets; do
      cp "$(file "$1")" "$(file "$target")"
    done
    ;;
  *)
    echo "docker: not expected: $*" >&2
    exit 64
    ;;
esac
DOCKER
chmod +x "$work/bin/docker"
export PATH=$work/bin:$PATH

image=registry.example/jeblog
push() { echo "$2" > "$REGISTRY/$(echo "$image:$1" | tr '/:' '__')"; } # push <tag> <commit>
at() { cat "$REGISTRY/$(echo "$image:$1" | tr '/:' '__')" 2>/dev/null || echo nothing; } # at <tag> -> its commit
commit() { git commit --quiet --allow-empty -m "$1"; git rev-parse HEAD; }

check() { # check <description> <expected> <actual>
  if [ "$2" = "$3" ]; then
    echo "ok    $1"
  else
    echo "FAIL  $1: got \"$3\", want \"$2\""
    failed=1
  fi
}

# A repository with a remote, as in CI, and a second clone for the commits
# that arrive while a run is under way.
git init --quiet --bare "$work/origin.git"
git clone --quiet "$work/origin.git" "$work/repo" 2>/dev/null
cd "$work/repo"
git config user.name test
git config user.email test@example.com
git config commit.gpgsign false
git checkout --quiet -b master
one=$(commit one)
two=$(commit two)
three=$(commit three)
git push --quiet origin master
git clone --quiet --branch master "$work/origin.git" "$work/elsewhere"
later=$(cd "$work/elsewhere" && git -c user.name=test -c user.email=test@example.com commit --quiet --allow-empty -m later && git push --quiet origin master && git rev-parse HEAD)
git checkout --quiet -b side "$one"
side=$(commit side)
git checkout --quiet --detach "$two"

# A development build. HEAD is the second commit of three.
check "a development build that is not in the registry is needed" "true" "$("$script" needed "$image" "0.1.0-dev.2.g${two:0:7}" 2>&1)"
push "0.1.0-dev.2.g${two:0:7}" "$two"
check "one that is there is not" "false" "$("$script" needed "$image" "0.1.0-dev.2.g${two:0:7}" 2>&1)"
check "nor is one after a candidate that is there" "true" "$("$script" needed "$image" "0.2.0-rc.1.dev.2.g${two:0:7}" 2>&1)"
check "the code of a release needs no build, whatever the registry has" "false" "$("$script" needed "$image" 7.7.7 2>&1)"
check "nor does that of a candidate" "false" "$("$script" needed "$image" 7.7.7-rc.1 2>&1)"
# In a pull request the question is whether it changes the image.
check "a pull request that brings the change needs a build" "true" "$("$script" needed "$image" "0.1.0-dev.2.g${two:0:7}" "$one" 2>&1)"
check "one that is based on the change does not" "false" "$("$script" needed "$image" "0.1.0-dev.2.g${two:0:7}" "$two" 2>&1)"
check "nor one that is based on something later" "false" "$("$script" needed "$image" "0.1.0-dev.2.g${two:0:7}" "$three" 2>&1)"
push "0.1.0-dev.3.g${three:0:7}" "$three"
check "the registry is not asked for a pull request" "true" "$("$script" needed "$image" "0.1.0-dev.3.g${three:0:7}" "$two" 2>&1)"
check "a commit nobody knows counts as a change" "true" "$("$script" needed "$image" "0.1.0-dev.2.g0123456" "$two" 2>&1)"
check "a release needs no build in a pull request either" "false" "$("$script" needed "$image" 7.7.7 "$one" 2>&1)"
check "needed wants an image and a version" "1" "$("$script" needed "$image" >/dev/null 2>&1; echo $?)"

# A release.
check "a version that is not in the registry has to be built" "false" "$("$script" released "$image:1.2.3" 2>&1)"
push 1.2.3 "$two"
check "one built from this commit has not" "true" "$("$script" released "$image:1.2.3" 2>&1)"
push 1.2.3 "$one"
check "one built from another commit is refused" \
  "image.sh: $image:1.2.3 is in the registry, built from ${one:0:7}, and this is ${two:0:7}; a release is never rebuilt. Release the next version instead." \
  "$("$script" released "$image:1.2.3" 2>&1 || true)"
check "and it fails" "1" "$("$script" released "$image:1.2.3" >/dev/null 2>&1; echo $?)"
push 1.2.3 unlabelled
check "so is one that does not say what it was built from" \
  "image.sh: $image:1.2.3 is in the registry and does not say which commit it was built from; a release is never rebuilt" \
  "$("$script" released "$image:1.2.3" 2>&1 || true)"

# The tags that follow releases.
push 1.2.3 "$two"
push 1.2 "$one"
check "tags are pointed at a version" "image.sh: 1.2 1 latest now point at $image:1.2.3" "$("$script" tag "$image" 1.2.3 1.2 1 latest 2>&1)"
check "all of them" "$two $two $two" "$(at 1.2) $(at 1) $(at latest)"
check "a version that is not there cannot be pointed at" "1" "$("$script" tag "$image" 9.9.9 9 >/dev/null 2>&1; echo $?)"
check "tagging needs a tag" "1" "$("$script" tag "$image" 1.2.3 >/dev/null 2>&1; echo $?)"

# The tag that follows master. HEAD is the second commit of three.
push 0.1.0-dev.2 "$two"
check "a tag that is not there is created" "image.sh: dev now points at $image:0.1.0-dev.2" "$("$script" follow "$image" 0.1.0-dev.2 dev 2>&1)"
check "on this commit" "$two" "$(at dev)"
push dev "$one"
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "a tag on an earlier commit moves" "$two" "$(at dev)"
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "a run that is repeated keeps it" "$two" "$(at dev)"
push dev "$three"
check "a tag on a later commit is left alone" "image.sh: $image:dev is on the later commit ${three:0:7} already; left alone" \
  "$("$script" follow "$image" 0.1.0-dev.2 dev 2>&1)"
check "it stays there" "$three" "$(at dev)"
push dev "$later"
check "this clone has not seen the commit" "missing" "$(git cat-file -e "$later^{commit}" 2>/dev/null && echo there || echo missing)"
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "a later commit that arrived in the meantime counts too" "$later" "$(at dev)"
push dev "$side"
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "a tag on a commit of another history moves" "$two" "$(at dev)"
push dev 0123456789abcdef0123456789abcdef01234567
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "so does one on a commit nobody knows" "$two" "$(at dev)"
push dev unlabelled
"$script" follow "$image" 0.1.0-dev.2 dev >/dev/null
check "and one that does not say what it was built from" "$two" "$(at dev)"

check "an unknown command is refused" \
  "image.sh: usage: image.sh needed <image> <version> [<base>] | image.sh released <image:version> | image.sh tag <image> <version> <tag>... | image.sh follow <image> <version> <tag>" \
  "$("$script" push x 2>&1 || true)"

exit $failed
