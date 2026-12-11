#!/usr/bin/env bash
# Tests hack/version.sh against throwaway repositories.
set -euo pipefail
export LC_ALL=C

script="$(cd "$(dirname "$0")" && pwd)/version.sh"
work=$(mktemp -d)
# -f: git objects are read-only, and rm asks about each of them in a terminal.
trap 'rm -rf "$work"' EXIT
failed=0

commit() { git commit --quiet --allow-empty -m "$1"; }

check() { # check <description> <expected> <arguments...>
  local what=$1 want=$2 got
  shift 2
  got=$("$script" "$@" 2>&1) || true
  # The commit differs from run to run.
  got=$(echo "$got" | sed 's/\.g[0-9a-f]\{7,\}$/.gSHA/')
  if [ "$got" = "$want" ]; then
    echo "ok    $what"
  else
    echo "FAIL  $what: version.sh $* = \"$got\", want \"$want\""
    failed=1
  fi
}

repo() {
  cd "$work"
  local dir
  dir=$(mktemp -d "$work/repo.XXXXXX")
  cd "$dir"
  git init --quiet --initial-branch master
  git config user.name test
  git config user.email test@example.com
  git config commit.gpgsign false
  git config tag.gpgsign false
}

repo
commit one; commit two; commit three
check "dev build without tags"          "0.1.0-dev.3.gSHA"  dev
check "first release"                   "0.1.0"             release
check "first release, patch"            "version.sh: there is no release to add a patch to yet; the first one is 0.1.0 (auto, minor) or 1.0.0 (major)" release patch
check "first release, minor"            "0.1.0"             release minor
check "first release, major"            "1.0.0"             release major
check "first release candidate"         "0.1.0-rc.1"        release auto rc

git tag v0.1.0-rc.1
commit candidate
check "dev build before the first release" "0.1.0-rc.1.dev.1.gSHA" dev
check "first release after a candidate" "0.1.0"             release
check "second candidate"                "0.1.0-rc.2"        release auto rc
check "still no release to patch"       "version.sh: there is no release to add a patch to yet; the first one is 0.1.0 (auto, minor) or 1.0.0 (major)" release patch

git tag v0.1.0
check "the code of a tagged commit is that release" "0.1.0" dev
commit four; commit five
check "dev build after a release"       "0.1.1-dev.2.gSHA"  dev
check "next release"                    "0.1.1"             release
check "next release, auto"              "0.1.1"             release auto
check "next release, patch"             "0.1.1"             release patch
check "next release, minor"             "0.2.0"             release minor
check "next release, major"             "1.0.0"             release major

git tag v0.2.0-rc.1
commit six
check "dev build after a candidate"     "0.2.0-rc.1.dev.1.gSHA"  dev
check "next candidate"                  "0.2.0-rc.2"        release auto rc
check "next candidate, same bump"       "0.2.0-rc.2"        release minor rc
check "candidate of another version"    "1.0.0-rc.1"        release major rc
check "release that ends the series"    "0.2.0"             release
check "release that skips the series"   "0.1.1"             release patch

for n in 2 3 4 5 6 7 8 9 10; do git tag "v0.2.0-rc.$n"; done
commit seven
check "candidates sort as numbers"      "0.2.0-rc.11"       release auto rc
check "dev build after rc.10"           "0.2.0-rc.10.dev.1.gSHA" dev

git tag v0.2.0
commit eight
check "dev build after the release"     "0.2.1-dev.1.gSHA"  dev
check "release after the series"        "0.2.1"             release
check "a new series starts at one"      "0.3.0-rc.1"        release minor rc

git tag v0.9.0; git tag v0.10.0
check "versions sort as numbers"        "0.10.1"            release

git tag not-a-version; git tag v2; git tag v1.2; git tag v01.2.3; git tag vnext; git tag v9.9.9.9
check "other tags are ignored"          "0.10.1"            release
# "dev" sorts after "alpha" and "beta": a development build could not follow
# such a tag, so only release candidates count as pre-releases.
git tag v0.10.1-beta.1; git tag v0.11.0-alpha
check "other pre-releases are ignored"  "0.10.1"            release
check "dev ignores other pre-releases"  "0.10.0"            dev

# A tag on another branch is not part of this history.
git checkout --quiet -b side
commit side
git tag v5.0.0
git checkout --quiet master
check "tags of other branches are ignored" "0.10.1"         release
check "dev ignores other branches"      "0.10.0"            dev
# But a candidate number taken anywhere is not reused.
git tag v0.11.0-rc.1 side
check "candidate numbers are global"    "0.11.0-rc.2"       release minor rc
# Nor is a version that is tagged on another branch released a second time.
git tag v0.10.1 side
check "an existing tag is refused"      "version.sh: the tag v0.10.1 exists already" release
git tag -d v0.10.1 >/dev/null

# A version that is typed has to be one this script could have come up with.
check "a typed version"                 "0.12.0"            check 0.12.0
check "a typed version with a v"        "0.12.0"            check v0.12.0
check "a typed candidate"               "1.0.0-rc.3"        check 1.0.0-rc.3
check "a typed version that is tagged"  "version.sh: the tag v0.10.0 exists already" check 0.10.0
check "a typed pre-release that dev builds would not follow" "version.sh: \"0.11.0-beta.1\" is not a version like 1.2.3 or 1.3.0-rc.1" check 0.11.0-beta.1
check "a typed version that is none"    "version.sh: \"1.2\" is not a version like 1.2.3 or 1.3.0-rc.1" check 1.2
check "a typed version with more"       "version.sh: \"1.2.3; id\" is not a version like 1.2.3 or 1.3.0-rc.1" check "1.2.3; id"
check "a typed version of two lines"    "version.sh: \"$(printf '1.2.3\nmoving=latest')\" is not a version like 1.2.3 or 1.3.0-rc.1" check "$(printf '1.2.3\nmoving=latest')"
check "no typed version"                "version.sh: \"\" is not a version like 1.2.3 or 1.3.0-rc.1" check

check "unknown bump"                    "version.sh: unknown bump \"huge\", want patch, minor or major" release huge
check "unknown argument"                "version.sh: unknown argument \"beta\", want rc or nothing" release minor beta
check "no command"                      "version.sh: usage: version.sh dev | version.sh release [auto|patch|minor|major] [rc] | version.sh check <version> | version.sh moving <version> | version.sh chart"

# The image tags that follow releases only ever move forward.
repo
commit one
check "the first release moves its line and latest" "0.1 latest" moving 0.1.0
git tag v0.1.0; git tag v0.1.1; git tag v0.2.0
check "before 1.0.0 there is no major tag" "0.2 latest"     moving 0.2.1
check "a release that is tagged already" "0.2 latest"       moving 0.2.0
check "a fix for an older line moves that line only" "0.1"  moving 0.1.2
check "an older patch moves nothing"    ""                  moving 0.1.0
git tag v1.2.3
check "the newest release moves everything" "1.2 1 latest"  moving 1.2.4
check "a new minor"                     "1.3 1 latest"      moving 1.3.0
check "a new major"                     "2.0 2 latest"      moving 2.0.0
check "a candidate moves nothing"       ""                  moving 1.3.0-rc.1
git tag v1.3.0-rc.1
check "a candidate holds nothing back"  "1.2 1 latest"      moving 1.2.4
# Tags of other branches count: the registry is one for all of them.
git checkout --quiet -b side
commit side
git tag v1.3.0; git tag v2.0.0; git tag v1.10.0
git checkout --quiet master
check "a fix after a newer minor"       "1.2"               moving 1.2.4
check "a fix for the newest minor of an older major" "1.10 1" moving 1.10.1
check "lines sort as numbers"           "1.9"               moving 1.9.0
check "a fix for the newest release"    "2.0 2 latest"      moving 2.0.1
check "moving wants one line"           "version.sh: \"$(printf '1.2.3\n1.2.3')\" is not a version like 1.2.3 or 1.3.0-rc.1" moving "$(printf '1.2.3\n1.2.3')"
check "moving wants a version"          "version.sh: \"latest\" is not a version like 1.2.3 or 1.3.0-rc.1" moving latest

# The chart is versioned by the commits that touch it, whatever the tags say.
repo
commit one
check "no chart"                        "version.sh: no chart at charts/jeblog" chart
mkdir -p charts/jeblog/templates
printf 'apiVersion: v2\nname: jeblog\nversion: 0.3.0\nappVersion: dev\n' > charts/jeblog/Chart.yaml
check "a chart that is not committed yet" "0.3.0"           chart
git add charts; git commit --quiet -m "add the chart"
check "the first chart"                 "0.3.1"             chart
commit "something else"; git tag v7.0.0; commit "and more"
check "other commits and tags do not move it" "0.3.1"       chart
echo "a: 1" > charts/jeblog/values.yaml; git add charts; git commit --quiet -m "values"
echo "kind: x" > charts/jeblog/templates/x.yaml; git add charts; git commit --quiet -m "template"
check "commits to the chart do"         "0.3.3"             chart
sed -i.bak 's/^version: .*/version: "1.0.0"/' charts/jeblog/Chart.yaml && rm charts/jeblog/Chart.yaml.bak
git commit --quiet -am "chart 1.0"
check "a new major or minor keeps counting" "1.0.4"         chart
(cd charts/jeblog/templates && check "it works from a subdirectory" "1.0.4" chart)
echo "version: one" > charts/jeblog/Chart.yaml
check "a chart without a version"       "version.sh: no \"version: X.Y.Z\" in charts/jeblog/Chart.yaml" chart
git checkout --quiet charts/jeblog/Chart.yaml

# A branch and master both change the chart, and the merge keeps the chart of
# the branch whole. The chart on master changed, so its version has to.
repo
mkdir -p charts/jeblog
printf 'apiVersion: v2\nname: jeblog\nversion: 0.1.0\nappVersion: dev\n' > charts/jeblog/Chart.yaml
git add charts; git commit --quiet -m "add the chart"
git checkout --quiet -b branch
printf 'apiVersion: v2\nname: jeblog\nversion: 0.1.0\nappVersion: 1.2.4\n' > charts/jeblog/Chart.yaml
git commit --quiet -am "the branch installs 1.2.4"
git checkout --quiet master
printf 'apiVersion: v2\nname: jeblog\nversion: 0.1.0\nappVersion: 1.2.3\n' > charts/jeblog/Chart.yaml
git commit --quiet -am "master installs 1.2.3"
echo "b: 2" > charts/jeblog/values.yaml; git add charts; git commit --quiet -m "values"
check "the chart before the merge"      "0.1.3"             chart
git checkout --quiet branch
git merge --quiet --strategy ours -m "merge master, keep the branch" master
git checkout --quiet master
git merge --quiet --no-ff -m "merge the branch" branch
grep -q 'appVersion: 1.2.4' charts/jeblog/Chart.yaml || { echo "FAIL  the merge did not keep the chart of the branch"; failed=1; }
check "a merge that takes one side moves the version forward" "0.1.6" chart

# The version of a development build goes by what the image is built from.
same() { # same <description> <expected> <actual>
  if [ "$2" = "$3" ]; then
    echo "ok    $1"
  else
    echo "FAIL  $1: got \"$3\", want \"$2\""
    failed=1
  fi
}
change() { # change <file> <message>
  mkdir -p "$(dirname "$1")"
  echo "$2" >> "$1"
  git add "$1"
  git commit --quiet -m "$2"
}
dev() { "$script" dev 2>&1; }

repo
change cmd/jeblog/main.go "code"
code=$(git rev-parse --short=7 HEAD)
same "a dev build names the commit that changed the code" "0.1.0-dev.1.g$code" "$(dev)"
change README.md "documentation"
same "documentation leaves the version alone" "0.1.0-dev.1.g$code" "$(dev)"
change charts/jeblog/values.yaml "chart"
change .github/workflows/ci.yaml "workflow"
change hack/version.sh "script"
same "so do the chart, the workflows and the scripts" "0.1.0-dev.1.g$code" "$(dev)"
change internal/sink/sink_test.go "test"
same "and a test, which is compiled into nothing that ships" "0.1.0-dev.1.g$code" "$(dev)"
same "from any directory" "0.1.0-dev.1.g$code" "$(cd charts/jeblog && dev)"
change internal/sink/sink.go "more code"
same "a change of the code moves it, counting every commit" "0.1.0-dev.7.g$(git rev-parse --short=7 HEAD)" "$(dev)"
change go.mod "module"
same "so does a dependency" "0.1.0-dev.8.g$(git rev-parse --short=7 HEAD)" "$(dev)"
change go.sum "sums"
same "and its checksum" "0.1.0-dev.9.g$(git rev-parse --short=7 HEAD)" "$(dev)"
change Dockerfile "image"
same "and the Dockerfile" "0.1.0-dev.10.g$(git rev-parse --short=7 HEAD)" "$(dev)"

change README.md "release notes"
git tag v0.1.0
same "the release has the code of its commit" "0.1.0" "$(dev)"
change README.md "more documentation"
same "and of the commits after it that change nothing of the image" "0.1.0" "$(dev)"
change cmd/jeblog/main.go "fix"
fix=$(git rev-parse --short=7 HEAD)
same "the first change after a release" "0.1.1-dev.2.g$fix" "$(dev)"
change README.md "about the fix"
same "stays while only the documentation changes" "0.1.1-dev.2.g$fix" "$(dev)"
git tag v0.2.0-rc.1
same "a candidate has the code of its commit too" "0.2.0-rc.1" "$(dev)"
change internal/watch/pods.go "feature"
feature=$(git rev-parse --short=7 HEAD)
change README.md "about the feature"
same "a dev build after a candidate" "0.2.0-rc.1.dev.1.g$feature" "$(dev)"

# A branch that changed the code, merged: the version is that of its change.
git checkout --quiet -b work
change internal/route/route.go "on a branch"
branch=$(git rev-parse --short=7 HEAD)
git checkout --quiet master
change README.md "meanwhile"
git merge --quiet --no-ff --no-edit work
same "a merged change moves it" "0.2.0-rc.1.dev.3.g$branch" "$(dev)"
change README.md "after the merge"
same "and what follows the merge leaves it" "0.2.0-rc.1.dev.3.g$branch" "$(dev)"

repo
commit one
git tag v1.0.0
commit two
git clone --quiet --depth 1 "file://$PWD" "$work/shallow"
cd "$work/shallow"
check "a shallow clone is refused"      "version.sh: the clone is shallow; the full history and the tags are needed (fetch-depth: 0)" dev

exit $failed
