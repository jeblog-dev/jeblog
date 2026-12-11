#!/usr/bin/env bash
# Tests hack/helm-repo.sh: publishes charts to a throwaway repository, serves
# the result over HTTP and uses it with the real helm client, the way a user
# would.
set -euo pipefail
export LC_ALL=C

root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
server=""
finish() {
  if [ -n "$server" ]; then kill "$server" 2>/dev/null || true; fi
  # -f: git objects are read-only, and rm asks about each of them in a terminal.
  if [ -n "$work" ] && [ -d "$work" ]; then rm -rf "$work"; fi
}
trap finish EXIT
failed=0

export HELM_CACHE_HOME=$work/helm/cache HELM_CONFIG_HOME=$work/helm/config HELM_DATA_HOME=$work/helm/data
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com
# The script works in a temporary directory, which it has to take away again.
export TMPDIR=$work/tmp
mkdir "$TMPDIR"

port=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
export PAGES_URL=http://127.0.0.1:$port

# A repository with a remote, as in CI.
git init --quiet --bare "$work/origin.git"
git clone --quiet "$work/origin.git" "$work/repo" 2>/dev/null
cd "$work/repo"
git commit --quiet --allow-empty -m "start"
git push --quiet origin HEAD:master

helm_repo() { "$root/hack/helm-repo.sh" "$@"; }

package() { # package <version> [app version] -> path of the chart package
  mkdir -p "$work/dist-$2"
  helm package "$root/charts/jeblog" --version "$1" --app-version "$2" --destination "$work/dist-$2" >/dev/null
  echo "$work/dist-$2/jeblog-$1.tgz"
}

# What a browser or helm would be served: the branch.
site=$work/site
mkdir "$site"
refresh() {
  find "$site" -mindepth 1 -delete
  git --git-dir "$work/origin.git" archive gh-pages | tar -x -C "$site"
  helm repo update >/dev/null 2>&1 || true
}

check() { # check <description> <expected> <actual>
  if [ "$2" = "$3" ]; then
    echo "ok    $1"
  else
    echo "FAIL  $1: got \"$3\", want \"$2\""
    failed=1
  fi
}

versions() { helm search repo jeblog/jeblog --versions --output json | python3 -c 'import json, sys; print(" ".join(e["version"] for e in json.load(sys.stdin)))'; }
newest() { helm search repo jeblog/jeblog --output json | python3 -c 'import json, sys; print(" ".join(e["version"] + " installs " + e["app_version"] for e in json.load(sys.stdin)))'; }
files() { (cd "$site" && find . -type f | sort | tr '\n' ' '); }
pull() { # pull <helm pull arguments...> -> ok or the error
  local to
  to=$(mktemp -d "$work/pulled.XXXXXX")
  if helm pull jeblog/jeblog --destination "$to" "$@" >"$to/log" 2>&1 && ls "$to"/*.tgz >/dev/null 2>&1; then
    echo ok
  else
    echo "failed: $(tr '\n' ' ' <"$to/log")"
  fi
}

check "nothing is published at first" "false" "$(helm_repo published 0.1.1)"

# Nothing serves the branch yet, as on GitHub before the pages are turned on.
first=$(GITHUB_STEP_SUMMARY=$work/summary helm_repo publish "$(package 0.1.1 dev)" 2>&1)
check "the first publication says so" "1" "$(echo "$first" | grep -c '^helm-repo.sh: published jeblog-0.1.1$')"
check "and that the pages have to be turned on" "1" "$(echo "$first" | grep -c 'index.yaml cannot be read.*turn GitHub Pages on')"
check "in the summary of the job as well" "1" "$(grep -c 'turn GitHub Pages on' "$work/summary")"
refresh
(cd "$site" && exec python3 -m http.server "$port" --bind 127.0.0.1 >/dev/null 2>&1) &
server=$!
for _ in 1 2 3 4 5 6 7 8 9 10; do
  if curl -s -o /dev/null "$PAGES_URL/index.yaml"; then break; fi
  sleep 0.3
done

check "the first chart is published" "true" "$(helm_repo published 0.1.1)"
check "another version is not" "false" "$(helm_repo published 0.1.2)"
check "helm repo add works after the first publication" "ok" \
  "$(helm repo add jeblog "$PAGES_URL" >/dev/null 2>&1 && echo ok || echo failed)"
check "the chart is listed" "0.1.1" "$(versions)"
check "helm install would take it, with the image it names" "0.1.1 installs dev" "$(newest)"
check "the chart can be pulled" "ok" "$(pull)"
check "the branch holds what it should" "./.nojekyll ./index.html ./index.yaml ./jeblog-0.1.1.tgz " "$(files)"
check "the page explains itself" "1" "$(grep -c "helm repo add jeblog $PAGES_URL" "$site/index.html")"

before=$(git --git-dir "$work/origin.git" rev-parse gh-pages)
check "publishing the same version again is harmless" "helm-repo.sh: jeblog-0.1.1 is published already" \
  "$(helm_repo publish "$(package 0.1.1 dev)" 2>&1)"
check "and changes nothing" "$before" "$(git --git-dir "$work/origin.git" rev-parse gh-pages)"
check "a published version cannot be replaced" \
  "helm-repo.sh: jeblog-0.1.1 is published already, with different contents; a published version never changes" \
  "$(helm_repo publish "$(package 0.1.1 9.9.9)" 2>&1 || true)"
check "and is not replaced" "$before" "$(git --git-dir "$work/origin.git" rev-parse gh-pages)"

first_created=$(grep -m1 'created:' "$site/index.yaml")
sleep 1
check "a publication to pages that are served says nothing more" "helm-repo.sh: published jeblog-0.1.2" \
  "$(helm_repo publish "$(package 0.1.2 0.1.0)" 2>&1)"
helm_repo publish "$(package 0.2.5 0.3.0)" >/dev/null
refresh
check "versions accumulate" "0.2.5 0.1.2 0.1.1" "$(versions)"
check "helm install takes the newest" "0.2.5 installs 0.3.0" "$(newest)"
check "an old version can still be pulled" "ok" "$(pull --version 0.1.1)"
check "the entry of an old version is left as it was" "1" "$(grep -cF "$first_created" "$site/index.yaml")"
check "every package is on the branch" \
  "./.nojekyll ./index.html ./index.yaml ./jeblog-0.1.1.tgz ./jeblog-0.1.2.tgz ./jeblog-0.2.5.tgz " "$(files)"

check "a missing package is refused" "helm-repo.sh: no such chart package: nope.tgz" \
  "$(helm_repo publish nope.tgz 2>&1 || true)"
check "an unknown command is refused" \
  "helm-repo.sh: usage: helm-repo.sh published <version> | helm-repo.sh publish <chart.tgz>" \
  "$(helm_repo release x 2>&1 || true)"
check "publishing needs the address" "1" \
  "$( (PAGES_URL="" helm_repo publish "$work/dist-dev/jeblog-0.1.1.tgz" 2>&1 || true) | grep -c 'PAGES_URL')"
check "the working tree of the repository is left alone" "" "$(git status --short)"
check "no worktree is left behind" "1" "$(git worktree list | grep -c .)"
check "no branch is left behind" "" "$(git branch --list 'helm-repo-*')"
check "nothing is left in the temporary directory" "" "$(ls -A "$TMPDIR")"

# Two publications at the same moment: the hook lets another clone publish
# between the fetch and the push of this one, once. Both versions have to
# arrive, for the first publication and for a later one.
git init --quiet --bare "$work/race.git"
git clone --quiet "$work/race.git" "$work/one" 2>/dev/null
cd "$work/one"
git commit --quiet --allow-empty -m "start"
git push --quiet origin HEAD:master
git clone --quiet --branch master "$work/race.git" "$work/two"
cat > .git/hooks/pre-push <<EOF
#!/bin/sh
[ -e "$work/raced" ] && exit 0
touch "$work/raced"
unset \$(git rev-parse --local-env-vars)
cd "$work/two" && "$root/hack/helm-repo.sh" publish "\$(cat "$work/other")" >/dev/null 2>&1
EOF
chmod +x .git/hooks/pre-push
published() { git --git-dir "$work/race.git" show gh-pages:index.yaml 2>/dev/null | sed -n 's/^ *version: //p' | sort | tr '\n' ' '; }
packages() { git --git-dir "$work/race.git" ls-tree --name-only gh-pages 2>/dev/null | grep tgz | tr '\n' ' '; }

package 0.3.2 dev > "$work/other"
helm_repo publish "$(package 0.3.1 dev)" >/dev/null 2>&1 || true
check "two first publications at once: both are listed" "0.3.1 0.3.2 " "$(published)"
check "and both packages are there" "jeblog-0.3.1.tgz jeblog-0.3.2.tgz " "$(packages)"

rm "$work/raced"
package 0.3.4 dev > "$work/other"
helm_repo publish "$(package 0.3.3 dev)" >/dev/null 2>&1 || true
check "two publications at once: both are listed" "0.3.1 0.3.2 0.3.3 0.3.4 " "$(published)"
check "and both packages are there" "jeblog-0.3.1.tgz jeblog-0.3.2.tgz jeblog-0.3.3.tgz jeblog-0.3.4.tgz " "$(packages)"
check "the race leaves no worktree" "1" "$(git worktree list | grep -c .)"
check "nor a branch" "" "$(git branch --list 'helm-repo-*')"
check "nor anything in the temporary directory" "" "$(ls -A "$TMPDIR")"

exit $failed
