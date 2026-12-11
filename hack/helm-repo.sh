#!/usr/bin/env bash
# Maintains the Helm repository on the gh-pages branch.
#
#   hack/helm-repo.sh published <version>
#       Prints "true" when that version of the chart is in the repository,
#       "false" when it is not.
#
#   hack/helm-repo.sh publish <chart.tgz>
#       Adds the package to the repository and rebuilds the index. A version
#       that is published already is left alone, and refused when the package
#       differs: a published version never changes. Two publications at the
#       same moment are fine: the one whose push is refused adds its package
#       to what the branch has become and pushes again. Afterwards it looks
#       whether PAGES_URL is served, and says how to turn GitHub Pages on when
#       it is not (also in the job summary, when run by GitHub Actions).
#
# Environment:
#   PAGES_URL   (publish) where the branch is served, e.g.
#               https://jeblog-dev.github.io/jeblog
#   REMOTE      the git remote (default: origin)
#   BRANCH      the branch (default: gh-pages)
#
# The branch holds index.yaml, which is what Helm reads, the chart packages
# it lists, and index.html for people who open the address in a browser.
set -euo pipefail

die() { echo "helm-repo.sh: $*" >&2; exit 1; }

command=${1:-}
argument=${2:-}
remote=${REMOTE:-origin}
branch=${BRANCH:-gh-pages}
usage="usage: helm-repo.sh published <version> | helm-repo.sh publish <chart.tgz>"
[ -n "$argument" ] || die "$usage"

# Leaves the branch as it is now in FETCH_HEAD.
fetch() {
  exists=false
  if git ls-remote --exit-code --heads "$remote" "$branch" >/dev/null; then
    exists=true
    git fetch --quiet "$remote" "$branch"
  fi
}
fetch

case "$command" in
  published)
    if $exists && git cat-file -e "FETCH_HEAD:jeblog-$argument.tgz" 2>/dev/null; then
      echo true
    else
      echo false
    fi
    exit 0
    ;;
  publish) ;;
  *) die "$usage" ;;
esac

[ -f "$argument" ] || die "no such chart package: $argument"
: "${PAGES_URL:?set PAGES_URL to the address the branch is served at}"
package=$(cd "$(dirname "$argument")" && pwd)/$(basename "$argument")
name=$(basename "$package")

work=$(mktemp -d "${TMPDIR:-/tmp}/helm-repo.XXXXXX")
pages=$work/pages
stage=$work/stage
# The first publication is prepared on a branch of its own, which is not kept.
cleanup() {
  git worktree remove --force "$pages" 2>/dev/null || true
  git branch --quiet -D "helm-repo-$$" 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

# index.html, for people who open the address in a browser.
page() {
  cat <<EOF
<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>jeblog Helm repository</title>
<style>
  body { font: 16px/1.5 system-ui, sans-serif; max-width: 42rem; margin: 3rem auto; padding: 0 1rem; }
  pre { background: #f4f4f4; padding: 1rem; overflow-x: auto; }
  @media (prefers-color-scheme: dark) { body { background: #111; color: #eee; } pre { background: #222; } a { color: #8cf; } }
</style>
<h1>jeblog Helm repository</h1>
<p>This address is a Helm repository, not a website.</p>
<pre>helm repo add jeblog $PAGES_URL
helm repo update
helm install jeblog jeblog/jeblog --namespace jeblog --create-namespace</pre>
<p><a href="index.yaml">index.yaml</a> lists the available versions. Documentation: <a href="https://github.com/${GITHUB_REPOSITORY:-jeblog-dev/jeblog}">github.com/${GITHUB_REPOSITORY:-jeblog-dev/jeblog}</a>.</p>
</html>
EOF
}

# Another publication may push at the same moment. The push is then refused,
# and the package is added again to what the branch has become.
attempt=1
while :; do
  if $exists; then
    git worktree add --quiet --detach "$pages" FETCH_HEAD
  else
    # The first publication: start the branch with an empty tree.
    git worktree add --quiet --detach "$pages"
    git -C "$pages" switch --quiet --orphan "helm-repo-$$"
  fi

  if [ -f "$pages/$name" ]; then
    # Packaging is not reproducible byte for byte, so compare what is inside.
    if [ "$(tar -xzOf "$pages/$name" | cksum)" = "$(tar -xzOf "$package" | cksum)" ]; then
      echo "helm-repo.sh: ${name%.tgz} is published already"
      exit 0
    fi
    die "${name%.tgz} is published already, with different contents; a published version never changes"
  fi

  # Index the new package alone and merge it into the existing index, which
  # keeps the entries of the older versions exactly as they were.
  mkdir "$stage"
  cp "$package" "$stage/$name"
  if [ -f "$pages/index.yaml" ]; then
    helm repo index "$stage" --url "$PAGES_URL" --merge "$pages/index.yaml"
  else
    helm repo index "$stage" --url "$PAGES_URL"
  fi
  cp "$stage/$name" "$stage/index.yaml" "$pages/"

  # Without this file GitHub Pages runs the branch through Jekyll.
  touch "$pages/.nojekyll"
  page > "$pages/index.html"

  git -C "$pages" add --all
  git -C "$pages" \
    -c user.name="${GIT_AUTHOR_NAME:-github-actions[bot]}" \
    -c user.email="${GIT_AUTHOR_EMAIL:-41898282+github-actions[bot]@users.noreply.github.com}" \
    commit --quiet -m "${name%.tgz}"
  if git -C "$pages" push --quiet "$remote" "HEAD:refs/heads/$branch" 2>"$work/push.log"; then
    break
  fi
  # Refused: most likely another publication got there first.
  if [ "$attempt" -ge 5 ]; then
    die "cannot push to $branch: $(cat "$work/push.log")"
  fi
  attempt=$((attempt + 1))
  echo "helm-repo.sh: $branch changed in the meantime, or the push failed; trying again" >&2
  git worktree remove --force "$pages"
  git branch --quiet -D "helm-repo-$$" 2>/dev/null || true
  rm -rf "$stage"
  fetch
done
echo "helm-repo.sh: published ${name%.tgz}"

# The branch is a Helm repository only once GitHub Pages serves it, and that
# has to be turned on by hand, once. The pages follow a push with some delay,
# so this looks for the index and not for the new version.
if command -v curl >/dev/null && ! curl --silent --fail --max-time 10 --output /dev/null "$PAGES_URL/index.yaml"; then
  hint="$PAGES_URL/index.yaml cannot be read, so \`helm repo add\` does not work yet. After the first publication, turn GitHub Pages on: Settings > Pages > Deploy from a branch > $branch, / (root)."
  echo "helm-repo.sh: $hint" >&2
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    printf '\n**The Helm repository is not served.** %s\n' "$hint" >> "$GITHUB_STEP_SUMMARY"
  fi
fi
