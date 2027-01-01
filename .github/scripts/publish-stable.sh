#!/usr/bin/env bash
# The main workflow calls this once, after all checks on the release commit.
set -euo pipefail

version=1.0.0
tag="v$version"
repo=openpass1/Shardis
asset="Shardis-$version-windows-x64.exe"
compat="StratumBiT-$version-windows-x64.exe"
setup="Shardis-$version-Setup-x64.exe"
notes="$GITHUB_WORKSPACE/docs/releases/$version.md"
[[ "$GITHUB_REPOSITORY" == "$repo" && "$GITHUB_REF" == refs/heads/main ]]
[[ "$(git rev-parse HEAD)" == "$GITHUB_SHA" && -s "$notes" ]]
engines=$(python3 -B .github/scripts/engines.py)
[[ "$engines" == "librqbit "*"libtorrent "* ]]
cd dist
export GH_REPO="$repo"
cp "$asset" "$compat"
sha256sum "$asset" "$compat" "$setup" > SHA256SUMS.txt
for name in "$asset" "$setup"; do
    [[ -s "$name" && $(stat -c %s "$name") -le 268435456 ]]
done

# Never move a tag or overwrite an existing release.
check_main() {
    [[ "$(gh api "repos/$repo/commits/main" --jq .sha)" == "$GITHUB_SHA" ]]
}
check_main
refs=$(gh api "repos/$repo/git/matching-refs/tags/$tag" --jq '.[].ref')
if grep -Fxq "refs/tags/$tag" <<<"$refs"; then
    echo "Tag $tag already exists" >&2
    exit 1
fi
gh release create "$tag" --draft --target "$GITHUB_SHA" --title "Shardis $version" \
    --notes-file "$notes" "$asset#$asset ($engines)" "$compat" "$setup" SHA256SUMS.txt
draft=$(gh api "repos/$repo/releases?per_page=100" | jq -c --arg tag "$tag" '.[] | select(.tag_name == $tag and .draft)')
jq -e --arg sha "$GITHUB_SHA" --arg tag "$tag" \
    '.draft and .target_commitish == $sha and .tag_name == $tag and (.assets | length) == 4' <<<"$draft"
for name in "$asset" "$compat" "$setup" SHA256SUMS.txt; do
    digest=$(sha256sum "$name" | cut -d' ' -f1)
    jq -e --arg name "$name" --arg digest "sha256:$digest" --argjson size "$(stat -c %s "$name")" \
        '.assets[] | select(.name == $name) | .state == "uploaded" and .size == $size and .digest == $digest' <<<"$draft"
done
check_main
gh release edit "$tag" --draft=false --prerelease=false --latest
[[ "$(gh api "repos/$repo/commits/$tag" --jq .sha)" == "$GITHUB_SHA" ]]
gh api "repos/$repo/releases/latest" | jq -e --arg tag "$tag" \
    '.tag_name == $tag and (.draft or .prerelease | not) and (.assets | length) == 4'
