#!/usr/bin/env bash
# The main workflow calls this once, after all checks on the release commit.
set -euo pipefail

version=1.0.2
tag="v$version"
repo=openpass1/Shardis
asset="Shardis-$version-windows-x64.exe"
compat="StratumBiT-$version-windows-x64.exe"
setup="Shardis-$version-Setup-x64.exe"
notes="$GITHUB_WORKSPACE/docs/releases/$version.md"
[[ "$GITHUB_REPOSITORY" == "$repo" && "$GITHUB_REF" == refs/heads/main ]]
[[ "$(git rev-parse HEAD)" == "$GITHUB_SHA" && -s "$notes" ]]
python3 -B .github/scripts/release_notes.py "$version" --output "$RUNNER_TEMP/notes.md"
cmp "$notes" "$RUNNER_TEMP/notes.md"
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
find_draft() {
    gh api "repos/$repo/releases?per_page=100" | jq -c --arg tag "$tag" \
        '.[] | select(.tag_name == $tag and .draft)'
}
draft=$(find_draft)
refs=$(gh api "repos/$repo/git/matching-refs/tags/$tag" --jq '.[].ref')
if grep -Fxq "refs/tags/$tag" <<<"$refs"; then
    echo "Tag $tag already exists" >&2
    exit 1
fi
# A retry can reuse a finished upload for this exact commit. No files
# are ever replaced. A partial upload or changed draft fails validation.
if [[ -z "$draft" ]]; then
    gh release create "$tag" --draft --target "$GITHUB_SHA" --title "Shardis $version" \
        --notes-file "$notes" "$asset#$asset ($engines)" "$compat" "$setup" SHA256SUMS.txt
    draft=$(find_draft)
fi
id=$(jq -ser --arg sha "$GITHUB_SHA" --arg tag "$tag" --arg title "Shardis $version" \
    --rawfile notes "$notes" '
    def normalized: gsub("\r"; "") | sub("\n+$"; "");
    select(length == 1) | .[0] |
    select(.draft and .target_commitish == $sha and .tag_name == $tag and
        .name == $title and (.body | normalized) == ($notes | normalized) and
        (.assets | length) == 4) | .id' <<<"$draft")
[[ "$id" =~ ^[0-9]+$ ]]
for name in "$asset" "$compat" "$setup" SHA256SUMS.txt; do
    digest=$(sha256sum "$name" | cut -d' ' -f1)
    jq -e --arg name "$name" --arg digest "sha256:$digest" --argjson size "$(stat -c %s "$name")" \
        '.assets[] | select(.name == $name) | .state == "uploaded" and .size == $size and .digest == $digest' <<<"$draft"
done
check_main
gh api "repos/$repo/releases/$id" -X PATCH -F draft=false -F prerelease=false -f make_latest=true \
    --jq .html_url
# The releases list is also the endpoint used by the desktop updater.
verify_publication() {
    [[ "$(gh api "repos/$repo/commits/$tag" --jq .sha)" == "$GITHUB_SHA" ]] &&
    [[ "$(gh api "repos/$repo/releases/latest" --jq .id)" == "$id" ]] &&
    gh api "repos/$repo/releases?per_page=100" | jq -e --arg tag "$tag" --argjson id "$id" \
        --arg file "$asset" --arg label "$asset ($engines)" --arg hash "sha256:$(sha256sum "$asset" | cut -d' ' -f1)" '
        .[] | select(.tag_name == $tag and .id == $id) |
        (.draft or .prerelease | not) and (.assets | length) == 4 and
        any(.assets[]; .name == $file and .label == $label and .digest == $hash)'
}
for delay in 1 2 4 8 16 32; do
    if verify_publication; then
        sha256sum --check SHA256SUMS.txt
        cat SHA256SUMS.txt
        exit 0
    fi
    sleep "$delay"
done
echo "Published release did not pass the version, channel or checksum checks" >&2
exit 1
