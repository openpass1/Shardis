#!/usr/bin/env bash
set -euo pipefail
bash -n .github/scripts/publish-stable.sh
mkdir dist
echo 'app binary' >dist/Shardis-1.0.0-windows-x64.exe
echo 'setup binary' >dist/Shardis-1.0.0-Setup-x64.exe
export GITHUB_REF=refs/heads/main
export PATH="$RUNNER_TEMP:$PATH"
cat > "$RUNNER_TEMP/gh" <<'STUB'
#!/usr/bin/env bash
set -euo pipefail
case "$1 $2" in
  'api repos/openpass1/Shardis/commits/main'|'api repos/openpass1/Shardis/commits/v1.0.0') echo "$GITHUB_SHA" ;;
  'api repos/openpass1/Shardis/git/matching-refs/tags/v1.0.0') if [[ -f tag ]]; then echo refs/tags/v1.0.0; fi ;;
  'api repos/openpass1/Shardis/releases/latest') echo 1 ;;
  'api repos/openpass1/Shardis/releases?per_page=100') if [[ -f draft ]]; then cat draft; else echo '[]'; fi ;;
  'release create')
    [[ "$3" == "v1.0.0" && "$4" == --draft && "$6" == "$GITHUB_SHA" && ! -f draft ]]
    python3 - "$8" "${10}" "${11}" <<'PY'
from pathlib import Path
import hashlib, json, os, sys
title, body, label = sys.argv[1:]
def make_asset(n):
    payload = Path(n).read_bytes()
    return dict(name=n, state="uploaded", size=len(payload), digest="sha256:" + hashlib.sha256(payload).hexdigest(),
                label=label.split("#")[1] if label.startswith(n+"#") else None)
r = dict(id=1, tag_name="v1.0.0", draft=True, name=title, body=Path(body).read_text().replace("\n","\r\n"),
         target_commitish=os.environ["GITHUB_SHA"], assets=[make_asset(f.name) for f in Path(".").glob("*.exe")]+[make_asset("SHA256SUMS.txt")])
Path("draft").write_text(json.dumps([r]))
PY
    ;;
  'api repos/openpass1/Shardis/releases/1')
    [[ "$4" == PATCH && "$6" == draft=false && "$8" == prerelease=false && "${10}" == make_latest=true ]]
    cp draft saved
    jq '.[0].draft = false | .[0].prerelease = false' saved >draft
    touch tag ;;
  *) echo "Unexpected gh arguments $*" >&2; exit 1 ;;
esac
STUB
chmod +x "$RUNNER_TEMP/gh"
run_demo() { bash .github/scripts/publish-stable.sh; }
run_demo
if run_demo; then exit 1; fi
mv dist/tag dist/published
cp dist/saved dist/draft
jq '.[0].assets[2].digest="sha256:bad"' dist/saved >dist/draft
if run_demo; then exit 1; fi
jq '.[0].target_commitish="wrong"' dist/saved >dist/draft
if run_demo; then exit 1; fi
cp dist/saved dist/draft
run_demo
echo "Verified create, tag guard, digest rejection, revision rejection and recovery"