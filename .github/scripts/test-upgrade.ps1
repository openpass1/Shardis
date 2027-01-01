# Cross-version storage and scheduler test. The separate installer smoke test
# covers Setup and its exit event. Production clients reject loopback peers.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
if (!$IsWindows -or $env:GITHUB_ACTIONS -ne 'true' -or
    $env:RUNNER_ENVIRONMENT -ne 'github-hosted' -or $env:RUNNER_OS -ne 'Windows') {
    throw 'The upgrade test requires a GitHub-hosted Windows worker'
}

$baseline = '920b64cf1025e10d256f4c7931d69a20b8074b42'
$repo = (Resolve-Path "$PSScriptRoot/../..").Path
$target = Join-Path $repo 'target'
$work = [IO.Directory]::CreateTempSubdirectory('shardis-upgrade-').FullName
$drive = [IO.Path]::GetPathRoot($work).TrimEnd('\')
if ($drive -notmatch '^[A-Za-z]:$') { throw 'Expected a local temporary directory' }
fsutil.exe usn queryjournal $drive *> $null
$journal = $LASTEXITCODE -eq 0
Write-Output "Testing active download upgrade on $drive (USN available: $journal)"

# Shallow checkouts may not contain the old release. Verify the pinned commit
# before compiling, and leave the checkout, its refs and its profile untouched.
$source = $repo
$old = git -C $repo rev-parse --verify --quiet "${baseline}^{commit}"
$PSNativeCommandUseErrorActionPreference = $true
if ($old -cne $baseline) {
    $source = Join-Path $work 'release.git'
    git init --quiet --bare $source
    git -C $source fetch --depth=1 --no-tags https://github.com/openpass1/Shardis.git refs/tags/v1.0.1
    $old = git -C $source rev-parse --verify 'FETCH_HEAD^{commit}'
    if ($old -cne $baseline) { throw 'Unexpected v1.0.1 commit' }
}

function Invoke-UpgradeDriver($Phase, $Repository, $Revision) {
    $zip = Join-Path $work "$Phase.zip"
    $tree = Join-Path $work $Phase
    git -C $Repository archive --format=zip --output=$zip $Revision
    [IO.Compression.ZipFile]::ExtractToDirectory($zip, $tree)
    $module = Join-Path $tree 'crates/stratum-desktop/src/engine/shardis/inbound/interrupted'
    Copy-Item -LiteralPath "$PSScriptRoot/test-upgrade.rs" -Destination "$module/upgrade.rs"
    [IO.File]::AppendAllText("$module.rs", [Environment]::NewLine + 'mod upgrade;' + [Environment]::NewLine)

    # Share the already-built third-party dependencies. A package-specific
    # test profile keeps these drivers separate from the regular test binary.
    $tests = @(cargo +stable test --locked --manifest-path "$tree/Cargo.toml" --target-dir $target `
        --config profile.test.package.shardis.codegen-units=32 -p shardis --lib --no-run `
        --message-format=json-render-diagnostics |
        Where-Object { $_ -like '*"executable":"*' } |
        ConvertFrom-Json |
        Where-Object { $_.target.name -eq 'shardis' -and $_.profile.test })
    if ($LASTEXITCODE -ne 0 -or $tests.Count -ne 1) { throw "Cannot build $Phase driver" }
    $exe = $tests[0].executable
    $test = 'engine::shardis::inbound::interrupted::upgrade::active_download_upgrade'
    $listed = & $exe --list --exact $test
    if ($listed -notcontains "${test}: test") { throw "Missing $Phase test" }

    $info = [Diagnostics.ProcessStartInfo]::new($exe, "--ignored --exact $test --nocapture")
    $info.UseShellExecute = $false
    $info.Environment['SHARDIS_UPGRADE_ROOT'] = $work
    $info.Environment['SHARDIS_UPGRADE_PHASE'] = $Phase
    if ($journal) { $info.Environment['SHARDIS_TEST_JOURNAL'] = '1' }
    $process = [Diagnostics.Process]::Start($info)
    try {
        if (!$process.WaitForExit(100000)) {
            $process.Kill($true)
            throw "Timed out running the $Phase driver"
        }
        if ($process.ExitCode -ne 0) { throw "The $Phase driver failed" }
    } finally {
        $process.Dispose()
    }
}

Invoke-UpgradeDriver write $source $old
Invoke-UpgradeDriver resume $repo HEAD
