# Only an empty, freshly mounted VHDX on an ephemeral GitHub-hosted runner.
# Storage cmdlets below always receive the new image's object by pipeline.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
if (!$IsWindows -or $env:GITHUB_ACTIONS -ne 'true' -or
    $env:RUNNER_ENVIRONMENT -ne 'github-hosted' -or $env:RUNNER_OS -ne 'Windows') {
    throw 'The exFAT test requires a GitHub-hosted Windows worker'
}

$tests = @(cargo +stable test --locked -p shardis --lib --no-run --message-format=json |
    Where-Object { $_ -like '*"executable":"*' } |
    ConvertFrom-Json |
    Where-Object { $_.target.name -eq 'shardis' -and $_.profile.test })
if ($tests.Count -ne 1) { throw 'Expected one Shardis library test executable' }
$exe = $tests[0].executable
$checks = @(
    'engine::tests::selection::aligned_boundary_rqbit_expands_after_releasing_the_first_writer',
    'engine::tests::selection::edit_selection_across_engines',
    'engine::tests::selection::packed_skipped_tail_is_downloaded_and_reopened_by_another_engine'
)
$listed = & $exe --list
foreach ($test in $checks) {
    if ($listed -notcontains "${test}: test") { throw "Missing $test" }
}
if (!($listed -match '^files::volumes::')) { throw 'Missing volume checks' }

$root = (New-Item -ItemType Directory -Path (Join-Path $env:RUNNER_TEMP ([guid]::NewGuid().ToString()))).FullName
foreach ($dir in @($root, [IO.Path]::GetTempPath())) {
    $drive = [IO.Path]::GetPathRoot($dir)
    if ($drive -notmatch '^[A-Za-z]:\\$' -or (Get-Volume -DriveLetter $drive[0]).FileSystem -ne 'NTFS') {
        throw 'Expected NTFS for the control files and queue'
    }
}
$image = Join-Path $root 'scratch.vhdx'
$create = Join-Path $root 'create.txt'
Set-Content -LiteralPath $create -Encoding ascii -Value "create vdisk file=`"$image`" maximum=1024 type=expandable"
diskpart.exe /s $create
if (!(Test-Path -LiteralPath $image -PathType Leaf)) { throw 'Could not create an empty image' }
$mounted = $false
try {
    $attached = Mount-DiskImage -ImagePath $image -PassThru
    $mounted = $true
    $disk = @($attached | Get-Disk)
    if ($disk.Count -ne 1 -or $attached.ImagePath -ne $image -or
        $disk[0].IsBoot -or $disk[0].IsSystem -or $disk[0].PartitionStyle -ne 'RAW' -or
        $disk[0].Size -ne 1024MB -or $disk[0].BusType -ne 'File Backed Virtual') {
        throw 'Unexpected test image identity or geometry'
    }
    $partition = $disk[0] | Initialize-Disk -PartitionStyle GPT -PassThru |
        New-Partition -UseMaximumSize -AssignDriveLetter
    if (!$partition.DriveLetter -or $partition.DiskNumber -ne $disk[0].Number -or
        $partition.DiskNumber -ne (Get-DiskImage -ImagePath $image | Get-Disk).Number) {
        throw 'Expected a fresh partition on the new image'
    }
    $volume = $partition | Format-Volume -FileSystem exFAT -AllocationUnitSize 131072 -NewFileSystemLabel 'ShardisTest' -Confirm:$false
    if ($volume.DriveLetter -ne $partition.DriveLetter -or $volume.FileSystemLabel -ne 'ShardisTest' -or
        $volume.FileSystem -ne 'exFAT' -or $volume.AllocationUnitSize -ne 131072) {
        throw 'Unexpected test volume'
    }
    $exfat = (New-Item -ItemType Directory -Path "$($partition.DriveLetter):\lab").FullName
    $env:SHARDIS_TEST_EXFAT = $exfat
    & $exe --nocapture --test-threads=1 'files::volumes::'
    # The normal workspace run covers NTFS/NTFS. Keep the queue on NTFS.
    foreach ($layout in @('data', 'cache', 'both')) {
        Write-Output "Running with $layout on exFAT"
        $env:SHARDIS_TEST_CACHE = if ($layout -eq 'data') { $root } else { $exfat }
        $env:SHARDIS_TEST_TARGET = if ($layout -eq 'cache') { $root } else { $exfat }
        & $exe --nocapture --test-threads=1 --exact @checks
    }
} finally {
    if ($mounted) { Dismount-DiskImage -ImagePath $image }
}
