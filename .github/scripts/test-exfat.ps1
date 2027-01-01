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
$rebind = 'engine::reconnect::tests::vhdx_rebind'
if ($listed -notcontains "$($rebind): test") { throw 'Missing drive letter check' }

# Always derive the object from this run's image. Neither a drive letter
# nor a disk number by itself may authorize a partition change.
function Get-ShardisTestPartition([char]$ExpectedLetter) {
    $source = Get-DiskImage -ImagePath $image
    $disks = @($source | Get-Disk)
    if (!$source.Attached -or $source.ImagePath -ne $image -or $disks.Count -ne 1 -or
        $disks[0].IsBoot -or $disks[0].IsSystem -or $disks[0].Number -ne $disk[0].Number -or
        $disks[0].Guid -ne $diskGuid -or $disks[0].PartitionStyle -ne 'GPT' -or
        $disks[0].Size -ne 1024MB -or $disks[0].BusType -ne 'File Backed Virtual') {
        throw 'Lost the disposable image'
    }
    $matchesOnImage = @($disks[0] | Get-Partition | Where-Object {
        $_.DiskNumber -eq $disks[0].Number -and $_.PartitionNumber -eq $partition.PartitionNumber -and
        $_.Guid -eq $partition.Guid -and $_.DriveLetter -eq $ExpectedLetter -and
        !$_.IsBoot -and !$_.IsSystem
    })
    if ($matchesOnImage.Count -ne 1) { throw 'Lost the disposable partition' }
    $current = @($matchesOnImage[0] | Get-Volume)
    if ($current.Count -ne 1 -or $current[0].UniqueId -ne $volume.UniqueId -or
        $current[0].FileSystemLabel -ne 'ShardisTest' -or $current[0].FileSystem -ne 'exFAT') {
        throw 'Lost the disposable exFAT volume'
    }
    return $matchesOnImage[0]
}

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

    # Close all test handles between invocations. Persist the queue on the
    # control disk, then rebind only this VHDX to an unused drive letter.
    $diskGuid = (Get-DiskImage -ImagePath $image | Get-Disk).Guid
    if (!$diskGuid -or !$partition.Guid -or !$volume.UniqueId) {
        throw 'Missing disposable disk, partition or volume identity'
    }
    $oldLetter = $partition.DriveLetter
    $null = Get-ShardisTestPartition $oldLetter
    $env:SHARDIS_REBIND_CONTROL = (New-Item -ItemType Directory -Path (Join-Path $root 'rebind')).FullName
    $env:SHARDIS_REBIND_STAGE = 'prepare'
    & $exe --nocapture --test-threads=1 --ignored --exact $rebind
    $reserved = @((Get-PSDrive).Name) + @((Get-Volume).DriveLetter) + @((Get-Partition).DriveLetter)
    $newLetter = 90..68 | ForEach-Object { [char]$_ } |
        Where-Object { $_ -notin $reserved -and $_ -ne $oldLetter } | Select-Object -First 1
    if (!$newLetter) { throw 'No available test drive letter' }
    Get-ShardisTestPartition $oldLetter | Set-Partition -NewDriveLetter $newLetter -Confirm:$false
    $returned = "$($newLetter):\lab"
    foreach ($attempt in 1..50) {
        if (![IO.Directory]::Exists($exfat) -and [IO.Directory]::Exists($returned)) { break }
        Start-Sleep -Milliseconds 100
    }
    $null = Get-ShardisTestPartition $newLetter
    if ([IO.Directory]::Exists($exfat) -or ![IO.Directory]::Exists($returned)) {
        throw 'Expected the original path to disappear and the new path to resolve'
    }
    $env:SHARDIS_TEST_EXFAT = $returned
    $env:SHARDIS_REBIND_STAGE = 'return'
    & $exe --nocapture --test-threads=1 --ignored --exact $rebind
} finally {
    if ($mounted) { Dismount-DiskImage -ImagePath $image }
}
