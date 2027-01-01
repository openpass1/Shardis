# This test runs only on an ephemeral GitHub-hosted Windows worker. Never
# create a journal on an existing volume. If TEMP has no journal, provision
# an empty, uniquely named test image and attach it for this process only.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
if ($env:RUNNER_ENVIRONMENT -ne 'github-hosted' -or $env:RUNNER_OS -ne 'Windows') {
    throw 'NTFS integration test requires a GitHub-hosted Windows worker'
}

$tests = @(cargo +stable test --locked -p shardis --lib --no-run --message-format=json |
    Where-Object { $_ -like '*"executable":"*' } |
    ConvertFrom-Json |
    Where-Object { $_.target.name -eq 'shardis' -and $_.profile.test })
if ($LASTEXITCODE -ne 0 -or $tests.Count -ne 1) {
    throw 'Expected one Shardis library test executable'
}
$originalTemp = $env:TEMP
$originalTmp = $env:TMP
$mounted = $false
try {
    $drive = [IO.Path]::GetPathRoot([IO.Path]::GetTempPath()).TrimEnd('\')
    if ($drive -notmatch '^[A-Za-z]:$') { throw 'Expected a local temp directory' }
    fsutil.exe usn queryjournal $drive *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Output 'No readable journal on TEMP. Preparing an isolated NTFS test image.'
        $root = Join-Path $env:RUNNER_TEMP ([guid]::NewGuid().ToString())
        $null = New-Item -ItemType Directory -Path $root
        $image = Join-Path $root 'test.vhdx'
        $create = Join-Path $root 'create.txt'
        Set-Content -LiteralPath $create -Encoding ascii -Value "create vdisk file=`"$image`" maximum=256 type=expandable"
        diskpart.exe /s $create
        if ($LASTEXITCODE -ne 0 -or !(Test-Path -LiteralPath $image -PathType Leaf)) {
            throw 'Could not create the empty test image'
        }
        $attached = Mount-DiskImage -ImagePath $image -PassThru
        $mounted = $true
        $disk = @($attached | Get-Disk)
        if ($disk.Count -ne 1 -or $disk[0].IsBoot -or $disk[0].IsSystem -or
            $disk[0].PartitionStyle -ne 'RAW' -or $disk[0].Size -ne 256MB -or
            $attached.ImagePath -ne $image -or $disk[0].BusType -ne 'File Backed Virtual') {
            throw 'Unexpected test image identity or geometry'
        }
        $partition = $disk[0] | Initialize-Disk -PartitionStyle GPT -PassThru |
            New-Partition -UseMaximumSize -AssignDriveLetter
        if (!$partition.DriveLetter -or $partition.DiskNumber -ne $disk[0].Number) {
            throw 'Expected a fresh partition on the new image'
        }
        $volume = $partition | Format-Volume -FileSystem NTFS -NewFileSystemLabel 'ShardisTest' -Confirm:$false
        if ($volume.DriveLetter -ne $partition.DriveLetter -or $volume.FileSystemLabel -ne 'ShardisTest') {
            throw 'Unexpected test volume'
        }
        $drive = "$($partition.DriveLetter):"
        fsutil.exe usn createjournal m=33554432 a=4194304 $drive
        if ($LASTEXITCODE -ne 0) { throw 'Could not enable USN on the test image' }
        $env:TEMP = $env:TMP = (New-Item -ItemType Directory -Path "$drive\lab").FullName
    }
    fsutil.exe usn queryjournal $drive *> $null
    if ($LASTEXITCODE -ne 0) { throw 'NTFS journal unavailable on test volume' }
    Write-Output 'Testing the positive resume path on a volume with an active NTFS journal'
    $env:SHARDIS_TEST_JOURNAL = '1'
    $required = 'engine::shardis::inbound::interrupted::fast_resume::stop_then_clean_restart_reuses_only_confirmed_pieces'
    $listed = & $tests[0].executable --list --exact $required
    if ($LASTEXITCODE -ne 0 -or $listed -notcontains "${required}: test") {
        throw 'Missing the positive NTFS resume test'
    }
    & $tests[0].executable --nocapture --test-threads=1 fast_resume:: native::proof:: changed_seed_rechecks_locally legacy_batch_checks_only_eligible engine::tests::original::fast_import_
    if ($LASTEXITCODE -ne 0) { throw 'Verified pieces were not safely reused on NTFS' }
} finally {
    $env:TEMP = $originalTemp
    $env:TMP = $originalTmp
    if ($mounted) { Dismount-DiskImage -ImagePath $image }
}
