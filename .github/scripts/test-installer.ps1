# The setup program writes HKCU and the real per-user Start Menu. Only run this
# on a disposable GitHub-hosted Windows image with an unused Shardis profile.
$ErrorActionPreference = 'Stop'
if (!$IsWindows -or $env:GITHUB_ACTIONS -ne 'true' -or $env:SHARDIS_RUNNER -ne 'github-hosted') {
    throw 'Installer smoke test requires a GitHub-hosted Windows runner'
}
$packages = (cargo metadata --locked --format-version 1 --no-deps | ConvertFrom-Json).packages
$version = ($packages | Where-Object name -eq 'shardis').version
if (!$version) { throw 'Missing Shardis workspace version' }
$mainTitle = "Shardis $version"
$local = [Environment]::GetFolderPath('LocalApplicationData')
$homeDir = Join-Path $local 'Shardis'
$link = Join-Path ([Environment]::GetFolderPath('Programs')) 'Shardis.lnk'
$progId = 'Shardis.Torrent.1'
$magnetId = 'Shardis.Magnet.1'
$uri = 'magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=A%20B'
$locales = @{
    English = @{
        AddTitle = 'Add torrent — Shardis'
        FileType = 'BitTorrent file'
        Description = 'BitTorrent client for downloading and seeding files'
    }
    Russian = @{
        AddTitle = 'Добавить торрент — Shardis'
        FileType = 'Файл BitTorrent'
        Description = 'Торрент-клиент для загрузки и раздачи файлов'
    }
}
$classes = 'HKEY_CURRENT_USER\Software\Classes'
$registered = 'HKEY_CURRENT_USER\Software\RegisteredApplications'
$capabilities = 'Software\Shardis\Capabilities'
$openWith = "$classes\.torrent\OpenWithProgids"
$choice = 'HKEY_CURRENT_USER\Software\Microsoft\Windows\CurrentVersion\Explorer\FileExts\.torrent\UserChoice'
$urlChoice = 'HKEY_CURRENT_USER\Software\Microsoft\Windows\Shell\Associations\UrlAssociations\magnet\UserChoice'
$initialUrlChoice = [Microsoft.Win32.Registry]::GetValue($urlChoice, 'ProgId', $null)
$initialProtocol = [Microsoft.Win32.Registry]::GetValue("$classes\magnet", '', $null)
$initialProtocolCommand = [Microsoft.Win32.Registry]::GetValue("$classes\magnet\shell\open\command", '', $null)
$initialChoice = [Microsoft.Win32.Registry]::GetValue($choice, 'ProgId', $null)
$initialDefault = [Microsoft.Win32.Registry]::GetValue("$classes\.torrent", '', $null)
if ($null -ne [Microsoft.Win32.Registry]::GetValue($registered, 'Shardis', $null) -or
    $null -ne [Microsoft.Win32.Registry]::GetValue($openWith, 'Other.TestHandler', $null)) {
    throw 'Existing shell registration, refusing smoke test'
}
foreach ($path in @($homeDir, "$local\StratumBiT", "$local\Programs\Shardis", $link,
        "HKCU:\Software\Classes\$progId", "HKCU:\Software\Classes\$magnetId", "HKCU:\$capabilities",
        'HKCU:\Software\Microsoft\Windows\CurrentVersion\Uninstall\{A6C70CF8-EF40-4AA2-B9BC-1F7D965C0E90}_is1')) {
    if (Test-Path -LiteralPath $path) { throw 'Existing installation or profile, refusing smoke test' }
}
$setup = @(Get-ChildItem target/installer -Filter 'Shardis-*-Setup-x64.exe' -File)
if ($setup.Count -ne 1) { throw 'Expected one Shardis setup file' }
$temp = [IO.Directory]::CreateTempSubdirectory('shardis-').FullName
$appDir = Join-Path $temp 'Shardis Программы'
$exe = Join-Path $appDir 'shardis.exe'
$licenseFile = Join-Path $appDir 'LICENSE.txt'
$thirdParty = Join-Path $appDir 'THIRD_PARTY.txt'
$database = Join-Path $homeDir 'queue.sqlite'
$first = Join-Path $temp 'Первый файл.torrent'
$second = Join-Path $temp 'Второй файл.TORRENT'

function Invoke-Installer($Path, $Options, $ExpectedExit = 0) {
    Write-Output "Running $(Split-Path -Leaf $Path)"
    $proc = Start-Process -FilePath $Path -ArgumentList "/VERYSILENT /SUPPRESSMSGBOXES /NORESTART $Options" -PassThru
    if (!$proc.WaitForExit(60000)) { throw 'Setup or uninstall stalled' }
    if ($proc.ExitCode -ne $ExpectedExit) { throw "Setup exited with $($proc.ExitCode), expected $ExpectedExit" }
}

function Assert-InstalledNotices {
    if ((Get-FileHash -LiteralPath $licenseFile).Hash -ne (Get-FileHash -LiteralPath 'LICENSE').Hash) {
        throw 'Installed GPL text differs from LICENSE'
    }
    if ((Get-FileHash -LiteralPath $thirdParty).Hash -ne (Get-FileHash -LiteralPath 'THIRD_PARTY.txt').Hash) {
        throw 'Installed third-party notices differ from THIRD_PARTY.txt'
    }
}

function Assert-Registration([bool]$Enabled, [string]$Language) {
    $magnet = [Microsoft.Win32.Registry]::GetValue("HKEY_CURRENT_USER\$capabilities\URLAssociations", 'magnet', $null)
    $magnetCommand = [Microsoft.Win32.Registry]::GetValue("$classes\$magnetId\shell\open\command", '', $null)
    $urlMarker = [Microsoft.Win32.Registry]::GetValue("$classes\$magnetId", 'URL Protocol', $null)
    $appName = [Microsoft.Win32.Registry]::GetValue("HKEY_CURRENT_USER\$capabilities", 'ApplicationName', $null)
    $description = [Microsoft.Win32.Registry]::GetValue("HKEY_CURRENT_USER\$capabilities", 'ApplicationDescription', $null)
    $fileType = [Microsoft.Win32.Registry]::GetValue("$classes\$progId", '', $null)
    $command = [Microsoft.Win32.Registry]::GetValue("$classes\$progId\shell\open\command", '', $null)
    $handler = [Microsoft.Win32.Registry]::GetValue("HKEY_CURRENT_USER\$capabilities\FileAssociations", '.torrent', $null)
    $registeredApp = [Microsoft.Win32.Registry]::GetValue($registered, 'Shardis', $null)
    $entry = [Microsoft.Win32.Registry]::GetValue($openWith, $progId, $null)
    if ($Enabled) {
        if ($command -ne ('"' + $exe + '" "%1"')) { throw 'Incorrect Open command' }
        if ($magnet -ne $magnetId -or $null -eq $urlMarker -or $magnetCommand -ne ('"' + $exe + '" "%1"')) {
            throw 'Incorrect magnet registration'
        }
        if ($appName -cne 'Shardis') { throw 'Missing app name in Default Apps' }
        if ($description -cne $locales[$Language].Description -or $fileType -cne $locales[$Language].FileType) {
            throw "Incorrect $Language descriptions in Default Apps or the .torrent file type"
        }
        if ($handler -ne $progId) { throw 'Missing Capabilities association' }
        if ($registeredApp -ne $capabilities) { throw 'Missing RegisteredApplications entry' }
        if ($null -eq $entry) { throw 'Missing OpenWithProgids registration' }
    } elseif ($magnet -or $magnetCommand -or $null -ne $urlMarker -or $appName -or
              $description -or $fileType -or $command -or $handler -or $registeredApp -or $null -ne $entry) {
        throw 'Unexpected Shardis registration'
    }
    if ([Microsoft.Win32.Registry]::GetValue($choice, 'ProgId', $null) -ne $initialChoice -or
        [Microsoft.Win32.Registry]::GetValue($urlChoice, 'ProgId', $null) -ne $initialUrlChoice -or
        [Microsoft.Win32.Registry]::GetValue("$classes\magnet", '', $null) -ne $initialProtocol -or
        [Microsoft.Win32.Registry]::GetValue("$classes\magnet\shell\open\command", '', $null) -ne $initialProtocolCommand -or
        [Microsoft.Win32.Registry]::GetValue("$classes\.torrent", '', $null) -ne $initialDefault -or
        [Microsoft.Win32.Registry]::GetValue($openWith, 'Other.TestHandler', $null) -ne 'sentinel') {
        throw 'Registration changed a user choice or another application'
    }
}

# Invoke the registered Open verb via the shell, exactly as with "Open with".
# Selecting the class explicitly avoids the default-app picker on fresh images.
Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Runtime.InteropServices;
public static class ShardisShell {
    [StructLayout(LayoutKind.Sequential, CharSet = CharSet.Unicode)]
    public struct ExecuteInfo {
        public int size, mask;
        public IntPtr hwnd;
        public string verb, file, parameters, directory;
        public int show;
        public IntPtr instance, item;
        public string className;
        public IntPtr key;
        public int hotKey;
        public IntPtr icon, process;
    }
    [DllImport("shell32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    static extern bool ShellExecuteEx(ref ExecuteInfo info);
    [DllImport("kernel32.dll")] public static extern ushort GetUserDefaultUILanguage();
    [DllImport("kernel32.dll")] static extern int GetProcessId(IntPtr handle);
    [DllImport("kernel32.dll")] static extern int WaitForSingleObject(IntPtr handle, int ms);
    [DllImport("kernel32.dll")] static extern bool GetExitCodeProcess(IntPtr handle, out int code);
    [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr handle);
    [DllImport("user32.dll")] static extern bool PostMessageW(IntPtr hwnd, int message, IntPtr key, IntPtr data);
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr hwnd);
    public static int Open(string path, string handler, bool forwarded) {
        // CLASSNAME | NOCLOSEPROCESS | NOASYNC | FLAG_NO_UI
        var info = new ExecuteInfo { size = Marshal.SizeOf<ExecuteInfo>(), mask = 0x541,
            verb = "open", file = path, className = handler, show = 1 };
        if (!ShellExecuteEx(ref info)) throw new Win32Exception(Marshal.GetLastWin32Error());
        if (info.process == IntPtr.Zero) throw new Exception("Open verb did not launch a process");
        try {
            if (forwarded && (WaitForSingleObject(info.process, 30000) != 0 ||
                !GetExitCodeProcess(info.process, out int code) || code != 0))
                throw new Exception("Second process failed to hand off and exit");
            return GetProcessId(info.process);
        } finally { CloseHandle(info.process); }
    }
    // Exercise the real Windows input path, including Winit's keyboard layout.
    // The setup and CI runner are both x64. INPUT's union starts after 8 bytes.
    [StructLayout(LayoutKind.Explicit, Size = 40)]
    struct Input {
        [FieldOffset(0)] public uint type;
        [FieldOffset(10)] public ushort scan;
        [FieldOffset(12)] public uint flags;
    }
    [DllImport("user32.dll")] static extern IntPtr GetForegroundWindow();
    [DllImport("user32.dll")] static extern bool SetForegroundWindow(IntPtr window);
    [DllImport("user32.dll")] static extern uint GetWindowThreadProcessId(IntPtr window, IntPtr process);
    [DllImport("user32.dll")] static extern IntPtr GetKeyboardLayout(uint thread);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)]
    static extern IntPtr LoadKeyboardLayout(string name, uint flags);
    [DllImport("user32.dll", SetLastError = true)]
    static extern uint SendInput(uint count, Input[] inputs, int size);

    public static bool Activate(IntPtr window) {
        if (!Environment.UserInteractive) return false;
        SetForegroundWindow(window);
        for (int i = 0; i < 50; i++) {
            if (GetForegroundWindow() == window) return true;
            System.Threading.Thread.Sleep(50);
        }
        if (GetForegroundWindow() == IntPtr.Zero) return false;
        throw new Exception("Cannot focus the installed Shardis window");
    }
    public static void Layout(IntPtr window, string name) {
        var layout = LoadKeyboardLayout(name, 0);
        uint thread = GetWindowThreadProcessId(window, IntPtr.Zero);
        if (thread == 0 || (layout.ToInt64() & 0xffff) != Convert.ToInt32(name, 16) ||
            !PostMessageW(window, 0x50, IntPtr.Zero, layout))
            throw new Exception("Cannot request keyboard layout " + name);
        for (int i = 0; i < 50; i++) {
            if (GetKeyboardLayout(thread) == layout) return;
            System.Threading.Thread.Sleep(50);
        }
        throw new Exception("Layout did not change to " + name);
    }
    public static void Ctrl(IntPtr window, ushort scan) {
        if (GetForegroundWindow() != window) throw new Exception("Lost Shardis focus");
        const uint down = 8, up = 10; // KEYEVENTF_SCANCODE, optionally KEYEVENTF_KEYUP
        uint extended = scan == 0x4f ? 1u : 0u; // End
        var keys = new[] {
            new Input { type = 1, scan = 0x1d, flags = down },
            new Input { type = 1, scan = scan, flags = down | extended },
            new Input { type = 1, scan = scan, flags = up | extended },
            new Input { type = 1, scan = 0x1d, flags = up },
        };
        if (SendInput(4, keys, Marshal.SizeOf<Input>()) != 4)
            throw new Win32Exception(Marshal.GetLastWin32Error());
    }
    public static void Escape(IntPtr window) {
        if (!PostMessageW(window, 0x100, (IntPtr)27, (IntPtr)0x10001) ||
            !PostMessageW(window, 0x101, (IntPtr)27, new IntPtr(unchecked((int)0xC0010001))))
            throw new Exception("Cannot dismiss the preview");
    }
}
'@

# Match Setup's UI language detection, independent of the keyboard layout or region.
if (([ShardisShell]::GetUserDefaultUILanguage() -band 0x3ff) -eq 0x19) {
    $windowsLanguage = 'Russian'
    $otherLanguage = 'English'
} else {
    $windowsLanguage = 'English'
    $otherLanguage = 'Russian'
}
$addTitle = $locales[$windowsLanguage].AddTitle
Write-Output "Testing Windows default $windowsLanguage and explicit $otherLanguage"


function Wait-ShardisTitle($Process, $Expected) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    while ($clock.Elapsed.TotalSeconds -lt 30) {
        $Process.Refresh()
        if ($Process.HasExited) { throw 'Primary process exited unexpectedly' }
        if ($Process.MainWindowTitle -eq $Expected) { return }
        Start-Sleep -Milliseconds 100
    }
    throw "Timeout waiting for '$Expected', last title '$($Process.MainWindowTitle)'"
}

function Test-MagnetPaste($Process) {
    $window = $Process.MainWindowHandle
    if (![ShardisShell]::Activate($window)) {
        Write-Warning 'No interactive Windows desktop. Physical Ctrl+V requires a desktop runner.'
        return
    }
    foreach ($layout in '00000409', '00000419') {
        [ShardisShell]::Layout($window, $layout)
        Set-Clipboard -Value $uri
        [ShardisShell]::Ctrl($window, 0x2f) # V
        Wait-ShardisTitle $Process $addTitle
        # The field should already have focus. Append once at the end and
        # copy back in English to verify the whole link, including the query.
        $suffix = '&xl=17'
        Set-Clipboard -Value $suffix
        [ShardisShell]::Ctrl($window, 0x4f) # End
        [ShardisShell]::Ctrl($window, 0x2f)
        Start-Sleep -Milliseconds 250
        [ShardisShell]::Layout($window, '00000409')
        [ShardisShell]::Ctrl($window, 0x1e) # A
        [ShardisShell]::Ctrl($window, 0x2e) # C
        $clock = [Diagnostics.Stopwatch]::StartNew()
        do {
            Start-Sleep -Milliseconds 100
            if ($clock.Elapsed.TotalSeconds -gt 5) { throw "Incorrect pasted magnet for $layout" }
        } while ((Get-Clipboard -Raw) -cne ($uri + $suffix))
        [ShardisShell]::Escape($window)
        Wait-ShardisTitle $Process $mainTitle
        Write-Output "Ctrl+V opened Add and pasted once in the focused field for $layout"
    }
}

# Seed a fresh, empty profile with update checks disabled. The Shardis backend
# does no peer discovery during local previews. Neither preview is confirmed.
New-Item -ItemType Directory -Path $homeDir | Out-Null
@'
import hashlib, json, sqlite3, sys
from pathlib import Path
db, folder, *samples = sys.argv[1:]
with sqlite3.connect(db) as con:
    con.executescript("""
        CREATE TABLE profile(id INTEGER PRIMARY KEY, session INTEGER, settings TEXT);
        CREATE TABLE queue(position INTEGER PRIMARY KEY, job TEXT);
        PRAGMA user_version=1;
    """)
    settings = dict(engine="Shardis", auto_start=False, minimize_to_tray=True, check_updates=False, default_directory=folder)
    con.execute("INSERT INTO profile VALUES(1,0,?)", (json.dumps(settings),))
for i, path in enumerate(samples):
    digest = hashlib.sha1(bytes([i])).digest()
    Path(path).write_bytes(b"d4:infod6:lengthi1e4:name5:%d.bin12:piece lengthi16384e6:pieces20:" % i + digest + b"ee")
'@ | python - $database $temp $first $second
if ($LASTEXITCODE) { throw 'Cannot prepare local fixtures' }

[Microsoft.Win32.Registry]::SetValue($openWith, 'Other.TestHandler', 'sentinel')
Assert-Registration $false
$destination = '/DIR="' + $appDir + '" '
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent')
Assert-InstalledNotices
Assert-Registration $true $windowsLanguage
Invoke-Installer $setup[0].FullName ($destination + '/MERGETASKS="!torrent"')
Assert-Registration $false
# Select the opposite Setup language. The app must still use Windows by default.
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent /LANG=' + $otherLanguage.ToLowerInvariant())
Assert-Registration $true $otherLanguage
foreach ($file in $link, "$appDir\msvcp140.dll", "$appDir\vcruntime140.dll", "$appDir\vcruntime140_1.dll") {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Missing installed file $file" }
}
if ((Get-FileHash $exe).Hash -ne (Get-FileHash target/release/shardis.exe).Hash) { throw 'Installed binary changed' }

$app = Get-Process -Id ([ShardisShell]::Open($first, $progId, $false))
$null = $app.Handle # Keep a process handle for the exit status after closing.
Wait-ShardisTitle $app $addTitle
if ($app.Path -ne $exe) { throw 'Shell opened the wrong binary' }
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app $mainTitle
$forwarder = [ShardisShell]::Open($second, $progId, $true)
if ($forwarder -eq $app.Id) { throw 'Expected a separate forwarding process' }
Wait-ShardisTitle $app $addTitle
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app $mainTitle
$forwarder = [ShardisShell]::Open($uri, $magnetId, $true)
if ($forwarder -eq $app.Id) { throw 'Expected a separate magnet forwarding process' }
Wait-ShardisTitle $app $addTitle
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app $mainTitle
Write-Output 'File and protocol activation reached the running client'
Test-MagnetPaste $app

# Track the specific document window. Process.MainWindowHandle can select
# another top-level window after a close and is not a visibility test.
$window = $app.MainWindowHandle
if (![ShardisShell]::IsWindowVisible($window)) { throw 'Expected a visible document window' }
if (!$app.CloseMainWindow()) { throw 'Cannot close the primary window' }
$clock = [Diagnostics.Stopwatch]::StartNew()
do {
    Start-Sleep -Milliseconds 100
    $app.Refresh()
    if ($app.HasExited) { throw 'Closing the window should have kept Shardis in the tray' }
    if ($clock.Elapsed.TotalSeconds -gt 15) { throw 'Window did not hide in the tray' }
} while ([ShardisShell]::IsWindowVisible($window))
Write-Output 'The document window is hidden and the tray process is still running'

# Inno exit 7 means PrepareToInstall refused before modifying the installation.
# A different installation with a locked image must never close this process.
$other = New-Item -ItemType Directory -Path (Join-Path $temp 'Other')
$locked = [IO.File]::Open((Join-Path $other.FullName 'shardis.exe'), 'CreateNew', 'ReadWrite', 'Read')
try {
    Invoke-Installer $setup[0].FullName ('/DIR="' + $other.FullName + '" /MERGETASKS="!torrent"') 7
} finally {
    $locked.Dispose()
}
Assert-Registration $true $otherLanguage
if ($app.HasExited) { throw 'Setup closed a different installation' }

# Model a legacy client without a matching exit event, while the actual tray
# process keeps the executable mapped. Restore the disposable session afterwards.
$endpoint = Join-Path $homeDir 'open.session'
$session = [IO.File]::ReadAllBytes($endpoint)
if ($session.Length -ne 48) { throw 'Unexpected size of the test session' }
$exeHash = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($exe)))
$sessionHash = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($session))
$eventName = 'Local\Shardis.Setup.' + $exeHash.ToLowerInvariant() + '.' + $sessionHash.ToLowerInvariant()
$eventHandle = $null
if (![Threading.EventWaitHandle]::TryOpenExisting("$eventName.v2", [ref]$eventHandle)) {
    throw 'The installed tray client has no setup event for this executable and profile'
}
$eventHandle.Dispose()
$savedHandle = $null
if (![Threading.EventWaitHandle]::TryOpenExisting("$eventName.saved", [ref]$savedHandle) -or $savedHandle.WaitOne(0)) {
    throw 'Missing or prematurely signalled clean-shutdown event'
}
Write-Output 'Verified the setup event for the installed Unicode path and the current session'
try {
    [IO.File]::WriteAllBytes($endpoint, [byte[]]::new(48))
    Invoke-Installer $setup[0].FullName ($destination + '/MERGETASKS="!torrent"') 7
} finally {
    [IO.File]::WriteAllBytes($endpoint, $session)
}
Write-Output 'Legacy session refused replacement. Testing /NOCLOSEAPPLICATIONS'
Invoke-Installer $setup[0].FullName ($destination + '/NOCLOSEAPPLICATIONS /MERGETASKS="!torrent"') 7
Assert-Registration $true $otherLanguage
if ($app.HasExited) { throw 'Setup closed a client without a matching session or permission' }

Write-Output 'Requesting normal exit and upgrade of the hidden client'
# Verify that the upgrade replaces stale notices, even when the app version is unchanged.
Set-Content -LiteralPath $licenseFile, $thirdParty -Value 'Old notice fixture'
Invoke-Installer $setup[0].FullName ($destination + '/MERGETASKS="!torrent" /LANG=' + $otherLanguage.ToLowerInvariant())
if (!$app.WaitForExit(30000) -or $app.ExitCode -ne 0) { throw 'Tray client did not exit cleanly for setup' }
if (!$savedHandle.WaitOne(0)) { throw 'The tray process exited without acknowledging the saved session' }
$savedHandle.Dispose()
Assert-InstalledNotices
Assert-Registration $false
if ((Get-FileHash $exe).Hash -ne (Get-FileHash target/release/shardis.exe).Hash) { throw 'Upgrade changed the binary' }
Write-Output 'Upgrade gracefully closed the installed tray client and respected incompatible sessions'

# The regular client is now closed. Emulate a mapped image and the exact
# event protocol using fresh, disposable sessions. These cases need no UI,
# forced process termination or modifications to the user's database.
function Test-SetupHandshake([string]$Mode) {
    $probe = [Security.Cryptography.RandomNumberGenerator]::GetBytes(48)
    $hash = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($probe)).ToLowerInvariant()
    $name = 'Local\Shardis.Setup.' + $exeHash.ToLowerInvariant() + '.' + $hash
    $requestName = if ($Mode -eq 'legacy') { $name } else { "$name.v2" }
    $request = [Threading.EventWaitHandle]::new($false, 'AutoReset', $requestName)
    $saved = $null
    $lock = $null
    $success = $Mode -in 'confirmed', 'legacy'
    $expected = if ($success) { 0 } else { 7 }
    $tasks = if ($success) { '/MERGETASKS="!torrent"' } else { '/TASKS=torrent' }
    try {
        if ($Mode -notin 'legacy', 'missing') {
            $saved = [Threading.EventWaitHandle]::new(($Mode -eq 'stale'), 'ManualReset', "$name.saved")
        }
        [IO.File]::WriteAllBytes($endpoint, $probe)
        Set-Content -LiteralPath $licenseFile -Value 'Notice must survive refused update'
        $notice = (Get-FileHash -LiteralPath $licenseFile).Hash
        $lock = [IO.File]::Open($exe, 'Open', 'Read', 'Read')
        $argsForSetup = "/VERYSILENT /SUPPRESSMSGBOXES /NORESTART $destination $tasks"
        $proc = Start-Process -FilePath $setup[0].FullName -ArgumentList $argsForSetup -PassThru
        if ($Mode -notin 'missing', 'stale') {
            if (!$request.WaitOne(20000)) { throw "Setup did not request exit ($Mode)" }
            if ($Mode -in 'confirmed', 'timeout') {
                if (!$saved.Set()) { throw "Cannot signal saved session ($Mode)" }
            }
            # Only Setup keeps a handle while the client disappears.
            if ($null -ne $saved) { $saved.Dispose(); $saved = $null }
            if ($Mode -ne 'timeout') { $lock.Dispose(); $lock = $null }
        }
        if (!$proc.WaitForExit(60000)) { throw "Setup stalled ($Mode)" }
        if ($proc.ExitCode -ne $expected) {
            throw "Setup exited with $($proc.ExitCode), expected $expected ($Mode)"
        }
        if (($Mode -in 'missing', 'stale') -and $request.WaitOne(0)) {
            throw "Setup sent a request with an invalid response channel ($Mode)"
        }
        if ($success) {
            Assert-InstalledNotices
        } elseif ((Get-FileHash -LiteralPath $licenseFile).Hash -ne $notice) {
            throw "Setup replaced files without a confirmed shutdown ($Mode)"
        }
        Assert-Registration $false
        Write-Output "Verified Setup shutdown handshake ($Mode)"
    } finally {
        if ($null -ne $lock) { $lock.Dispose() }
        if ($null -ne $saved) { $saved.Dispose() }
        $request.Dispose()
        [IO.File]::WriteAllBytes($endpoint, $session)
    }
}
foreach ($scenario in 'missing', 'stale', 'unconfirmed', 'timeout', 'confirmed', 'legacy') {
    Test-SetupHandshake $scenario
}

# Reuse the two offline fixtures as already completed, paused legacy jobs.
# No transfer or external discovery is permitted during this smoke test.
# Switch the client language in the saved profile while Shardis is closed.
@'
import hashlib, json, sqlite3, sys
from pathlib import Path
db, folder, language, *samples = sys.argv[1:]
cache = Path(db).parent / "torrents"
cache.mkdir(exist_ok=True)
with sqlite3.connect(db) as con:
    if con.execute("SELECT session, (SELECT count(*) FROM queue) FROM profile").fetchall() != [(1, 0)]:
        raise SystemExit("Preview unexpectedly changed the empty profile")
    if con.execute("SELECT session, outcome FROM queue_session").fetchall() != [(1, "clean")]:
        raise SystemExit("Tray exit did not commit a clean session before Setup")
    settings = json.loads(con.execute("SELECT settings FROM profile").fetchone()[0])
    if settings.get("language", "System") != "System":
        raise SystemExit("A legacy profile must follow the Windows display language")
    settings["language"] = language
    con.execute("UPDATE profile SET settings = ? WHERE id = 1", (json.dumps(settings),))
    for pos, sample in enumerate(samples):
        raw = Path(sample).read_bytes()
        key = hashlib.sha1(raw[7:-1]).hexdigest()
        source = cache / f"{key}.torrent"
        source.write_bytes(raw)
        (Path(folder) / f"{pos}.bin").write_bytes(bytes([pos]))
        torrent = dict(key=key, source=str(source), directory=folder, files=[])
        job = dict(torrent=torrent, intent="Stopped", complete=True, downloaded=1)
        con.execute("INSERT INTO queue VALUES(?, ?)", (pos, json.dumps(job)))
'@ | python - $database $temp $otherLanguage $first $second
if ($LASTEXITCODE) { throw 'Could not prepare completed paused jobs' }

# An EXE-only update cannot register a missing protocol. Repair with Setup.
Copy-Item -LiteralPath 'target/release/shardis.exe' -Destination $exe -Force
Assert-Registration $false
# Without /LANG, Setup must return to the Windows display language on repair.
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent')
Assert-Registration $true $windowsLanguage
$app = Get-Process -Id ([ShardisShell]::Open($uri, $magnetId, $false))
$null = $app.Handle
Wait-ShardisTitle $app ($locales[$otherLanguage].AddTitle)
if ($app.Path -ne $exe) { throw 'Magnet protocol activated the wrong binary' }
[ShardisShell]::Escape($app.MainWindowHandle)
Wait-ShardisTitle $app $mainTitle
Invoke-Installer $setup[0].FullName ($destination + '/TASKS=torrent /LANG=' + $windowsLanguage.ToLowerInvariant())
if (!$app.WaitForExit(30000) -or $app.ExitCode -ne 0) { throw 'Magnet client did not exit cleanly for setup' }
Assert-Registration $true $windowsLanguage
Write-Output 'Setup repaired registration and cold protocol activation opened Add'
$before = (Get-FileHash $database).Hash
Invoke-Installer "$appDir\unins000.exe" ''
Assert-Registration $false
if ((Test-Path $exe) -or (Test-Path $link) -or (Test-Path $licenseFile) -or (Test-Path $thirdParty) -or
    (Get-FileHash $database).Hash -ne $before) {
    throw 'Uninstall left the client installed or altered its profile'
}
@'
import hashlib, json, sqlite3, sys
from pathlib import Path
db, folder, language, *samples = sys.argv[1:]
with sqlite3.connect(db) as con:
    settings = json.loads(con.execute("SELECT settings FROM profile").fetchone()[0])
    if settings.get("language") != language:
        raise SystemExit("Setup must preserve the selected client language")
    if settings.get("engine") != "Shardis":
        raise SystemExit("Upgrade must preserve the engine selected by the offline test profile")
    if con.execute("SELECT session, (SELECT count(*) FROM queue) FROM profile").fetchall() != [(2, 2)]:
        raise SystemExit("Expected two profile sessions and two retained jobs")
    if con.execute("SELECT session, outcome FROM queue_session").fetchall() != [(2, "clean")]:
        raise SystemExit("Second update was not acknowledged by its own clean session")
    for pos, raw in con.execute("SELECT position, job FROM queue ORDER BY position"):
        job = json.loads(raw)
        if job["intent"] != "Stopped" or not job["complete"] or job["downloaded"] != 1:
            raise SystemExit("Upgrade changed a verified paused job")
        raw_torrent = Path(samples[pos]).read_bytes()
        key = hashlib.sha1(raw_torrent[7:-1]).hexdigest()
        source = Path(db).parent / "torrents" / f"{key}.torrent"
        torrent = job["torrent"]
        if torrent["key"] != key or Path(torrent["source"]) != source or source.read_bytes() != raw_torrent:
            raise SystemExit("Upgrade changed a paused job's metadata")
        if Path(torrent["directory"]) != Path(folder) or (Path(folder) / f"{pos}.bin").read_bytes() != bytes([pos]):
            raise SystemExit("Upgrade changed a paused job's content")
print("Both paused jobs retained their metadata, paths, progress and content")
'@ | python - $database $temp $otherLanguage $first $second
if ($LASTEXITCODE) { throw 'Profile check failed' }
Write-Output 'Uninstall preserved the profile, user choice and other handlers'
