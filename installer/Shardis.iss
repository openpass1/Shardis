; Build with installer/build.ps1. The installer and the app updater use distinct asset names.
[Setup]
AppId={{A6C70CF8-EF40-4AA2-B9BC-1F7D965C0E90}
SetupMutex=Local\Shardis.Setup.A6C70CF8-EF40-4AA2-B9BC-1F7D965C0E90
AppName=Shardis
AppVersion={#ShardisVersion}
VersionInfoVersion={#FileVersion}
VersionInfoTextVersion={#ShardisVersion}
AppPublisher=Shardis
AppSupportURL=https://github.com/openpass1/Shardis/issues
InfoBeforeFile=..\LICENSE
MinVersion=10.0
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
PrivilegesRequired=lowest
DefaultDirName={localappdata}\Programs\Shardis
DisableProgramGroupPage=yes
UninstallDisplayIcon={app}\shardis.exe
ChangesAssociations=yes
; A normal window close can leave the client running in the tray.
CloseApplications=no
RestartApplications=no
WizardStyle=modern
; Follow the Windows display language on each run unless the user overrides it.
LanguageDetectionMethod=uilanguage
UsePreviousLanguage=no
ShowLanguageDialog=yes
SetupIconFile={#ShardisIcon}
OutputDir=..\target\installer
OutputBaseFilename=Shardis-{#ShardisVersion}-Setup-x64
Compression=lzma2
SolidCompression=yes

[Languages]
; The first language is the fallback for other Windows display languages.
Name: "english"; MessagesFile: "compiler:Default.isl"
Name: "russian"; MessagesFile: "compiler:Languages\Russian.isl"

[Messages]
english.WizardInfoBefore=Shardis license
english.InfoBeforeLabel=GNU General Public License, version 3 only (GPL-3.0-only).
russian.WizardInfoBefore=Лицензия Shardis
russian.InfoBeforeLabel=GNU General Public License, только версия 3 (GPL-3.0-only).

[CustomMessages]
english.RegisterTorrents=Add Shardis to the list of apps for opening .torrent files and magnet links
russian.RegisterTorrents=Добавить Shardis в список программ для открытия .torrent и magnet-ссылок
english.DesktopShortcut=Create a desktop shortcut
russian.DesktopShortcut=Создать ярлык на рабочем столе
english.TorrentFile=BitTorrent file
russian.TorrentFile=Файл BitTorrent
english.AppDescription=BitTorrent client for downloading and seeding files
russian.AppDescription=Торрент-клиент для загрузки и раздачи файлов
english.LaunchShardis=Launch Shardis
russian.LaunchShardis=Запустить Shardis
english.ChooseDefaults=Open Windows Settings to select Shardis separately for .torrent and MAGNET
russian.ChooseDefaults=Открыть параметры Windows для выбора Shardis отдельно для .torrent и MAGNET
english.ChooseDefaultsHelp=Windows will open Default apps. Select Shardis separately for the .torrent file type and the MAGNET protocol.
russian.ChooseDefaultsHelp=Откроется раздел «Приложения по умолчанию». Для типа файла .torrent и протокола MAGNET выберите Shardis по отдельности.
english.CloseForUpdate=Close Shardis to update it? Shardis will stop transfers and save the queue.
russian.CloseForUpdate=Закрыть Shardis для обновления? Клиент остановит передачи и сохранит очередь.
english.UpdateCancelled=Setup was canceled. Shardis is still running.
russian.UpdateCancelled=Установка отменена. Shardis продолжает работать.
english.SaveUnconfirmed=Update canceled. Shardis did not confirm that it saved the files and queue. Check available disk space and any error reported by Shardis, then restart Shardis and run Setup again.
russian.SaveUnconfirmed=Обновление отменено. Shardis не подтвердил сохранение файлов и очереди. Проверьте свободное место и сообщение об ошибке в Shardis, затем перезапустите клиент и заново запустите установщик.
english.ExitTimeout=Shardis is taking longer than expected to close. Let it finish, then retry. Setup has not replaced any files.
russian.ExitTimeout=Shardis завершает работу дольше обычного. Дождитесь выхода и повторите попытку. Установщик не заменял файлы.
english.CannotReplace=The Shardis executable is in use or write-protected. Right-click the Shardis icon in the system tray and select Exit. Closing the window may just hide Shardis.
russian.CannotReplace=Файл Shardis занят или недоступен для записи. Щёлкните правой кнопкой мыши по значку Shardis в трее и выберите «Выход». Крестик окна может только скрыть программу.
english.RetryAfterExit=After Shardis exits, click Retry.
russian.RetryAfterExit=После выхода нажмите «Повторить».

[Tasks]
Name: "torrent"; Description: "{cm:RegisterTorrents}"
Name: "desktopicon"; Description: "{cm:DesktopShortcut}"; Flags: unchecked

[Files]
Source: "..\target\release\shardis.exe"; DestDir: "{app}"; Flags: ignoreversion
Source: "..\LICENSE"; DestDir: "{app}"; DestName: "LICENSE.txt"; Flags: ignoreversion
Source: "..\THIRD_PARTY.txt"; DestDir: "{app}"; Flags: ignoreversion
Source: "{#VCRedist}\*.dll"; DestDir: "{app}"

[Icons]
Name: "{userprograms}\Shardis"; Filename: "{app}\shardis.exe"
Name: "{userdesktop}\Shardis"; Filename: "{app}\shardis.exe"; Tasks: desktopicon

[Registry]
Root: HKCU; Subkey: "Software\Classes\Shardis.Magnet.1"; ValueType: string; ValueData: "URL:Magnet"; Flags: uninsdeletekey; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Magnet.1"; ValueType: string; ValueName: "URL Protocol"; ValueData: ""; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Magnet.1\DefaultIcon"; ValueType: string; ValueData: """{app}\shardis.exe"",0"; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Magnet.1\shell\open\command"; ValueType: string; ValueData: """{app}\shardis.exe"" ""%1"""; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities\URLAssociations"; ValueType: string; ValueName: "magnet"; ValueData: "Shardis.Magnet.1"; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Magnet.1"; Flags: deletekey dontcreatekey; Tasks: not torrent
; Register a candidate for Default Apps without overriding another client or Windows UserChoice.
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1"; ValueType: string; ValueData: "{cm:TorrentFile}"; Flags: uninsdeletekey; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1\DefaultIcon"; ValueType: string; ValueData: """{app}\shardis.exe"",0"; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1\shell\open\command"; ValueType: string; ValueData: """{app}\shardis.exe"" ""%1"""; Tasks: torrent
Root: HKCU; Subkey: "Software\Classes\.torrent\OpenWithProgids"; ValueType: string; ValueName: "Shardis.Torrent.1"; ValueData: ""; Flags: uninsdeletevalue uninsdeletekeyifempty; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationName"; ValueData: "Shardis"; Flags: uninsdeletekey; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationDescription"; ValueData: "{cm:AppDescription}"; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; ValueType: string; ValueName: "ApplicationIcon"; ValueData: """{app}\shardis.exe"",0"; Tasks: torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities\FileAssociations"; ValueType: string; ValueName: ".torrent"; ValueData: "Shardis.Torrent.1"; Tasks: torrent
Root: HKCU; Subkey: "Software\RegisteredApplications"; ValueType: string; ValueName: "Shardis"; ValueData: "Software\Shardis\Capabilities"; Flags: uninsdeletevalue; Tasks: torrent

; A repair install can also opt out. Only remove Shardis-owned entries.
Root: HKCU; Subkey: "Software\RegisteredApplications"; ValueName: "Shardis"; Flags: deletevalue dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Classes\.torrent\OpenWithProgids"; ValueName: "Shardis.Torrent.1"; Flags: deletevalue dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Shardis\Capabilities"; Flags: deletekey dontcreatekey; Tasks: not torrent
Root: HKCU; Subkey: "Software\Classes\Shardis.Torrent.1"; Flags: deletekey dontcreatekey; Tasks: not torrent

[Run]
Filename: "{app}\shardis.exe"; Description: "{cm:LaunchShardis}"; Flags: nowait postinstall skipifsilent
Filename: "ms-settings:defaultapps"; Description: "{cm:ChooseDefaults}"; Flags: shellexec nowait postinstall skipifsilent unchecked; Tasks: torrent

[Code]
var
  PendingSave: THandle;
  PendingExe: String;

function OpenEvent(Access: Cardinal; Inherit: BOOL; Name: String): THandle;
  external 'OpenEventW@kernel32.dll stdcall';
function SetEvent(Event: THandle): BOOL;
  external 'SetEvent@kernel32.dll stdcall';
function CloseHandle(Handle: THandle): BOOL;
  external 'CloseHandle@kernel32.dll stdcall';
function WaitForSave(Event: THandle; Milliseconds: Cardinal): Cardinal;
  external 'WaitForSingleObject@kernel32.dll stdcall';

procedure DeinitializeSetup;
begin
  if PendingSave <> 0 then CloseHandle(PendingSave);
end;

function SupportsAppSettings: Boolean;
var
  Version: TWindowsVersion;
  Revision: Cardinal;
begin
  { Windows 11 21H2 and 22H2 require the April 2023 cumulative update.
    Later client releases support the per-user link out of the box. }
  GetWindowsVersionEx(Version);
  Result := False;
  if Version.ProductType <> 1 then Exit;
  Result := Version.Build >= 22631;
  if Result then Exit;
  if RegQueryDWordValue(HKLM64, 'SOFTWARE\Microsoft\Windows NT\CurrentVersion', 'UBR', Revision) then
    Result := ((Version.Build = 22000) and (Revision >= 1817)) or
              ((Version.Build = 22621) and (Revision >= 1555));
end;

function NextButtonClick(CurPageID: Integer): Boolean;
var
  I, ErrorCode: Integer;
begin
  Result := True;
  if (CurPageID <> wpFinished) or WizardSilent or not WizardIsTaskSelected('torrent') then Exit;
  for I := 0 to WizardForm.RunList.Items.Count - 1 do begin
    if WizardForm.RunList.Checked[I] and
       (WizardForm.RunList.ItemCaption[I] = CustomMessage('ChooseDefaults')) then begin
      { Keep the normal [Run] entry as the fallback. Only suppress it if
        Windows accepted the direct link for our HKCU registration. }
      if SupportsAppSettings then
        if ShellExec('open', 'ms-settings:defaultapps?registeredAppUser=Shardis',
                     '', '', SW_SHOWNORMAL, ewNoWait, ErrorCode) then begin
          WizardForm.RunList.Checked[I] := False;
          Exit;
        end;
      MsgBox(CustomMessage('ChooseDefaultsHelp'), mbInformation, MB_OK);
      Exit;
    end;
  end;
end;

function CanReplace(const Exe: String): Boolean;
var
  Probe: TFileStream;
begin
  Result := True;
  if not FileExists(Exe) then Exit;
  try
    { Open existing only, without modifying or truncating the image. Windows
      denies write access while the executable is mapped into a process. }
    Probe := TFileStream.Create(Exe, fmOpenReadWrite or fmShareDenyNone);
    Probe.Free;
  except
    Result := False;
  end;
end;

function FindExitEvent(const Exe: String; var Saved: THandle; var Current: Boolean): THandle;
var
  I: Integer;
  Profile, Name: String;
  Endpoint: TFileStream;
  Session: AnsiString;
begin
  Result := 0;
  Saved := 0;
  Current := False;
  for I := 1 to ParamCount do
    if CompareText(ParamStr(I), '/NOCLOSEAPPLICATIONS') = 0 then Exit;

  { Match profile_dir and launch/upgrade.rs. Never search by window title,
    image basename or PID. A stale session cannot identify a new instance. }
  Profile := ExpandConstant('{localappdata}\StratumBiT');
  if not FileExists(Profile + '\queue.sqlite') then
    Profile := ExpandConstant('{localappdata}\Shardis');
  try
    Endpoint := TFileStream.Create(Profile + '\open.session', fmOpenRead or fmShareDenyWrite);
    try
      if Endpoint.Size <> 48 then Exit;
      SetLength(Session, 48);
      if Endpoint.Read(Session, 48) <> 48 then Exit;
    finally
      Endpoint.Free;
    end;
  except
    Exit;
  end;
  Name := 'Local\Shardis.Setup.' + Lowercase(GetSHA256OfString(Utf8Encode(Exe))) +
          '.' + Lowercase(GetSHA256OfString(Session));
  Result := OpenEvent($0002, False, Name + '.v2');  { EVENT_MODIFY_STATE }
  if Result <> 0 then begin
    Current := True;
    Saved := OpenEvent($00100000, False, Name + '.saved');  { SYNCHRONIZE }
  end else begin
    { 1.0.1 only supported a request. New clients do not expose this name. }
    Result := OpenEvent($0002, False, Name);
  end;
end;

function AwaitSavedExit(const Exe: String): String;
var
  I: Integer;
begin
  Result := CustomMessage('SaveUnconfirmed');
  if CompareText(Exe, PendingExe) <> 0 then Exit;
  { Keep the manual-reset event through process exit and wizard retries.
    No second lookup of the profile can substitute a newer session. }
  for I := 1 to 300 do begin
    if CanReplace(Exe) then begin
      if WaitForSave(PendingSave, 0) <> 0 then begin
        Log('Shardis exit was not confirmed');
        Exit;
      end;
      Log('Shardis confirmed a clean shutdown');
      CloseHandle(PendingSave);
      PendingSave := 0;
      Result := '';
      Exit;
    end;
    Sleep(100);
  end;
  Result := CustomMessage('ExitTimeout');
end;

function PrepareToInstall(var NeedsRestart: Boolean): String;
var
  Exe: String;
  Event, Saved: THandle;
  Current: Boolean;
  I: Integer;
begin
  Result := '';
  Exe := ExpandConstant('{app}\shardis.exe');
  if PendingSave <> 0 then begin
    Result := AwaitSavedExit(Exe);
    Exit;
  end;
  if CanReplace(Exe) then Exit;
  Event := FindExitEvent(Exe, Saved, Current);
  if Event <> 0 then begin
    try
      if Current then begin
        if (Saved = 0) or (WaitForSave(Saved, 0) <> 258) then begin  { WAIT_TIMEOUT }
          Result := CustomMessage('SaveUnconfirmed');
          Exit;
        end;
      end;
      if not WizardSilent then
        if MsgBox(CustomMessage('CloseForUpdate'), mbConfirmation, MB_OKCANCEL) <> IDOK then begin
          Result := CustomMessage('UpdateCancelled');
          Exit;
        end;
      if SetEvent(Event) then begin
        Log('Requested normal Shardis exit');
        if Current then begin
          PendingExe := Exe;
          PendingSave := Saved;
          Saved := 0;
          Result := AwaitSavedExit(Exe);
          Exit;
        end;
        for I := 1 to 300 do begin
          Sleep(100);
          if CanReplace(Exe) then Exit;
        end;
      end else if Current then begin
        Result := CustomMessage('SaveUnconfirmed');
        Exit;
      end;
    finally
      if Saved <> 0 then CloseHandle(Saved);
      CloseHandle(Event);
    end;
  end;

  { Older releases have no exit command. Keep the existing installation
    intact and let the user close the client before retrying. }
  while not CanReplace(Exe) do begin
    Result := CustomMessage('CannotReplace');
    if WizardSilent then Exit;
    if MsgBox(Result + #13#10#13#10 + CustomMessage('RetryAfterExit'),
        mbInformation, MB_RETRYCANCEL) <> IDRETRY then Exit;
  end;
  Result := '';
end;
