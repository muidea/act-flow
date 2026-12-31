<#
.SYNOPSIS
  ActFlow Windows One-Click Installer, Upgrader & Native Windows Service Deployment

.DESCRIPTION
  Downloads a GitHub Release archive (x86_64-pc-windows-msvc) or installs from a local .zip archive,
  verifies SHA-256 integrity, installs/upgrades actflow.exe without overwriting existing takeover.toml
  or actflow.env, adds the install directory to PATH, and automatically registers & starts ActFlow
  as a native Windows Service (SCM) with automatic crash recovery.

.EXAMPLE
  # One-liner in Administrator PowerShell (latest release + native Windows Service):
  irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

.EXAMPLE
  # Install specific version as Manual-start Windows Service:
  .\scripts\install.ps1 -Version v0.1.0-rc.1 -StartupType Manual

.EXAMPLE
  # Non-admin binary-only install (skip Windows Service registration):
  .\scripts\install.ps1 -NoService

.EXAMPLE
  # Offline / air-gapped upgrade from downloaded zip:
  .\scripts\install.ps1 -FromFile .\actflow-v0.1.0-rc.1-x86_64-pc-windows-msvc.zip -ChecksumFile .\SHA256SUMS.txt
#>
[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$Repo = $(if ($env:ACTFLOW_REPO) { $env:ACTFLOW_REPO } else { "muidea/act-flow" }),
    [string]$InstallDir = "",
    [string]$ConfigDir = "",
    [string]$DataDir = "",
    [string]$ServiceName = "ActFlow",
    [ValidateSet("Automatic", "Manual")]
    [string]$StartupType = "Automatic",
    [string]$FromFile = "",
    [string]$ChecksumFile = "",
    [string]$UiBind = "127.0.0.1:9420",
    [string]$StubBind = "127.0.0.1:0",
    [string]$PublicUrl = "",
    [string]$AdminToken = "",
    [switch]$GenerateAdminToken,
    [switch]$NoStart,
    [switch]$NoService,
    [switch]$NoPathUpdate,
    [switch]$StopRunning,
    [switch]$Prerelease,
    [switch]$Force,
    [switch]$Uninstall,
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# Ensure TLS 1.2 is enabled for GitHub API/Release downloads on Windows PowerShell 5.1
try {
    [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
} catch { }

function Write-Info([string]$Msg) { Write-Host "[actflow-install] $Msg" }
function Write-Warn([string]$Msg) { Write-Warning "[actflow-install] $Msg" }

function Test-IsAdministrator {
    try {
        $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
        $principal = New-Object Security.Principal.WindowsPrincipal($identity)
        return $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
    } catch {
        return $false
    }
}

$IsAdmin = Test-IsAdministrator
if ((-not $NoService) -and (-not $DryRun) -and (-not $Uninstall) -and (-not $IsAdmin)) {
    throw "Installing/updating the native Windows Service '$ServiceName' requires an elevated Administrator PowerShell session. Right-click PowerShell -> 'Run as administrator', or pass -NoService for a user-level binary-only install."
}

if (-not $InstallDir) {
    $InstallDir = if ($NoService) { Join-Path $env:LOCALAPPDATA "ActFlow\bin" } else { Join-Path $env:ProgramFiles "ActFlow\bin" }
}
if (-not $ConfigDir) {
    $ConfigDir = if ($NoService) { Join-Path $env:APPDATA "ActFlow" } else { Join-Path $env:ProgramData "ActFlow" }
}
if (-not $DataDir) {
    $DataDir = if ($NoService) { Join-Path $env:LOCALAPPDATA "ActFlow\data" } else { Join-Path $env:ProgramData "ActFlow\data" }
}

$Target = "x86_64-pc-windows-msvc"
$BinPath = Join-Path $InstallDir "actflow.exe"
$ConfigFile = Join-Path $ConfigDir "takeover.toml"
$EnvFile = Join-Path $ConfigDir "actflow.env"
$LegacyRunnerScript = Join-Path $ConfigDir "run-actflow-service.ps1"
$LogFile = Join-Path $DataDir "logs\service.log"
$PathScope = if ((-not $NoService) -or ($env:ProgramFiles -and $InstallDir.StartsWith($env:ProgramFiles, [StringComparison]::OrdinalIgnoreCase))) { "Machine" } else { "User" }

if ([Environment]::Is64BitOperatingSystem -eq $false) {
    throw "Unsupported Windows architecture. Official Windows release target: $Target (64-bit)."
}

function Stop-LegacyScheduledTaskIfPresent([bool]$RemoveTask) {
    if (-not (Get-Command Get-ScheduledTask -ErrorAction SilentlyContinue)) {
        return
    }
    $task = Get-ScheduledTask -TaskName $ServiceName -ErrorAction SilentlyContinue
    if (-not $task) {
        return
    }
    if ($task.State -eq "Running") {
        Write-Info "Stopping legacy Scheduled Task '$ServiceName'..."
        Stop-ScheduledTask -TaskName $ServiceName -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 800
    }
    if ($RemoveTask) {
        Unregister-ScheduledTask -TaskName $ServiceName -Confirm:$false -ErrorAction SilentlyContinue
        Write-Info "Removed legacy Scheduled Task: $ServiceName"
    }
}

function Wait-ServiceStatus([string]$DesiredStatus, [int]$TimeoutSeconds) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $svc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
        if (-not $svc) {
            return ($DesiredStatus -eq "Deleted")
        }
        if ([string]$svc.Status -eq $DesiredStatus) {
            return $true
        }
        Start-Sleep -Milliseconds 400
    }
    return $false
}

function Stop-ActFlowWindowsService([bool]$ForceKill, [bool]$RemoveLegacyTask) {
    $svc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    $managed = $false
    if ($svc) {
        $managed = $true
        if ([string]$svc.Status -ne "Stopped") {
            Write-Info "Stopping Windows Service '$ServiceName'..."
            Stop-Service -Name $ServiceName -Force -ErrorAction SilentlyContinue
            if (-not (Wait-ServiceStatus -DesiredStatus "Stopped" -TimeoutSeconds 35)) {
                Write-Warn "Timed out waiting for Windows Service '$ServiceName' to reach Stopped state."
            }
            Start-Sleep -Milliseconds 500
        }
    }

    Stop-LegacyScheduledTaskIfPresent -RemoveTask $RemoveLegacyTask

    $running = Get-Process -Name "actflow" -ErrorAction SilentlyContinue
    if ($running) {
        if ($ForceKill -or $managed) {
            Write-Info "Stopping running actflow.exe process(es)..."
            $running | Stop-Process -Force -ErrorAction SilentlyContinue
            Start-Sleep -Milliseconds 600
        } else {
            throw "actflow.exe is currently running. Stop it gracefully (Ctrl+C) or re-run with -StopRunning."
        }
    }
}

if ($Uninstall) {
    Write-Info "Uninstalling ActFlow..."
    if ($DryRun) {
        Write-Info "[dry-run] would stop/delete Windows Service '$ServiceName', remove $BinPath, and remove $InstallDir from $PathScope PATH (preserving $ConfigDir and $DataDir)"
        return
    }
    $existingSvc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($existingSvc -and (-not $IsAdmin)) {
        throw "Removing Windows Service '$ServiceName' requires an elevated Administrator PowerShell session."
    }
    Stop-ActFlowWindowsService -ForceKill ([bool]$StopRunning) -RemoveLegacyTask $true
    if ($existingSvc) {
        & sc.exe delete $ServiceName | Out-Null
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to delete Windows Service '$ServiceName' (sc.exe exit code: $LASTEXITCODE)."
        }
        [void](Wait-ServiceStatus -DesiredStatus "Deleted" -TimeoutSeconds 10)
        Write-Info "Deleted Windows Service: $ServiceName"
    }
    if (Test-Path $LegacyRunnerScript) {
        Remove-Item -Force $LegacyRunnerScript
    }
    if (Test-Path $BinPath) {
        Remove-Item -Force $BinPath
        Write-Info "Removed binary: $BinPath"
    }
    $curPath = [Environment]::GetEnvironmentVariable("Path", $PathScope)
    if ($curPath) {
        $parts = $curPath -split ';' | Where-Object { $_ -and ($_.TrimEnd('\') -ine $InstallDir.TrimEnd('\')) }
        [Environment]::SetEnvironmentVariable("Path", ($parts -join ';'), $PathScope)
    }
    Write-Info "Uninstall complete. Preserved config ($ConfigDir) and data ($DataDir)."
    return
}

function Get-GitHubHeaders {
    $headers = @{
        "User-Agent" = "actflow-installer/1.0"
        "Accept"     = "application/vnd.github+json"
    }
    if ($env:GITHUB_TOKEN) {
        $headers["Authorization"] = "Bearer $($env:GITHUB_TOKEN)"
    }
    return $headers
}

function Resolve-ReleaseTag {
    if ($FromFile) {
        $base = Split-Path -Leaf $FromFile
        if ($base -match ("^actflow-(v.+)-" + [regex]::Escape($Target) + "\.zip$")) {
            return $Matches[1]
        }
        if ($base -match '^actflow-(v[^-]+)-') {
            return $Matches[1]
        }
        return "local"
    }
    if ($Version -ne "latest") {
        if ($Version.StartsWith("v")) { return $Version }
        return "v$Version"
    }
    if (-not $Prerelease) {
        $latestUrl = "https://api.github.com/repos/$Repo/releases/latest"
        try {
            $resp = Invoke-RestMethod -Uri $latestUrl -Headers (Get-GitHubHeaders) -UseBasicParsing
            if ($resp.tag_name) {
                return [string]$resp.tag_name
            }
        } catch {
            $statusCode = $null
            if ($_.Exception.Response -and $_.Exception.Response.StatusCode) {
                $statusCode = [int]$_.Exception.Response.StatusCode
            }
            if ($statusCode -eq 404) {
                Write-Warn "No stable release found for $Repo; checking latest pre-release..."
            } else {
                throw "Failed to query $latestUrl ($($_.Exception.Message)). Specify -Version vX.Y.Z or set GITHUB_TOKEN."
            }
        }
    }

    $listUrl = "https://api.github.com/repos/$Repo/releases?per_page=10"
    $releases = Invoke-RestMethod -Uri $listUrl -Headers (Get-GitHubHeaders) -UseBasicParsing
    $chosen = @($releases) | Where-Object { $_ -and (-not $_.draft) -and $_.tag_name } | Select-Object -First 1
    if (-not $chosen) {
        throw "No published releases found at $listUrl. Specify -Version vX.Y.Z or set GITHUB_TOKEN."
    }
    if (-not $Prerelease) {
        Write-Warn "Using latest pre-release: $($chosen.tag_name)"
    }
    return [string]$chosen.tag_name
}

function Test-Sha256Match([string]$ArchivePath, [string]$SumsPath) {
    $archiveName = Split-Path -Leaf $ArchivePath
    $expected = $null
    foreach ($line in Get-Content -Path $SumsPath) {
        if ($line -match '^([0-9a-fA-F]{64})\s+\*?(.+)$') {
            if ($Matches[2].Trim() -eq $archiveName) {
                $expected = $Matches[1].ToLowerInvariant()
                break
            }
        }
    }
    if (-not $expected) {
        throw "Checksum entry for '$archiveName' not found in $SumsPath"
    }
    $actual = (Get-FileHash -Path $ArchivePath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actual -ne $expected) {
        throw "SHA-256 checksum mismatch for $archiveName! expected=$expected actual=$actual"
    }
    Write-Info "SHA-256 verified ($($actual.Substring(0,16))...)"
}

function Initialize-ConfigFiles([string]$ExampleSource) {
    New-Item -ItemType Directory -Force -Path $ConfigDir | Out-Null
    New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
    New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "logs") | Out-Null

    if ($ExampleSource -and (Test-Path $ExampleSource)) {
        Copy-Item -Force $ExampleSource (Join-Path $ConfigDir "takeover.example.toml")
    }

    if (-not (Test-Path $ConfigFile)) {
        $escapedDataDir = $DataDir.Replace('\', '\\').Replace('"', '\"')
        $escapedUiBind = $UiBind.Replace('\', '\\').Replace('"', '\"')
        $escapedStubBind = $StubBind.Replace('\', '\\').Replace('"', '\"')
        $effectivePub = if ($PublicUrl) { $PublicUrl } else { "http://$UiBind" }
        $escapedPub = $effectivePub.Replace('\', '\\').Replace('"', '\"')
        $defaultShell = if (Get-Command pwsh -ErrorAction SilentlyContinue) { "pwsh" } else { "powershell" }
        $initialToml = @"
# ActFlow Service Configuration (generated by install.ps1)
# See takeover.example.toml for full project/environment examples,
# or add and manage GitHub repositories directly in the Web Management Console.

[global]
data_dir = "$escapedDataDir"
max_concurrent_jobs = 4
poll_interval_secs = 20
stub_bind = "$escapedStubBind"
ui_bind = "$escapedUiBind"
public_base_url = "$escapedPub"
admin_token_env = "ACTFLOW_ADMIN_TOKEN"
ui_readonly = false
ui_public_readonly = true
cache_max_bytes = 21474836480
action_ref_ttl_secs = 3600
recovery_policy = "mark_failed"

[github]
api_base = "https://api.github.com"
token_env = "ACTFLOW_GITHUB_TOKEN"
status_context_prefix = "actflow"

[shims]
native_checkout = true

[runner.labels]
"windows-latest" = { backend = "host", profile = "default" }
"ubuntu-latest"  = { backend = "skip", skipped_as_success = true }
"macos-latest"   = { backend = "skip", skipped_as_success = true }

[runner.host_profiles.default]
shell = "$defaultShell"
extra_path = []
inherit_host_env = true
allow_env_keys = ["USERPROFILE", "USERNAME", "SystemRoot", "TEMP", "TMP", "CARGO_HOME", "RUSTUP_HOME"]
"@
        Set-Content -Path $ConfigFile -Value $initialToml -Encoding UTF8
        Write-Info "Created initial service config: $ConfigFile"
    } else {
        Write-Info "Preserved existing config: $ConfigFile"
    }

    if (-not (Test-Path $EnvFile)) {
        $envTemplate = @"
# ActFlow Service Environment Variables (loaded natively by actflow service run --env-file)
# Uncomment and set your GitHub PAT (requires repo / statuses:write permissions):
# ACTFLOW_GITHUB_TOKEN=ghp_replace_with_your_token
#
# Optional fixed Web Console admin token (leave unset to auto-generate into daemon.runtime.json):
# ACTFLOW_ADMIN_TOKEN=
"@
        Set-Content -Path $EnvFile -Value $envTemplate -Encoding UTF8
        Write-Info "Created service env template: $EnvFile"
    }

    if ($AdminToken -or $GenerateAdminToken) {
        $lines = @(Get-Content -Path $EnvFile -ErrorAction SilentlyContinue)
        $hasTok = $lines | Where-Object { $_ -match '^\s*ACTFLOW_ADMIN_TOKEN=.+$' }
        if ($hasTok -and (-not $AdminToken)) {
            Write-Info "Preserved existing ACTFLOW_ADMIN_TOKEN in $EnvFile"
        } else {
            $tokVal = $AdminToken
            if (-not $tokVal) {
                $buf = New-Object byte[] 32
                $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
                $rng.GetBytes($buf)
                $rng.Dispose()
                $tokVal = ([BitConverter]::ToString($buf) -replace '-', '').ToLowerInvariant()
            }
            $filtered = $lines | Where-Object { $_ -notmatch '^\s*#?\s*ACTFLOW_ADMIN_TOKEN=' }
            Set-Content -Path $EnvFile -Value ($filtered + "ACTFLOW_ADMIN_TOKEN=$tokVal") -Encoding UTF8
            Write-Info "Persisted ACTFLOW_ADMIN_TOKEN in $EnvFile (value redacted)."
        }
    }
}

function Install-ActFlowWindowsService([bool]$BinaryUpdated) {
    Stop-LegacyScheduledTaskIfPresent -RemoveTask $true
    if (Test-Path $LegacyRunnerScript) {
        Remove-Item -Force $LegacyRunnerScript -ErrorAction SilentlyContinue
    }

    $binCmd = "`"$BinPath`" service run --service-name `"$ServiceName`" --config `"$ConfigFile`" --env-file `"$EnvFile`""
    $existing = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue

    if (-not $existing) {
        New-Service `
            -Name $ServiceName `
            -BinaryPathName $binCmd `
            -DisplayName "ActFlow CI Failover Runner" `
            -Description "ActFlow Zero-Intrusion GitHub Actions Failover Runner" `
            -StartupType $StartupType | Out-Null
        Write-Info "Registered Windows Service: $ServiceName (StartupType=$StartupType)"
    } else {
        $escapedName = $ServiceName.Replace("'", "''")
        $cimSvc = Get-CimInstance -ClassName Win32_Service -Filter "Name='$escapedName'"
        if (-not $cimSvc) {
            throw "Windows Service '$ServiceName' found via Get-Service but missing in Win32_Service CIM."
        }
        $cimStartMode = if ($StartupType -eq "Automatic") { "Automatic" } else { "Manual" }
        $res = $cimSvc | Invoke-CimMethod -MethodName Change -Arguments @{
            PathName  = $binCmd
            StartMode = $cimStartMode
        }
        if ($res.ReturnValue -ne 0) {
            throw "Failed to update Windows Service '$ServiceName' configuration (Win32_Service.Change ReturnValue=$($res.ReturnValue))."
        }
        Write-Info "Updated Windows Service: $ServiceName (StartupType=$StartupType)"
    }

    # Configure automatic crash recovery with SCM
    & sc.exe failure $ServiceName reset= 86400 actions= restart/5000/restart/15000/restart/30000 | Out-Null
    & sc.exe failureflag $ServiceName 1 | Out-Null

    if ($NoStart) {
        Write-Info "Windows Service '$ServiceName' configured; skipped start (-NoStart)."
        return
    }

    $svcNow = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($svcNow -and [string]$svcNow.Status -ne "Running") {
        Write-Info "Starting Windows Service '$ServiceName'..."
        Start-Service -Name $ServiceName
    } elseif ($svcNow -and $BinaryUpdated) {
        Write-Info "Restarting Windows Service '$ServiceName' to apply upgrade..."
        Restart-Service -Name $ServiceName -Force
    }

    $probeBind = $UiBind
    if (Test-Path $ConfigFile) {
        $cfgLine = Get-Content -Path $ConfigFile | Where-Object { $_ -match '^\s*ui_bind\s*=\s*"([^"]+)"' } | Select-Object -First 1
        if ($cfgLine -and ($cfgLine -match '^\s*ui_bind\s*=\s*"([^"]+)"')) { $probeBind = $Matches[1] }
    }
    $parts = $probeBind -split ':'
    $probePort = $parts[-1]
    $probeHost = ($parts[0..($parts.Length - 2)] -join ':')
    if (-not $probeHost -or $probeHost -in @("0.0.0.0", "::", "[::]")) { $probeHost = "127.0.0.1" }
    $probeUrl = "http://${probeHost}:${probePort}/healthz"
    $healthy = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri $probeUrl -TimeoutSec 2 -UseBasicParsing
            if ($resp.StatusCode -eq 200) { $healthy = $true; break }
        } catch { }
        Start-Sleep -Milliseconds 500
    }

    if ($healthy) {
        Write-Info "Windows Service '$ServiceName' is Running and healthy ($probeUrl)."
        try {
            & $BinPath status --show-url --config $ConfigFile | ForEach-Object { Write-Info "  $_" }
        } catch { }
        Write-Info "  Service log: $LogFile"
    } else {
        Write-Warn "Windows Service '$ServiceName' did not pass $probeUrl within 15s. Inspect: Get-Service -Name $ServiceName"
        if (Test-Path $LogFile) {
            Get-Content -Path $LogFile -Tail 30 | ForEach-Object { Write-Warn "  $_" }
        }
    }
}

$InstalledVer = ""
if (Test-Path $BinPath) {
    try {
        $verOut = (& $BinPath --version 2>$null | Select-Object -First 1)
        if ($verOut -match '(\d+\.\d+\.\d+[^\s]*)') {
            $InstalledVer = $Matches[1]
            Write-Info "Detected installed actflow version: v$InstalledVer ($BinPath)"
        }
    } catch { }
}

$Tag = Resolve-ReleaseTag
$ArchiveName = "actflow-$Tag-$Target.zip"

if ($DryRun) {
    $effectivePub = if ($PublicUrl) { $PublicUrl } else { "http://$UiBind" }
    Write-Info "[dry-run] Target tag     : $Tag"
    Write-Info "[dry-run] Target triple  : $Target"
    Write-Info "[dry-run] Install binary : $BinPath"
    Write-Info "[dry-run] Config file    : $ConfigFile"
    Write-Info "[dry-run] Env file       : $EnvFile"
    Write-Info "[dry-run] Data dir       : $DataDir"
    Write-Info "[dry-run] Service log    : $LogFile"
    Write-Info "[dry-run] UI / Stub bind : $UiBind / $StubBind"
    Write-Info "[dry-run] Public URL     : $effectivePub"
    if ($AdminToken) {
        Write-Info "[dry-run] Admin token    : provided (redacted, persisted to $EnvFile)"
    } elseif ($GenerateAdminToken) {
        Write-Info "[dry-run] Admin token    : auto-generate 32-byte hex if unset in $EnvFile"
    }
    if (-not $NoService -and (-not $NoStart)) {
        Write-Info "[dry-run] Windows Service: $ServiceName (StartupType=$StartupType, auto-register & start via SCM)"
    } elseif (-not $NoService) {
        Write-Info "[dry-run] Windows Service: $ServiceName (StartupType=$StartupType, register only, -NoStart)"
    } else {
        Write-Info "[dry-run] Windows Service: skipped (-NoService)"
    }
    return
}

$BinaryUpdated = $false
$ExampleSource = ""
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("actflow-install-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

try {
    if ($InstalledVer -and ($Tag -eq "v$InstalledVer") -and (-not $Force)) {
        Write-Info "ActFlow $Tag is already installed at $BinPath; skipping binary download (pass -Force to reinstall)."
    } else {
        $ArchivePath = Join-Path $TmpDir $ArchiveName
        if ($FromFile) {
            if (-not (Test-Path $FromFile)) { throw "Local archive not found: $FromFile" }
            $ArchivePath = (Resolve-Path $FromFile).Path
            if ($ChecksumFile) {
                if (-not (Test-Path $ChecksumFile)) { throw "Checksum file not found: $ChecksumFile" }
                Test-Sha256Match -ArchivePath $ArchivePath -SumsPath $ChecksumFile
            } else {
                Write-Warn "Offline -FromFile mode without -ChecksumFile; skipping SHA-256 check."
            }
        } else {
            $baseUrl = "https://github.com/$Repo/releases/download/$Tag"
            $headers = Get-GitHubHeaders
            Write-Info "Downloading $ArchiveName from $Repo ($Tag)..."
            Invoke-WebRequest -Uri "$baseUrl/$ArchiveName" -Headers $headers -OutFile $ArchivePath -UseBasicParsing
            $sumsPath = Join-Path $TmpDir "SHA256SUMS.txt"
            Write-Info "Downloading SHA256SUMS.txt..."
            Invoke-WebRequest -Uri "$baseUrl/SHA256SUMS.txt" -Headers $headers -OutFile $sumsPath -UseBasicParsing
            Test-Sha256Match -ArchivePath $ArchivePath -SumsPath $sumsPath
        }

        $ExtractDir = Join-Path $TmpDir "extract"
        Expand-Archive -Path $ArchivePath -DestinationPath $ExtractDir -Force

        $NewBin = Get-ChildItem -Path $ExtractDir -Recurse -Filter "actflow.exe" | Select-Object -First 1
        if (-not $NewBin) {
            throw "Archive did not contain actflow.exe"
        }

        Stop-ActFlowWindowsService -ForceKill ([bool]$StopRunning) -RemoveLegacyTask (-not $NoService)

        New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null

        $BackupPath = "$BinPath.bak"
        if (Test-Path $BackupPath) { Remove-Item -Force $BackupPath }
        if (Test-Path $BinPath) { Move-Item -Force $BinPath $BackupPath }
        try {
            Copy-Item -Force $NewBin.FullName $BinPath
            if (Test-Path $BackupPath) { Remove-Item -Force $BackupPath }
        } catch {
            if (Test-Path $BackupPath) { Move-Item -Force $BackupPath $BinPath }
            throw
        }
        $BinaryUpdated = $true

        $ExampleToml = Get-ChildItem -Path $ExtractDir -Recurse -Filter "takeover.example.toml" | Select-Object -First 1
        if ($ExampleToml) { $ExampleSource = $ExampleToml.FullName }

        $NewVerOut = (& $BinPath --version | Select-Object -First 1)
        if ($InstalledVer) {
            Write-Info "Upgraded ActFlow: v$InstalledVer -> $NewVerOut ($BinPath)"
        } else {
            Write-Info "Installed ActFlow: $NewVerOut ($BinPath)"
        }
    }

    Initialize-ConfigFiles -ExampleSource $ExampleSource

    if (-not $NoPathUpdate) {
        $curPath = [Environment]::GetEnvironmentVariable("Path", $PathScope)
        $parts = @()
        if ($curPath) { $parts = $curPath -split ';' | Where-Object { $_ } }
        $exists = $parts | Where-Object { $_.TrimEnd('\') -ieq $InstallDir.TrimEnd('\') }
        if (-not $exists) {
            $newPath = (($parts + $InstallDir) -join ';')
            [Environment]::SetEnvironmentVariable("Path", $newPath, $PathScope)
            Write-Info "Added $InstallDir to $PathScope PATH (open a new terminal to take effect)."
        }
    }

    if (-not $NoService) {
        Install-ActFlowWindowsService -BinaryUpdated $BinaryUpdated
    } else {
        Write-Info "Skipped Windows Service setup (-NoService)."
    }

    Write-Info "Next steps:"
    if (-not $NoService) {
        Write-Info "  1. Configure ACTFLOW_GITHUB_TOKEN in $EnvFile, then restart: Restart-Service -Name $ServiceName"
        Write-Info "  2. Check health & Web UI URL: $BinPath status --config `"$ConfigFile`""
        Write-Info "  3. Inspect service & logs:    Get-Service -Name $ServiceName ; Get-Content `"$LogFile`" -Tail 50"
    } else {
        Write-Info "  1. Edit $ConfigFile and set `$env:ACTFLOW_GITHUB_TOKEN"
        Write-Info "  2. Verify environment: $BinPath doctor --config `"$ConfigFile`""
        Write-Info "  3. Start daemon:       $BinPath daemon --config `"$ConfigFile`""
    }
} finally {
    if (Test-Path $TmpDir) {
        Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
    }
}
