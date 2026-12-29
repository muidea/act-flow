<#
.SYNOPSIS
  ActFlow Windows One-Click Installer, Upgrader & Automatic Background Service Deployment

.DESCRIPTION
  Downloads a GitHub Release archive (x86_64-pc-windows-msvc) or installs from a local .zip archive,
  verifies SHA-256 integrity, installs/upgrades actflow.exe without overwriting existing takeover.toml
  or actflow.env, adds the install directory to PATH, and automatically registers & starts ActFlow
  as a background Windows Scheduled Task service (user AtLogOn by default, or SYSTEM AtStartup with -System).

.EXAMPLE
  # One-liner (latest release + auto background service):
  irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

.EXAMPLE
  # Install specific version system-wide (run as Administrator):
  .\scripts\install.ps1 -Version v0.1.0-rc.1 -System

.EXAMPLE
  # Binary-only install without registering background service:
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
    [string]$TaskName = "ActFlow",
    [string]$FromFile = "",
    [string]$ChecksumFile = "",
    [switch]$System,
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

if ($System -and (-not (Test-IsAdministrator))) {
    throw "-System requires an elevated Administrator PowerShell session."
}

if (-not $InstallDir) {
    $InstallDir = if ($System) { Join-Path $env:ProgramFiles "ActFlow\bin" } else { Join-Path $env:LOCALAPPDATA "ActFlow\bin" }
}
if (-not $ConfigDir) {
    $ConfigDir = if ($System) { Join-Path $env:ProgramData "ActFlow" } else { Join-Path $env:APPDATA "ActFlow" }
}
if (-not $DataDir) {
    $DataDir = if ($System) { Join-Path $env:ProgramData "ActFlow\data" } else { Join-Path $env:LOCALAPPDATA "ActFlow\data" }
}

$Target = "x86_64-pc-windows-msvc"
$BinPath = Join-Path $InstallDir "actflow.exe"
$ConfigFile = Join-Path $ConfigDir "takeover.toml"
$EnvFile = Join-Path $ConfigDir "actflow.env"
$RunnerScript = Join-Path $ConfigDir "run-actflow-service.ps1"
$PathScope = if ($System) { "Machine" } else { "User" }

if ([Environment]::Is64BitOperatingSystem -eq $false) {
    throw "Unsupported Windows architecture. Official Windows release target: $Target (64-bit)."
}

function Stop-ActFlowServiceIfRunning([bool]$ForceKill) {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($task) {
        if ($task.State -eq "Running") {
            Write-Info "Stopping scheduled task '$TaskName'..."
            Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
            Start-Sleep -Milliseconds 800
        }
    }
    $running = Get-Process -Name "actflow" -ErrorAction SilentlyContinue
    if ($running) {
        if ($ForceKill -or $task) {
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
        Write-Info "[dry-run] would stop/unregister Scheduled Task '$TaskName', remove $BinPath and $RunnerScript, and remove $InstallDir from $PathScope PATH (preserving $ConfigDir and $DataDir)"
        return
    }
    Stop-ActFlowServiceIfRunning -ForceKill ([bool]$StopRunning)
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($task) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Info "Removed Scheduled Task: $TaskName"
    }
    if (Test-Path $RunnerScript) {
        Remove-Item -Force $RunnerScript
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

    if ($ExampleSource -and (Test-Path $ExampleSource)) {
        Copy-Item -Force $ExampleSource (Join-Path $ConfigDir "takeover.example.toml")
    }

    if (-not (Test-Path $ConfigFile)) {
        $escapedDataDir = $DataDir.Replace('\', '\\').Replace('"', '\"')
        $defaultShell = if (Get-Command pwsh -ErrorAction SilentlyContinue) { "pwsh" } else { "powershell" }
        $initialToml = @"
# ActFlow Service Configuration (generated by install.ps1)
# See takeover.example.toml for full project/environment examples,
# or add and manage GitHub repositories directly in the Web Management Console.

[global]
data_dir = "$escapedDataDir"
max_concurrent_jobs = 4
poll_interval_secs = 20
stub_bind = "127.0.0.1:0"
ui_bind = "127.0.0.1:9420"
public_base_url = "http://127.0.0.1:9420"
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
# ActFlow Service Environment Variables (loaded automatically by run-actflow-service.ps1)
# Uncomment and set your GitHub PAT (requires repo / statuses:write permissions):
# ACTFLOW_GITHUB_TOKEN=ghp_replace_with_your_token
#
# Optional fixed Web Console admin token (leave unset to auto-generate into daemon.runtime.json):
# ACTFLOW_ADMIN_TOKEN=
"@
        Set-Content -Path $EnvFile -Value $envTemplate -Encoding UTF8
        Write-Info "Created service env template: $EnvFile"
    }
}

function Install-ActFlowService([bool]$BinaryUpdated) {
    $escapedBin = $BinPath.Replace("'", "''")
    $escapedCfg = $ConfigFile.Replace("'", "''")
    $escapedEnv = $EnvFile.Replace("'", "''")
    $escapedData = $DataDir.Replace("'", "''")

    $runnerBody = @"
# Auto-generated by ActFlow install.ps1; loads actflow.env and launches actflow daemon
`$ErrorActionPreference = 'Stop'
`$envFile = '$escapedEnv'
if (Test-Path `$envFile) {
    foreach (`$raw in Get-Content -Path `$envFile) {
        `$line = `$raw.Trim()
        if (-not `$line -or `$line.StartsWith('#')) { continue }
        `$idx = `$line.IndexOf('=')
        if (`$idx -gt 0) {
            `$key = `$line.Substring(0, `$idx).Trim()
            `$val = `$line.Substring(`$idx + 1).Trim()
            if ((`$val.StartsWith('"') -and `$val.EndsWith('"')) -or (`$val.StartsWith("'") -and `$val.EndsWith("'"))) {
                `$val = `$val.Substring(1, `$val.Length - 2)
            }
            if (`$key) { [Environment]::SetEnvironmentVariable(`$key, `$val, 'Process') }
        }
    }
}
Set-Location -Path '$escapedData'
& '$escapedBin' daemon --config '$escapedCfg'
"@
    Set-Content -Path $RunnerScript -Value $runnerBody -Encoding UTF8

    $psExe = Join-Path $env:SystemRoot "System32\WindowsPowerShell\v1.0\powershell.exe"
    $action = New-ScheduledTaskAction -Execute $psExe `
        -Argument "-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$RunnerScript`"" `
        -WorkingDirectory $DataDir

    $settings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -StartWhenAvailable `
        -ExecutionTimeLimit (New-TimeSpan -Seconds 0) `
        -RestartCount 3 `
        -RestartInterval (New-TimeSpan -Minutes 1) `
        -MultipleInstances IgnoreNew

    if ($System) {
        $trigger = New-ScheduledTaskTrigger -AtStartup
        $principal = New-ScheduledTaskPrincipal -UserId "NT AUTHORITY\SYSTEM" -LogonType ServiceAccount -RunLevel Highest
    } else {
        $currentUser = [Security.Principal.WindowsIdentity]::GetCurrent().Name
        $trigger = New-ScheduledTaskTrigger -AtLogOn -User $currentUser
        $principal = New-ScheduledTaskPrincipal -UserId $currentUser -LogonType Interactive -RunLevel Limited
    }

    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($existing) {
        if ($existing.State -eq "Running" -and $BinaryUpdated) {
            Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
            Start-Sleep -Milliseconds 600
        }
        Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description "ActFlow Zero-Intrusion GitHub Actions Failover Runner" -Force | Out-Null
        Write-Info "Updated Scheduled Task service: $TaskName"
    } else {
        Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description "ActFlow Zero-Intrusion GitHub Actions Failover Runner" -Force | Out-Null
        Write-Info "Registered Scheduled Task service: $TaskName"
    }

    $taskNow = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($taskNow -and ($taskNow.State -ne "Running" -or $BinaryUpdated)) {
        Write-Info "Starting background service '$TaskName'..."
        Start-ScheduledTask -TaskName $TaskName
    }

    Start-Sleep -Seconds 2
    $taskCheck = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($taskCheck -and $taskCheck.State -eq "Running") {
        Write-Info "Background service '$TaskName' is Running."
        try {
            & $BinPath status --show-url --config $ConfigFile | ForEach-Object { Write-Info "  $_" }
        } catch { }
    } else {
        Write-Warn "Scheduled Task '$TaskName' is registered but did not enter Running state immediately. Inspect with: Get-ScheduledTaskInfo -TaskName $TaskName"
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
    Write-Info "[dry-run] Target tag     : $Tag"
    Write-Info "[dry-run] Target triple  : $Target"
    Write-Info "[dry-run] Install binary : $BinPath"
    Write-Info "[dry-run] Config file    : $ConfigFile"
    Write-Info "[dry-run] Env file       : $EnvFile"
    Write-Info "[dry-run] Data dir       : $DataDir"
    if (-not $NoService) {
        Write-Info "[dry-run] Service task   : $TaskName (Scheduled Task, auto-register & start)"
    } else {
        Write-Info "[dry-run] Service task   : skipped (-NoService)"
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

        Stop-ActFlowServiceIfRunning -ForceKill ([bool]$StopRunning)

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
        Install-ActFlowService -BinaryUpdated $BinaryUpdated
    } else {
        Write-Info "Skipped background service setup (-NoService)."
    }

    Write-Info "Next steps:"
    if (-not $NoService) {
        Write-Info "  1. Configure ACTFLOW_GITHUB_TOKEN in $EnvFile, then restart: Stop-ScheduledTask -TaskName $TaskName; Start-ScheduledTask -TaskName $TaskName"
        Write-Info "  2. Check health & Web UI URL: $BinPath status --config `"$ConfigFile`""
        Write-Info "  3. Inspect service status:    Get-ScheduledTask -TaskName $TaskName"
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
