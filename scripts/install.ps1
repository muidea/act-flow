<#
.SYNOPSIS
  ActFlow Windows One-Click Installer & Upgrader

.DESCRIPTION
  Downloads a GitHub Release archive (x86_64-pc-windows-msvc) or installs from a local .zip archive,
  verifies SHA-256 integrity, installs/upgrades actflow.exe atomically without overwriting existing
  takeover.toml, and optionally adds the install directory to User PATH.

.EXAMPLE
  # One-liner (latest release):
  irm https://raw.githubusercontent.com/muidea/act-flow/master/scripts/install.ps1 | iex

.EXAMPLE
  # Install specific version:
  .\scripts\install.ps1 -Version v0.1.0

.EXAMPLE
  # Offline / air-gapped upgrade from downloaded zip:
  .\scripts\install.ps1 -FromFile .\actflow-v0.1.0-x86_64-pc-windows-msvc.zip -ChecksumFile .\SHA256SUMS.txt
#>
[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$Repo = $(if ($env:ACTFLOW_REPO) { $env:ACTFLOW_REPO } else { "muidea/act-flow" }),
    [string]$InstallDir = $(Join-Path $env:LOCALAPPDATA "ActFlow\bin"),
    [string]$ConfigDir = $(Join-Path $env:APPDATA "ActFlow"),
    [string]$FromFile = "",
    [string]$ChecksumFile = "",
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

$Target = "x86_64-pc-windows-msvc"
$BinPath = Join-Path $InstallDir "actflow.exe"

if ([Environment]::Is64BitOperatingSystem -eq $false) {
    throw "Unsupported Windows architecture. Official Windows release target: $Target (64-bit)."
}

if ($Uninstall) {
    Write-Info "Uninstalling ActFlow..."
    if ($DryRun) {
        Write-Info "[dry-run] would remove $BinPath and remove $InstallDir from User PATH (preserving $ConfigDir)"
        return
    }
    $running = Get-Process -Name "actflow" -ErrorAction SilentlyContinue
    if ($running) {
        if ($StopRunning) {
            Write-Info "Stopping running actflow process(es)..."
            $running | Stop-Process -Force
            Start-Sleep -Milliseconds 500
        } else {
            throw "actflow.exe is currently running. Stop it first or pass -StopRunning."
        }
    }
    if (Test-Path $BinPath) {
        Remove-Item -Force $BinPath
        Write-Info "Removed binary: $BinPath"
    }
    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($userPath) {
        $parts = $userPath -split ';' | Where-Object { $_ -and ($_.TrimEnd('\') -ine $InstallDir.TrimEnd('\')) }
        [Environment]::SetEnvironmentVariable("Path", ($parts -join ';'), "User")
    }
    Write-Info "Uninstall complete. Preserved config directory: $ConfigDir"
    return
}

function Get-GitHubHeaders {
    $headers = @{ "User-Agent" = "actflow-installer/1.0" }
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

if ($InstalledVer -and ($Tag -eq "v$InstalledVer") -and (-not $Force)) {
    Write-Info "ActFlow $Tag is already installed at $BinPath. Pass -Force to reinstall."
    return
}

if ($DryRun) {
    Write-Info "[dry-run] Target tag     : $Tag"
    Write-Info "[dry-run] Target triple  : $Target"
    Write-Info "[dry-run] Install binary : $BinPath"
    Write-Info "[dry-run] Config dir     : $ConfigDir"
    return
}

$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("actflow-install-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force -Path $TmpDir | Out-Null

try {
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

    $running = Get-Process -Name "actflow" -ErrorAction SilentlyContinue
    if ($running) {
        if ($StopRunning) {
            Write-Info "Stopping running actflow process(es) for upgrade..."
            $running | Stop-Process -Force
            Start-Sleep -Milliseconds 500
        } else {
            throw "actflow.exe is currently running. Stop it gracefully (Ctrl+C) or re-run with -StopRunning."
        }
    }

    New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
    New-Item -ItemType Directory -Force -Path $ConfigDir | Out-Null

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

    $ExampleToml = Get-ChildItem -Path $ExtractDir -Recurse -Filter "takeover.example.toml" | Select-Object -First 1
    if ($ExampleToml) {
        Copy-Item -Force $ExampleToml.FullName (Join-Path $ConfigDir "takeover.example.toml")
        $UserToml = Join-Path $ConfigDir "takeover.toml"
        if (-not (Test-Path $UserToml)) {
            Copy-Item -Force $ExampleToml.FullName $UserToml
            Write-Info "Created initial config: $UserToml"
        } else {
            Write-Info "Preserved existing config: $UserToml (updated takeover.example.toml)"
        }
    }

    if (-not $NoPathUpdate) {
        $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $parts = @()
        if ($userPath) { $parts = $userPath -split ';' | Where-Object { $_ } }
        $exists = $parts | Where-Object { $_.TrimEnd('\') -ieq $InstallDir.TrimEnd('\') }
        if (-not $exists) {
            $newPath = (($parts + $InstallDir) -join ';')
            [Environment]::SetEnvironmentVariable("Path", $newPath, "User")
            Write-Info "Added $InstallDir to User PATH (open a new terminal to take effect)."
        }
    }

    $NewVerOut = (& $BinPath --version | Select-Object -First 1)
    if ($InstalledVer) {
        Write-Info "Upgraded ActFlow: v$InstalledVer -> $NewVerOut ($BinPath)"
    } else {
        Write-Info "Installed ActFlow: $NewVerOut ($BinPath)"
    }

    Write-Info "Next steps:"
    Write-Info "  1. Edit $(Join-Path $ConfigDir 'takeover.toml') and set `$env:ACTFLOW_GITHUB_TOKEN"
    Write-Info "  2. Verify environment: $BinPath doctor --config `"$(Join-Path $ConfigDir 'takeover.toml')`""
    Write-Info "  3. Start daemon:       $BinPath daemon --config `"$(Join-Path $ConfigDir 'takeover.toml')`""
} finally {
    if (Test-Path $TmpDir) {
        Remove-Item -Recurse -Force $TmpDir -ErrorAction SilentlyContinue
    }
}
