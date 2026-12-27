[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$InstallRoot = (Join-Path $env:LOCALAPPDATA "Programs\Rterm"),
    [switch]$SkipPath
)

$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$repository = "hashin9973-ux/Rterm"
$releaseUri = if ($Version -eq "latest") {
    "https://api.github.com/repos/$repository/releases/latest"
} else {
    "https://api.github.com/repos/$repository/releases/tags/$Version"
}

$stagingRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("rterm-install-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $stagingRoot -Force | Out-Null

try {
    Write-Host "Resolving Rterm release ($Version)..."
    $release = Invoke-RestMethod -Uri $releaseUri -Headers @{
        "Accept" = "application/vnd.github+json"
        "User-Agent" = "Rterm-Installer"
    }

    $requiredAssets = @("rterm.exe", "rterm-agent.exe", "SHA256SUMS.txt")
    $assetMap = @{}
    foreach ($assetName in $requiredAssets) {
        $asset = $release.assets | Where-Object { $_.name -eq $assetName } | Select-Object -First 1
        if (-not $asset) {
            throw "Release $($release.tag_name) does not contain required asset '$assetName'."
        }
        $assetMap[$assetName] = $asset.browser_download_url
    }

    foreach ($assetName in $requiredAssets) {
        $destination = Join-Path $stagingRoot $assetName
        Write-Host "Downloading $assetName..."
        Invoke-WebRequest -Uri $assetMap[$assetName] -OutFile $destination -Headers @{
            "User-Agent" = "Rterm-Installer"
        }
    }

    $manifest = Get-Content -LiteralPath (Join-Path $stagingRoot "SHA256SUMS.txt")
    $expected = @{}
    foreach ($line in $manifest) {
        if ($line -match '^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$') {
            $expected[$Matches[2]] = $Matches[1].ToLowerInvariant()
        }
    }

    foreach ($assetName in @("rterm.exe", "rterm-agent.exe")) {
        if (-not $expected.ContainsKey($assetName)) {
            throw "Checksum manifest has no entry for $assetName."
        }
        $actual = (Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $stagingRoot $assetName)).Hash.ToLowerInvariant()
        if ($actual -ne $expected[$assetName]) {
            throw "SHA-256 verification failed for $assetName. Nothing was installed."
        }
        Write-Host "Verified $assetName"
    }

    $installFullPath = [System.IO.Path]::GetFullPath($InstallRoot)
    New-Item -ItemType Directory -Path $installFullPath -Force | Out-Null

    foreach ($assetName in @("rterm.exe", "rterm-agent.exe")) {
        $source = Join-Path $stagingRoot $assetName
        $destination = Join-Path $installFullPath $assetName
        $temporaryDestination = "$destination.new"
        Copy-Item -LiteralPath $source -Destination $temporaryDestination -Force
        Move-Item -LiteralPath $temporaryDestination -Destination $destination -Force
    }

    if (-not $SkipPath) {
        $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $entries = @()
        if (-not [string]::IsNullOrWhiteSpace($userPath)) {
            $entries = @($userPath -split ";" | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })
        }

        $alreadyPresent = $false
        foreach ($entry in $entries) {
            try {
                if ([System.IO.Path]::GetFullPath([Environment]::ExpandEnvironmentVariables($entry)).TrimEnd("\") -ieq $installFullPath.TrimEnd("\")) {
                    $alreadyPresent = $true
                    break
                }
            } catch {
                # Preserve unrelated PATH entries even when they contain unusual syntax.
            }
        }

        if (-not $alreadyPresent) {
            $newUserPath = (@($entries) + @($installFullPath)) -join ";"
            [Environment]::SetEnvironmentVariable("Path", $newUserPath, "User")
        }

        $effectivePathExt = [Environment]::GetEnvironmentVariable("PATHEXT", "Process")
        $userPathExt = [Environment]::GetEnvironmentVariable("PATHEXT", "User")
        if ([string]::IsNullOrWhiteSpace($userPathExt)) {
            $userPathExt = $effectivePathExt
        }
        if ([string]::IsNullOrWhiteSpace($userPathExt)) {
            $userPathExt = ".COM;.EXE;.BAT;.CMD"
        } elseif (($userPathExt -split ";") -notcontains ".EXE") {
            $userPathExt = $userPathExt.TrimEnd(";") + ";.EXE"
        }
        [Environment]::SetEnvironmentVariable("PATHEXT", $userPathExt, "User")

        if ([string]::IsNullOrWhiteSpace($env:PATHEXT)) {
            $env:PATHEXT = $userPathExt
        } elseif (($env:PATHEXT -split ";") -notcontains ".EXE") {
            $env:PATHEXT = $env:PATHEXT.TrimEnd(";") + ";.EXE"
        }

        $processPathHasInstall = $false
        foreach ($entry in @($env:Path -split ";" | Where-Object { -not [string]::IsNullOrWhiteSpace($_) })) {
            try {
                if ([System.IO.Path]::GetFullPath([Environment]::ExpandEnvironmentVariables($entry)).TrimEnd("\") -ieq $installFullPath.TrimEnd("\")) {
                    $processPathHasInstall = $true
                    break
                }
            } catch {
                # Preserve unusual unrelated entries.
            }
        }
        if (-not $processPathHasInstall) {
            $env:Path = $installFullPath + ";" + $env:Path
        }
    }

    Write-Host ""
    Write-Host "Rterm $($release.tag_name) installed to:"
    Write-Host "  $installFullPath"
    if ($SkipPath) {
        Write-Host "PATH was not changed. Add the install directory to PATH to invoke 'rterm' from any folder."
    } else {
        Write-Host "The current PowerShell process can now resolve 'rterm'."
        Write-Host "Open a new terminal for the user PATH change to take effect in other sessions."
    }
    Write-Host "Run: rterm --help"
} finally {
    Remove-Item -LiteralPath $stagingRoot -Recurse -Force -ErrorAction SilentlyContinue
}
