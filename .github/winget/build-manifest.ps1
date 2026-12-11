<#
.SYNOPSIS
Builds the winget manifests for one nexrade-cache release.

.DESCRIPTION
Downloads the release's MSI installers, reads each MSI's ProductCode and
ProductVersion, and renders the templates in .github/winget/templates into
a directory named the way microsoft/winget-pkgs expects:

    <OutDir>/Nexrade.nexrade-cache/<Version>/Nexrade.nexrade-cache.yaml
                                             Nexrade.nexrade-cache.installer.yaml
                                             Nexrade.nexrade-cache.locale.en-US.yaml

The result is what `wingetcreate submit` takes, both from the release
workflow and by hand for the first (new-package) submission.

Works on Windows PowerShell 5.1 and PowerShell 7; MSI metadata is read
through the Windows Installer COM API, so this only runs on Windows.

.EXAMPLE
./build-manifest.ps1 -Version 1.4.8 -OutDir ./winget-out -Validate
#>
[CmdletBinding()]
param(
    # Package version, without the leading "v".
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^\d+\.\d+\.\d+$')]
    [string] $Version,

    # Release tag the installers are attached to.
    [string] $Tag = "v$Version",

    [string] $Repository = 'nexrade/nexrade-cache',

    # Release date as YYYY-MM-DD or an ISO-8601 timestamp. When omitted it
    # is read from the GitHub release.
    [string] $ReleaseDate,

    # Architectures to publish; each must have an MSI on the release.
    # (Declared as string, not string[], so a comma-separated argument is
    # split the same way on Windows PowerShell 5.1 and PowerShell 7.)
    [string] $Arch = 'x64,arm64',

    [Parameter(Mandatory = $true)]
    [string] $OutDir,

    # Where the installers are downloaded; a per-version temp directory by default.
    [string] $DownloadDir,

    # Run `winget validate` on the result and fail if it reports an error.
    [switch] $Validate
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

$PackageId = 'Nexrade.nexrade-cache'
$TemplateDir = Join-Path $PSScriptRoot 'templates'
# The release workflow names installers by Rust target triple; winget uses
# its own architecture names.
$AssetArch = @{ 'x64' = 'x86_64'; 'arm64' = 'arm64' }
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$UserAgent = @{ 'User-Agent' = 'nexrade-cache-winget-manifest' }

function Read-Template([string] $Name) {
    $path = Join-Path $TemplateDir $Name
    # Git may check the templates out with CRLF; manifests are always LF.
    return [System.IO.File]::ReadAllText($path) -replace "`r`n", "`n"
}
function Expand-Template([string] $Text, [hashtable] $Tokens) {
    foreach ($key in $Tokens.Keys) {
        $Text = $Text.Replace("@@$key@@", [string] $Tokens[$key])
    }
    return $Text
}

function Get-MsiProperty([string] $Path, [string] $Name) {
    $installer = New-Object -ComObject WindowsInstaller.Installer
    try {
        $database = $installer.GetType().InvokeMember('OpenDatabase', 'InvokeMethod', $null, $installer, @($Path, 0))
        $view = $database.GetType().InvokeMember('OpenView', 'InvokeMethod', $null, $database, "SELECT Value FROM Property WHERE Property = '$Name'")
        try {
            [void] $view.GetType().InvokeMember('Execute', 'InvokeMethod', $null, $view, $null)
            $record = $view.GetType().InvokeMember('Fetch', 'InvokeMethod', $null, $view, $null)
            if ($null -eq $record) { return $null }
            return [string] $record.GetType().InvokeMember('StringData', 'GetProperty', $null, $record, 1)
        }
        finally {
            [void] [System.Runtime.InteropServices.Marshal]::ReleaseComObject($view)
            [void] [System.Runtime.InteropServices.Marshal]::ReleaseComObject($database)
        }
    }
    finally {
        [void] [System.Runtime.InteropServices.Marshal]::ReleaseComObject($installer)
    }
}

# The MSI carries a fresh ProductCode per build (Id='*'), so it cannot live
# in a template. The UpgradeCode is fixed and is read from the WiX source so
# the manifest cannot drift from what the installer actually registers.
$wixPath = Join-Path $PSScriptRoot '..\..\nexrade-cli\wix\main.wxs'
$wixSource = [System.IO.File]::ReadAllText($wixPath)
if ($wixSource -notmatch "UpgradeCode='([0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12})'") {
    throw "UpgradeCode not found in $wixPath"
}
$upgradeCode = '{' + $Matches[1].ToUpperInvariant() + '}'

if (-not $ReleaseDate) {
    Write-Host "Looking up the release date of $Tag"
    try {
        $ReleaseDate = (Invoke-RestMethod -Uri "https://api.github.com/repos/$Repository/releases/tags/$Tag" -Headers $UserAgent).published_at
    }
    catch {
        Write-Warning "Could not read the release date from GitHub ($($_.Exception.Message)); using today's date."
        $ReleaseDate = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
    }
}
if ($ReleaseDate -notmatch '^(\d{4}-\d{2}-\d{2})') {
    throw "ReleaseDate '$ReleaseDate' is not an ISO-8601 date."
}
$ReleaseDate = $Matches[1]

if (-not $DownloadDir) {
    $DownloadDir = Join-Path ([System.IO.Path]::GetTempPath()) "nexrade-winget-$Version"
}
[void] (New-Item -ItemType Directory -Force -Path $DownloadDir)

$entryTemplate = Read-Template 'installer-entry.yaml'
$entries = ''
foreach ($arch in ($Arch -split ',' | ForEach-Object { $_.Trim() })) {
    if (-not $AssetArch.Contains($arch)) {
        throw "Unknown architecture '$arch'; expected one of: $($AssetArch.Keys -join ', ')"
    }

    $asset = "nexrade-cache-$Tag-$($AssetArch[$arch]).msi"
    $url = "https://github.com/$Repository/releases/download/$Tag/$asset"
    $msi = Join-Path $DownloadDir $asset

    Write-Host "Downloading $asset"
    Invoke-WebRequest -Uri $url -OutFile $msi -UseBasicParsing
    $sha256 = (Get-FileHash -Path $msi -Algorithm SHA256).Hash.ToLowerInvariant()

    # The release publishes a .sha256 next to every installer. The hash we
    # just computed is the one that goes in the manifest; the sidecar only
    # confirms the download was not truncated or tampered with.
    try {
        $response = Invoke-WebRequest -Uri "$url.sha256" -UseBasicParsing
        $sidecar = $response.Content
        if ($sidecar -is [byte[]]) { $sidecar = [System.Text.Encoding]::UTF8.GetString($sidecar) }
        $expected = @($sidecar -replace '^﻿', '' -split '\s+' | Where-Object { $_ })[0]
        if ($expected -and $expected.ToLowerInvariant() -ne $sha256) {
            throw "$asset does not match its published checksum: expected $expected, got $sha256"
        }
    }
    catch [System.Net.WebException] {
        Write-Warning "No published checksum for $asset ($($_.Exception.Message)); using the computed hash."
    }

    $productCode = Get-MsiProperty -Path $msi -Name 'ProductCode'
    $productVersion = Get-MsiProperty -Path $msi -Name 'ProductVersion'
    if (-not $productCode) { throw "Could not read ProductCode from $asset" }
    # winget compares this against the installed product's version to
    # decide on upgrades, so a mismatch would break `winget upgrade`.
    if ($productVersion -ne $Version) {
        throw "$asset reports ProductVersion '$productVersion', not '$Version'."
    }

    if ($entries) { $entries += "`n" }
    $entries += Expand-Template $entryTemplate @{
        ARCH         = $arch
        URL          = $url
        SHA256       = $sha256
        PRODUCT_CODE = $productCode
        UPGRADE_CODE = $upgradeCode
    }
}

# The templates carry notes for maintainers of this repository (where to
# edit, why a value is what it is). Those would be meaningless inside
# microsoft/winget-pkgs, so only the schema line is kept.
function Remove-Comments([string] $Text) {
    $lines = @($Text -split "`n" | Where-Object { $_.StartsWith('# yaml-language-server:') -or -not $_.StartsWith('#') })
    while ($lines.Count -gt 0 -and $lines[0] -eq '') { $lines = @($lines | Select-Object -Skip 1) }
    return ($lines -join "`n").TrimStart("`n")
}

$manifests = [ordered] @{
    "$PackageId.yaml" = Remove-Comments (Expand-Template (Read-Template 'version.yaml') @{
        VERSION = $Version
    })
    "$PackageId.installer.yaml" = Remove-Comments (Expand-Template (Read-Template 'installer.yaml').Replace("@@INSTALLERS@@`n", $entries) @{
        VERSION      = $Version
        RELEASE_DATE = $ReleaseDate
    })
    "$PackageId.locale.en-US.yaml" = Remove-Comments (Expand-Template (Read-Template 'defaultLocale.yaml') @{
        VERSION = $Version
        TAG     = $Tag
    })
}

$manifestDir = Join-Path (Join-Path $OutDir $PackageId) $Version
[void] (New-Item -ItemType Directory -Force -Path $manifestDir)
foreach ($name in $manifests.Keys) {
    $text = $manifests[$name]
    $leftover = [regex]::Match($text, '@@[A-Z_]+@@')
    if ($leftover.Success) { throw "$name still contains the placeholder $($leftover.Value)" }
    [System.IO.File]::WriteAllText((Join-Path $manifestDir $name), $text, $Utf8NoBom)
}

if ($Validate) {
    $winget = Get-Command winget -ErrorAction SilentlyContinue
    if (-not $winget -and $env:GITHUB_ACTIONS -eq 'true') { throw 'winget is not available on this runner' }
    if ($winget) {
        & $winget validate --manifest $manifestDir
        if ($LASTEXITCODE -ne 0) { throw "winget validate failed with exit code $LASTEXITCODE" }
    }
    else {
        Write-Warning 'winget is not installed; the manifests were not validated.'
    }
}

Write-Host "Manifests written to $manifestDir"
